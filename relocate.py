"""Online relocation of the calibration library onto a standby volume.

The calibration library is a standalone SQLite file.  Two brokers may share
it; each is started with the original path and ``--calibration-standby PATH``
pointing at a second, initially absent file on the volume that will take
over.  An operator then drives one relocation by id through the HTTP API:

* ``preparing`` -- a background online copy builds the standby file.  The
  original library remains authoritative.
* ``ready``     -- the standby is a complete, independently openable
  calibration library; the original library is still authoritative.
* ``switching`` -- every calibration write that takes effect from now on is
  served by the standby.  The original library is frozen.
* ``done``      -- every live broker instance serves business from the
  standby, so the original calibration file and its WAL/SHM may be removed
  immediately.

The relocation record lives in the receipts sidecar (``<old>.ops``) that
stays on the surviving volume next to the other sidecars, so every broker
opened against the original path shares it and a cold restart keeps the
confirmed authority choice.  ``<old>.runs`` and the other sidecar tables also
stay where they are; only the calibration database moves.

Write ordering is protected by a process-shared ``flock`` beside the
sidecars.  Each calibration write holds the shared lock from before it
resolves the authority until after it commits, so it runs entirely on one
library.  The switch holds the exclusive lock, copies the rows committed on
the original library since the initial snapshot, flips the authority in the
sidecar and only then releases the lock.  A write therefore either completes
on the original library and is caught up, or observes the flip and completes
on the standby — never acknowledged against a library that is no longer
authoritative.  The catch-up writes only rows that actually differ, so the
volume written during the switch is proportional to the writes made since
``preparing`` began, not to the library size.
"""

import fcntl
import os
import re
import sqlite3
import threading
import time
import uuid
from contextlib import closing, contextmanager

from releases import Conflict

#: Identifier grammar shared by every broker endpoint.
ID_RE = re.compile(r'[A-Za-z0-9_-]{1,40}\Z')

PREPARING = 'preparing'
READY = 'ready'
SWITCHING = 'switching'
DONE = 'done'

#: A live broker heartbeats while a relocation is in flight.  Instances whose
#: heartbeat is older than this (or whose PID is gone) no longer block
#: ``done``.
INSTANCE_TTL = 2.0
HEARTBEAT_INTERVAL = 0.5
#: Worker poll interval: the switch and done transitions are prompt.
POLL_INTERVAL = 0.03
#: The worker idles at this interval while no relocation exists.
IDLE_POLL = 0.25
#: Lease for one background action (initial copy / switch catch-up).  PIDs
#: make a dead owner immediately reclaimable; the lease only guards a live
#: but unresponsive one, so it stays generous.
ACTION_LEASE = 30.0


def valid_id(value):
    return isinstance(value, str) and ID_RE.fullmatch(value) is not None


def pid_alive(pid):
    if not isinstance(pid, int) or pid <= 0:
        return False
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        # The process exists but belongs to another user/namespace.
        return True
    except OSError:
        return True
    return True


def _remove_sqlite_files(path):
    for suffix in ('', '-wal', '-shm', '-journal'):
        try:
            os.unlink(path + suffix)
        except FileNotFoundError:
            pass
        except OSError:
            pass


class Relocator:
    """Relocation record, write ordering and the background worker."""

    def __init__(self, calibration_path, standby_path=None):
        self.old_path = os.path.abspath(str(calibration_path))
        self.ops_path = self.old_path + '.ops'
        self.lock_path = self.old_path + '.relocate'
        self.standby_path = (os.path.abspath(str(standby_path))
                             if standby_path else None)
        self.instance = f'{uuid.uuid4().hex[:12]}-{os.getpid()}'
        self._stop = threading.Event()
        self._thread = None
        self._started = False
        self._last_heartbeat = 0.0
        self._acked = False
        self._anchor = None
        with closing(self.connect()) as db:
            db.execute('PRAGMA journal_mode=WAL')
            db.executescript('''
                CREATE TABLE IF NOT EXISTS relocation(
                    slot INTEGER PRIMARY KEY CHECK (slot=1),
                    id TEXT NOT NULL,
                    state TEXT NOT NULL,
                    standby_path TEXT,
                    owner TEXT,
                    owner_pid INTEGER,
                    lease_until REAL,
                    art_mark INTEGER NOT NULL DEFAULT 0,
                    rev_mark INTEGER NOT NULL DEFAULT 0,
                    started_at REAL NOT NULL,
                    updated_at REAL NOT NULL
                );
                CREATE TABLE IF NOT EXISTS relocation_instances(
                    instance TEXT PRIMARY KEY,
                    pid INTEGER NOT NULL,
                    heartbeat REAL NOT NULL
                );
                CREATE TABLE IF NOT EXISTS relocation_acks(
                    reloc TEXT NOT NULL,
                    instance TEXT NOT NULL,
                    pid INTEGER NOT NULL,
                    acked_at REAL NOT NULL,
                    PRIMARY KEY (reloc, instance)
                );
            ''')
        self.hold_open()

    # -- storage -----------------------------------------------------------

    def connect(self):
        db = sqlite3.connect(self.ops_path, timeout=10)
        db.execute('PRAGMA synchronous=FULL')
        db.execute('PRAGMA busy_timeout=10000')
        db.row_factory = sqlite3.Row
        return db

    def hold_open(self):
        """Pin one idle sidecar connection so polls never rewrite the WAL.

        SQLite folds and truncates the WAL when the last connection closes;
        every relocation-state poll opens and closes a connection, so without
        an anchor each read would push WAL pages back into the sidecar file.
        """
        if self._anchor is None:
            self._anchor = self.connect()
        return self._anchor

    def record(self):
        with closing(self.connect()) as db:
            return db.execute(
                'SELECT * FROM relocation WHERE slot=1').fetchone()

    def authority(self):
        """The calibration path that currently owns the truth.

        Once the switch commits, the standby owns the truth for both brokers
        and for a cold restart at the original path; the confirmed choice is
        never rolled back to the frozen original volume.
        """
        try:
            row = self.record()
        except sqlite3.Error:
            # Never mask a busy/locked sidecar by silently answering with the
            # old library after a switch: the caller's shared lock already
            # excludes a switch, so retry the authoritative read.
            for _ in range(50):
                time.sleep(0.01)
                try:
                    row = self.record()
                    break
                except sqlite3.Error:
                    continue
            else:
                raise
        if (row is not None and row['state'] in (SWITCHING, DONE)
                and row['standby_path']):
            return row['standby_path']
        return self.old_path

    # -- write ordering ----------------------------------------------------

    @contextmanager
    def _flock(self, flag):
        fd = os.open(self.lock_path, os.O_CREAT | os.O_RDWR, 0o644)
        try:
            fcntl.flock(fd, flag)
            yield
        finally:
            try:
                fcntl.flock(fd, fcntl.LOCK_UN)
            finally:
                os.close(fd)

    def guard_write(self):
        """Shared lock held from authority resolution to write commit."""
        return self._flock(fcntl.LOCK_SH)

    def guard_read(self):
        """Shared lock for a multi-query coherent read."""
        return self._flock(fcntl.LOCK_SH)

    def _exclusive(self):
        return self._flock(fcntl.LOCK_EX)

    # -- operator operations (HTTP-backed) ---------------------------------

    def prepare(self, reloc_id):
        """Create (or replay) a relocation; the worker starts preparing."""
        if not isinstance(reloc_id, str) or not valid_id(reloc_id):
            raise ValueError('invalid relocation identifier')
        now = time.time()
        with closing(self.connect()) as db:
            db.execute('BEGIN IMMEDIATE')
            try:
                row = db.execute(
                    'SELECT * FROM relocation WHERE slot=1').fetchone()
                if row is None:
                    if not self.standby_path:
                        raise Conflict(
                            'no standby calibration path was configured')
                    db.execute(
                        '''INSERT INTO relocation
                           (slot, id, state, standby_path, started_at, updated_at)
                           VALUES (1, ?, ?, ?, ?, ?)''',
                        (reloc_id, PREPARING, self.standby_path, now, now))
                    db.commit()
                    return PREPARING
                if row['id'] != reloc_id:
                    raise Conflict(
                        'this calibration library already has a relocation')
                db.commit()
                return row['state']
            except BaseException:
                db.rollback()
                raise

    def commit(self, reloc_id):
        """Create (or replay) a switch; the worker performs it."""
        if not isinstance(reloc_id, str) or not valid_id(reloc_id):
            raise ValueError('invalid relocation identifier')
        now = time.time()
        with closing(self.connect()) as db:
            db.execute('BEGIN IMMEDIATE')
            try:
                row = db.execute(
                    'SELECT * FROM relocation WHERE slot=1').fetchone()
                if row is None or row['id'] != reloc_id:
                    raise KeyError(reloc_id)
                if row['state'] == PREPARING:
                    raise Conflict('relocation is still preparing')
                if row['state'] == READY:
                    if not (row['standby_path'] or self.standby_path):
                        raise Conflict(
                            'no standby calibration path is known for this id')
                    if self._action_available(
                            row['owner'], row['owner_pid'], row['lease_until'], now):
                        db.execute(
                            '''UPDATE relocation SET owner=?, owner_pid=?,
                                   lease_until=?, updated_at=? WHERE slot=1''',
                            (self.instance, os.getpid(),
                             now + ACTION_LEASE, now))
                db.commit()
                return row['state']
            except BaseException:
                db.rollback()
                raise

    def state(self, reloc_id):
        if not isinstance(reloc_id, str) or not valid_id(reloc_id):
            raise ValueError('invalid relocation identifier')
        row = self.record()
        if row is None or row['id'] != reloc_id:
            raise KeyError(reloc_id)
        return row['state']

    # -- worker ------------------------------------------------------------

    def start(self):
        if self._started:
            return
        self._started = True
        self._thread = threading.Thread(
            target=self._loop, name='relocate', daemon=True)
        self._thread.start()

    def close(self):
        self._stop.set()
        if self._thread is not None and self._thread.is_alive():
            self._thread.join(timeout=5)
        anchor, self._anchor = self._anchor, None
        if anchor is not None:
            try:
                anchor.close()
            except sqlite3.Error:
                pass
        try:
            with closing(self.connect()) as db:
                db.execute(
                    'DELETE FROM relocation_instances WHERE instance=?',
                    (self.instance,))
                db.commit()
        except sqlite3.Error:
            pass

    def _loop(self):
        while not self._stop.is_set():
            try:
                idle = self._tick()
            except sqlite3.Error:
                idle = False
            except Exception:
                idle = False
            self._stop.wait(IDLE_POLL if idle else POLL_INTERVAL)

    def _tick(self):
        """One worker pass.  Returns True when there is nothing to do."""
        row = self.record()
        if row is None:
            return True
        state = row['state']
        if state == DONE:
            return True
        # Register/heartbeat this live instance in every non-terminal state so
        # the switch's completion check knows who must adopt the standby.
        if self._heartbeat_due():
            self._heartbeat_instance()
        if state == PREPARING:
            reloc_id = self._claim_action()
            if reloc_id is not None:
                self._prepare(row['id'])
            return False
        if state == READY:
            if row['owner'] is None and row['owner_pid'] is None:
                # Nothing was requested yet: do not switch on our own.
                return False
            reloc_id = self._claim_action()
            if reloc_id is not None:
                self._switch(row['id'])
            return False
        if state == SWITCHING:
            # Adoption of the standby is expressed by a durable ack written
            # once; the instance heartbeat then keeps it live for the
            # completion check.  Neither is rewritten on every poll.
            if not self._acked:
                self._ack(row['id'])
                self._acked = True
            self._mark_done(row['id'])
            return False
        return True
    # -- action leases -----------------------------------------------------

    def _action_available(self, owner, pid, lease_until, now):
        if owner is None or pid is None:
            return True
        if owner == self.instance:
            return True
        if not pid_alive(pid):
            return True
        return (lease_until or 0) < now

    def _claim_action(self):
        """Claim (or renew) the background action lease for this instance."""
        now = time.time()
        with closing(self.connect()) as db:
            db.execute('BEGIN IMMEDIATE')
            try:
                row = db.execute(
                    'SELECT * FROM relocation WHERE slot=1').fetchone()
                if row is None or row['state'] not in (PREPARING, READY):
                    db.commit()
                    return None
                if row['state'] == READY and row['owner'] is None and row['owner_pid'] is None:
                    # Nothing was requested: do not switch on our own.
                    db.commit()
                    return None
                if not self._action_available(
                        row['owner'], row['owner_pid'], row['lease_until'], now):
                    db.commit()
                    return None
                db.execute(
                    '''UPDATE relocation SET owner=?, owner_pid=?, lease_until=?,
                           updated_at=? WHERE slot=1''',
                    (self.instance, os.getpid(), now + ACTION_LEASE, now))
                db.commit()
                return row['id']
            except BaseException:
                db.rollback()
                raise

    def _release_action(self, reloc_id):
        with closing(self.connect()) as db:
            db.execute(
                '''UPDATE relocation SET owner=NULL, owner_pid=NULL,
                       lease_until=NULL WHERE slot=1 AND id=?''',
                (reloc_id,))
            db.commit()

    # -- preparation -------------------------------------------------------

    def _prepare(self, reloc_id):
        row = self.record()
        if row is None or row['id'] != reloc_id or row['state'] != PREPARING:
            return
        standby = row['standby_path'] or self.standby_path
        if not standby:
            self._release_action(reloc_id)
            return
        try:
            self._copy_initial(standby)
        except Exception:
            # Stay in preparing; this pass or a peer retries.
            self._release_action(reloc_id)
            return
        now = time.time()
        with closing(self.connect()) as db:
            db.execute('BEGIN IMMEDIATE')
            try:
                db.execute(
                    '''UPDATE relocation SET state=?, owner=NULL,
                           owner_pid=NULL, lease_until=NULL, updated_at=?
                       WHERE slot=1 AND state=? AND id=?''',
                    (READY, now, PREPARING, reloc_id))
                db.commit()
            except BaseException:
                db.rollback()
                raise

    def _copy_initial(self, standby):
        """Build a complete standby from one consistent source snapshot.

        Runs without the exclusive write lock: the copy reads through a single
        WAL read transaction (which never blocks writers) and writes only the
        standby file, so admission, review and queries keep flowing while the
        copy is in flight.  The rowid watermarks recorded here let the
        switch's catch-up read only the rows appended since, so the exclusive
        lock is held for the delta rather than the whole library.
        """
        from releases import Releases

        _remove_sqlite_files(standby)
        # Create the standby schema before copying rows into it.
        Releases(standby)
        marks = self._sync_rows(standby)
        with closing(sqlite3.connect(standby, timeout=10)) as db:
            db.execute('PRAGMA journal_mode=WAL')
            db.execute('PRAGMA synchronous=FULL')
            # Verify the copy is a complete, openable calibration library and
            # fold every committed page into the main file, so the standby
            # can be handed over without a large WAL beside it.
            db.execute('SELECT generation, required FROM rules').fetchone()
            db.execute('SELECT COUNT(*) FROM artifacts').fetchone()
            db.execute('SELECT COUNT(*) FROM reviews').fetchone()
            db.execute('PRAGMA wal_checkpoint(TRUNCATE)')
        with closing(self.connect()) as db:
            db.execute(
                'UPDATE relocation SET art_mark=?, rev_mark=? WHERE slot=1',
                marks)
            db.commit()

    # -- switch ------------------------------------------------------------

    def _switch(self, reloc_id):
        row = self.record()
        if row is None or row['id'] != reloc_id or row['state'] != READY:
            return
        standby = row['standby_path'] or self.standby_path
        if not standby:
            self._release_action(reloc_id)
            return
        now = time.time()
        try:
            with self._exclusive():
                self._sync_rows(standby, (row['art_mark'], row['rev_mark']))
                with closing(self.connect()) as db:
                    db.execute('BEGIN IMMEDIATE')
                    try:
                        db.execute(
                            '''UPDATE relocation SET state=?, owner=NULL,
                                   owner_pid=NULL, lease_until=NULL,
                                   updated_at=?
                               WHERE slot=1 AND state=? AND id=?''',
                            (SWITCHING, now, READY, reloc_id))
                        db.commit()
                    except BaseException:
                        db.rollback()
                        raise
            self._heartbeat_instance()
        except Exception:
            self._release_action(reloc_id)

    def _sync_rows(self, standby, marks=(0, 0)):
        """Copy rows committed on the original library onto the standby.

        ``marks`` are the highest artifact and review ``rowid`` already
        present on the standby.  Calibration artifacts and review verdicts
        are append-only, so only rows above the mark need examining; the
        single ``rules`` row is compared as a whole.  The function returns
        the new watermarks.  When called for the initial copy the marks are
        ``(0, 0)`` and it reads through one read transaction, so the source
        cannot change underneath it; when called for the final catch-up it
        runs under the exclusive write lock.
        """
        src = sqlite3.connect(self.old_path, timeout=10)
        dst = sqlite3.connect(standby, timeout=10)
        try:
            src.execute('BEGIN')
            dst.execute('BEGIN IMMEDIATE')

            src_rules = src.execute(
                'SELECT id, generation, required FROM rules').fetchall()
            dst_rules = dst.execute(
                'SELECT id, generation, required FROM rules').fetchall()
            if src_rules != dst_rules:
                dst.execute('DELETE FROM rules')
                dst.executemany(
                    'INSERT INTO rules VALUES (?,?,?)', src_rules)

            art_mark, rev_mark = marks
            new_art = art_mark
            for rowid, aid, data, generation, required in src.execute(
                    'SELECT rowid, id, data, generation, required FROM artifacts '
                    'WHERE rowid > ? ORDER BY rowid', (art_mark,)):
                dst.execute(
                    '''INSERT INTO artifacts(id, data, generation, required)
                       VALUES (?,?,?,?)
                       ON CONFLICT(id) DO UPDATE SET
                           data=excluded.data,
                           generation=excluded.generation,
                           required=excluded.required''',
                    (aid, data, generation, required))
                new_art = rowid

            new_rev = rev_mark
            for rowid, artifact, reviewer, accepted in src.execute(
                    'SELECT rowid, artifact, reviewer, accepted FROM reviews '
                    'WHERE rowid > ? ORDER BY rowid', (rev_mark,)):
                dst.execute(
                    '''INSERT INTO reviews(artifact, reviewer, accepted)
                       VALUES (?,?,?)
                       ON CONFLICT(artifact, reviewer) DO UPDATE SET
                           accepted=excluded.accepted''',
                    (artifact, reviewer, accepted))
                new_rev = rowid

            dst.commit()
            src.rollback()
            return new_art, new_rev
        finally:
            src.close()
            dst.close()

    # -- done detection ----------------------------------------------------

    def _heartbeat_instance(self):
        now = time.time()
        with closing(self.connect()) as db:
            db.execute(
                '''INSERT INTO relocation_instances(instance, pid, heartbeat)
                   VALUES (?, ?, ?)
                   ON CONFLICT(instance) DO UPDATE SET
                       pid=excluded.pid, heartbeat=excluded.heartbeat''',
                (self.instance, os.getpid(), now))
            db.commit()
        self._last_heartbeat = now

    def _heartbeat_due(self):
        return time.time() - self._last_heartbeat >= HEARTBEAT_INTERVAL

    def _ack(self, reloc_id):
        now = time.time()
        with closing(self.connect()) as db:
            db.execute(
                '''INSERT INTO relocation_acks(reloc, instance, pid, acked_at)
                   VALUES (?, ?, ?, ?)
                   ON CONFLICT(reloc, instance) DO UPDATE SET
                       pid=excluded.pid, acked_at=excluded.acked_at''',
                (reloc_id, self.instance, os.getpid(), now))
            db.commit()

    def _mark_done(self, reloc_id):
        """switching -> done once every live instance has adopted the standby."""
        now = time.time()
        with closing(self.connect()) as db:
            db.execute('BEGIN IMMEDIATE')
            try:
                row = db.execute(
                    'SELECT * FROM relocation WHERE slot=1').fetchone()
                if (row is None or row['id'] != reloc_id
                        or row['state'] != SWITCHING):
                    db.commit()
                    return
                db.execute(
                    'DELETE FROM relocation_instances WHERE heartbeat < ?',
                    (now - INSTANCE_TTL,))
                live = {r['instance'] for r in db.execute(
                    'SELECT instance, pid FROM relocation_instances')
                    if pid_alive(r['pid'])}
                if not live:
                    db.commit()
                    return
                acked = {r[0] for r in db.execute(
                    'SELECT instance FROM relocation_acks WHERE reloc=?',
                    (reloc_id,))}
                if live <= acked:
                    db.execute(
                        '''UPDATE relocation SET state=?, updated_at=?
                           WHERE slot=1 AND state=?''',
                        (DONE, now, SWITCHING))
                db.commit()
            except BaseException:
                db.rollback()
                raise
