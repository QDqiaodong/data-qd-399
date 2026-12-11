"""Durable, cross-broker operation receipts and station install snapshots.

The receipt queue and the current station calibrations are stored in a small
sidecar SQLite database (``<calibration-path>.ops``) that lives next to the
immutable calibration database.  This separation is deliberate: a maintenance
transaction can hold the calibration database's single write lock for several
seconds.  Receipt intake (``POST /ops/<id>``) and station reads
(``GET /active/<station>``) must keep working through that window, so they never
take a write lock on the calibration database.

Both brokers that are started against the same calibration path open the same
sidecar.  A single dispatcher thread per broker claims the oldest non-terminal
receipt in sequence order.  Claims are atomic and leased with a heartbeat; a
broker that is killed loses its lease and its PID liveness check lets the
surviving broker reclaim the head receipt immediately.  Terminal receipts are
written exactly once and every business effect is either naturally idempotent
(admit/review) or reconciled (policy) or committed atomically with the receipt
(activate + station switch).
"""

import json
import os
import re
import sqlite3
import threading
import time
import uuid
from contextlib import closing, contextmanager

from releases import Conflict, REVIEWERS, Releases
from handoff import HandoffManager
from relocate import Relocator
from runs import RunsManager

#: Artifact (and operation/station) identifier grammar shared with the broker.
ID_RE = re.compile(r'[A-Za-z0-9_-]{1,40}\Z')

KINDS = ('policy', 'admit', 'review', 'activate')

LEASE_SECONDS = 5.0
HEARTBEAT_INTERVAL = 0.8
IDLE_POLL = 0.05


class RetryableLock(Exception):
    """The calibration database write lock is held by another transaction."""


def valid_id(value):
    return isinstance(value, str) and ID_RE.fullmatch(value) is not None


def canonical_json(body):
    """Canonical instruction text: object key order is irrelevant."""
    return json.dumps(body, sort_keys=True, separators=(',', ':'), ensure_ascii=False)


def validate_instruction(body):
    """Validate the wire-level shape of an instruction.

    Returns ``(canonical_text, kind)``.  Everything checked here is a malformed
    request (HTTP 400 at intake).  Business-rule outcomes (stale policy
    generation, unknown reviewer for a frozen policy, unreleased artifact,
    CAS mismatch, ...) are executed later and become terminal receipt statuses
    mirroring the original endpoints.
    """
    if not isinstance(body, dict):
        raise ValueError('expected request object')
    kind = body.get('kind')
    if kind not in KINDS:
        raise ValueError('unknown operation kind')

    if kind == 'policy':
        generation = body.get('generation')
        required = body.get('required')
        if type(generation) is not int:
            raise ValueError('invalid reviewer policy')
        if (not isinstance(required, list) or not required
                or any(not isinstance(item, str) or item not in REVIEWERS
                       for item in required)
                or len(set(required)) != len(required)):
            raise ValueError('invalid reviewer policy')

    elif kind == 'admit':
        if not valid_id(body.get('artifact')):
            raise ValueError('invalid artifact identifier')
        samples = body.get('samples')
        if (not isinstance(samples, list) or not 1 <= len(samples) <= 64
                or any(type(n) is not int or not -32768 <= n <= 32767
                       for n in samples)):
            raise ValueError('expected 1–64 signed integer calibration points')

    elif kind == 'review':
        if not valid_id(body.get('artifact')):
            raise ValueError('invalid artifact identifier')
        if not isinstance(body.get('reviewer'), str):
            raise ValueError('invalid review receipt')
        if type(body.get('generation')) is not int:
            raise ValueError('invalid review receipt')
        if type(body.get('accepted')) is not bool:
            raise ValueError('invalid review receipt')

    else:  # activate
        if not valid_id(body.get('station')):
            raise ValueError('invalid station identifier')
        if not valid_id(body.get('artifact')):
            raise ValueError('invalid artifact identifier')
        if 'expected' not in body:
            raise ValueError('missing expected artifact')
        expected = body.get('expected')
        if expected is not None and not valid_id(expected):
            raise ValueError('invalid expected artifact')

    return canonical_json(body), kind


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


class OpsStore:
    """Persistent receipt queue and station table in the sidecar database."""

    def __init__(self, calibration_path):
        self.calibration_path = str(calibration_path)
        self.db_path = self.calibration_path + '.ops'
        with closing(self.connect()) as db:
            db.execute('PRAGMA journal_mode=WAL')
            db.executescript('''
                CREATE TABLE IF NOT EXISTS ops(
                    id TEXT PRIMARY KEY,
                    seq INTEGER NOT NULL UNIQUE,
                    canon TEXT NOT NULL,
                    kind TEXT NOT NULL,
                    payload TEXT NOT NULL,
                    state TEXT NOT NULL DEFAULT 'pending',
                    status INTEGER,
                    result TEXT,
                    owner TEXT,
                    owner_pid INTEGER,
                    lease_until REAL,
                    heartbeat REAL,
                    attempts INTEGER NOT NULL DEFAULT 0,
                    created_at REAL NOT NULL,
                    updated_at REAL NOT NULL
                );
                CREATE TABLE IF NOT EXISTS stations(
                    station TEXT PRIMARY KEY,
                    artifact TEXT NOT NULL,
                    generation INTEGER NOT NULL,
                    samples TEXT NOT NULL,
                    op_seq INTEGER NOT NULL,
                    updated_at REAL NOT NULL
                );
            ''')
        self._anchor = None
        self.hold_open()

    def connect(self):
        db = sqlite3.connect(self.db_path, timeout=10)
        db.execute('PRAGMA synchronous=FULL')
        return db

    def hold_open(self):
        """Keep one idle connection open for the store's lifetime.

        SQLite checkpoints and truncates the WAL whenever the *last*
        connection closes.  Without a long-lived handle, every short read
        (a dispatcher poll, a relocation state query) would rewrite WAL
        pages back into the database file, burning disk bandwidth for
        nothing.  The anchor is never used for queries.
        """
        if getattr(self, '_anchor', None) is None:
            self._anchor = self.connect()
        return self._anchor

    def close(self):
        anchor, self._anchor = getattr(self, '_anchor', None), None
        if anchor is not None:
            anchor.close()

    @staticmethod
    def _locked(exc):
        text = str(exc).lower()
        return 'locked' in text or 'busy' in text

    def submit(self, op_id, canon, kind, payload):
        """Insert a new receipt or reconcile an idempotent replay.

        Returns ``'created'``, ``'same'`` (identical replay) or
        ``'different'`` (same id, different instruction -> caller raises 409).
        """
        now = time.time()
        with closing(self.connect()) as db:
            db.execute('BEGIN IMMEDIATE')
            try:
                row = db.execute('SELECT canon FROM ops WHERE id=?', (op_id,)).fetchone()
                if row is not None:
                    db.commit()
                    return 'same' if row[0] == canon else 'different'
                seq = db.execute('SELECT COALESCE(MAX(seq), 0) + 1 FROM ops').fetchone()[0]
                db.execute(
                    '''INSERT INTO ops
                       (id, seq, canon, kind, payload, state, created_at, updated_at)
                       VALUES (?, ?, ?, ?, ?, 'pending', ?, ?)''',
                    (op_id, seq, canon, kind, payload, now, now))
                db.commit()
                return 'created'
            except Exception:
                db.rollback()
                raise

    def get_row(self, op_id):
        with closing(self.connect()) as db:
            return db.execute(
                '''SELECT id, state, status, result, payload, kind, seq
                   FROM ops WHERE id=?''', (op_id,)).fetchone()

    def claim_head(self, instance_id, pid):
        """Atomically claim the oldest non-terminal receipt.

        A ``running`` head is reclaimed when its lease expired or its owner
        process is dead.  Returns ``None`` when the head is owned by a live
        peer or has already reached a terminal state.  The lock-free peek only
        avoids taking a write lock on idle polls; the authoritative head
        selection and claim happen inside ``BEGIN IMMEDIATE`` so a row that was
        finished by another dispatcher between the peek and the claim can never
        be resurrected or executed twice.
        """
        select_head = (
            '''SELECT id, seq, kind, payload, state, owner, owner_pid, lease_until
               FROM ops WHERE state IN ('pending', 'running')
               ORDER BY seq ASC LIMIT 1''')
        with closing(self.connect()) as db:
            peek = db.execute(select_head).fetchone()
            if peek is None:
                return None
            _pid, _seq, _kind, _payload, peek_state, _owner, peek_owner_pid, peek_lease = peek
            if peek_state == 'running':
                if (peek_lease is not None and peek_lease >= time.time()
                        and pid_alive(peek_owner_pid)):
                    return None

            db.execute('BEGIN IMMEDIATE')
            try:
                now = time.time()
                row = db.execute(select_head).fetchone()
                if row is None:
                    db.commit()
                    return None
                op_id, seq, kind, payload, state, _owner, owner_pid, lease_until = row
                if state == 'running':
                    lease_stale = lease_until is None or lease_until < now
                    if not (lease_stale or not pid_alive(owner_pid)):
                        db.commit()
                        return None
                    claimed = db.execute(
                        '''UPDATE ops SET state='running', owner=?, owner_pid=?,
                               lease_until=?, heartbeat=?, attempts=attempts+1, updated_at=?
                           WHERE id=? AND state='running' ''',
                        (instance_id, pid, now + LEASE_SECONDS, now, now, op_id))
                elif state == 'pending':
                    claimed = db.execute(
                        '''UPDATE ops SET state='running', owner=?, owner_pid=?,
                               lease_until=?, heartbeat=?, attempts=attempts+1, updated_at=?
                           WHERE id=? AND state='pending' ''',
                        (instance_id, pid, now + LEASE_SECONDS, now, now, op_id))
                else:
                    # 'done' (or any terminal state): another dispatcher won it.
                    db.commit()
                    return None
                if claimed.rowcount != 1:
                    db.commit()
                    return None
                db.commit()
                return {'id': op_id, 'seq': seq, 'kind': kind, 'payload': payload}
            except Exception:
                db.rollback()
                raise

    def heartbeat(self, op_id, owner):
        now = time.time()
        with closing(self.connect()) as db:
            db.execute(
                '''UPDATE ops SET lease_until=?, heartbeat=?, updated_at=?
                   WHERE id=? AND owner=?''',
                (now + LEASE_SECONDS, now, now, op_id, owner))
            db.commit()

    def complete(self, op_id, status, result):
        now = time.time()
        with closing(self.connect()) as db:
            db.execute('BEGIN IMMEDIATE')
            try:
                # Never overwrite a receipt that already reached a terminal state.
                db.execute(
                    '''UPDATE ops SET state='done', status=?, result=?,
                           owner=NULL, owner_pid=NULL, lease_until=NULL, updated_at=?
                       WHERE id=? AND state IN ('pending', 'running')''',
                    (status, json.dumps(result, ensure_ascii=False), now, op_id))
                db.commit()
            except Exception:
                db.rollback()
                raise

    def requeue(self, op_id):
        now = time.time()
        with closing(self.connect()) as db:
            db.execute('BEGIN IMMEDIATE')
            try:
                db.execute(
                    '''UPDATE ops SET state='pending', owner=NULL, owner_pid=NULL,
                           lease_until=NULL, updated_at=?
                       WHERE id=? AND state='running' ''',
                    (now, op_id))
                db.commit()
            except Exception:
                db.rollback()
                raise

    def active(self, station):
        with closing(self.connect()) as db:
            row = db.execute(
                'SELECT artifact, generation, samples FROM stations WHERE station=?',
                (station,)).fetchone()
        if row is None:
            raise KeyError(station)
        artifact, generation, samples = row
        return {'artifact': artifact, 'generation': generation,
                'samples': json.loads(samples)}

    def finish_activation(self, op_id, station, artifact, expected,
                          snapshot, candidate_generation):
        """Evaluate the activate CAS and commit station switch + receipt atomically.

        Returns ``(status, result)`` and records the terminal receipt itself.
        """
        now = time.time()
        error_409 = lambda message: {'error': message}
        with closing(self.connect()) as db:
            db.execute('BEGIN IMMEDIATE')
            try:
                op_row = db.execute(
                    'SELECT seq, state, status, result FROM ops WHERE id=?',
                    (op_id,)).fetchone()
                if op_row is None:
                    db.rollback()
                    raise KeyError(op_id)
                op_seq, op_state, old_status, old_result = op_row
                # Defensive idempotency: a duplicate/late executor must never
                # rewrite an already terminal receipt or touch the station.
                if op_state == 'done':
                    db.commit()
                    return old_status, json.loads(old_result)

                row = db.execute(
                    'SELECT artifact, generation FROM stations WHERE station=?',
                    (station,)).fetchone()
                current_artifact = row[0] if row else None
                current_generation = row[1] if row else None

                if expected != current_artifact:
                    result = error_409(
                        f'station {station} expected {expected!r} but current '
                        f'installed artifact is {current_artifact!r}')
                    db.execute(
                        '''UPDATE ops SET state='done', status=409, result=?,
                               owner=NULL, owner_pid=NULL, lease_until=NULL, updated_at=?
                           WHERE id=? AND state IN ('pending', 'running')''',
                        (json.dumps(result, ensure_ascii=False), now, op_id))
                    db.commit()
                    return 409, result

                if current_generation is not None and candidate_generation < current_generation:
                    result = error_409(
                        f'candidate generation {candidate_generation} is older than '
                        f'current generation {current_generation}')
                    db.execute(
                        '''UPDATE ops SET state='done', status=409, result=?,
                               owner=NULL, owner_pid=NULL, lease_until=NULL, updated_at=?
                           WHERE id=? AND state IN ('pending', 'running')''',
                        (json.dumps(result, ensure_ascii=False), now, op_id))
                    db.commit()
                    return 409, result

                db.execute(
                    '''INSERT INTO stations(station, artifact, generation, samples, op_seq, updated_at)
                       VALUES (?, ?, ?, ?, ?, ?)
                       ON CONFLICT(station) DO UPDATE SET
                           artifact=excluded.artifact,
                           generation=excluded.generation,
                           samples=excluded.samples,
                           op_seq=excluded.op_seq,
                           updated_at=excluded.updated_at''',
                    (station, artifact, candidate_generation,
                     json.dumps(snapshot['samples'], ensure_ascii=False), op_seq, now))
                db.execute(
                    '''UPDATE ops SET state='done', status=200, result=?,
                           owner=NULL, owner_pid=NULL, lease_until=NULL, updated_at=?
                       WHERE id=? AND state IN ('pending', 'running')''',
                    (json.dumps(snapshot, ensure_ascii=False), now, op_id))
                db.commit()
                return 200, snapshot
            except Exception:
                db.rollback()
                raise


class _Heartbeat(threading.Thread):
    def __init__(self, store, op_id, owner):
        super().__init__(daemon=True, name='ops-heartbeat')
        self.store = store
        self.op_id = op_id
        self.owner = owner
        self._stop_event = threading.Event()

    def run(self):
        while not self._stop_event.wait(HEARTBEAT_INTERVAL):
            try:
                self.store.heartbeat(self.op_id, self.owner)
            except sqlite3.Error:
                pass

    def stop(self):
        self._stop_event.set()


class Calibration:
    """Routes every calibration access to the currently authoritative file.

    Holds a process-shared lock for the duration of each operation so a write
    can never be acknowledged against a library the relocation has already
    frozen.  One ``Releases`` instance is cached per concrete path; a cached
    connection is only reused while no switch can be in flight (reads take
    the shared guard, so a cached handle cannot outlive its file).
    """

    def __init__(self, relocator):
        self.relocator = relocator
        self._stores = {}
        self._lock = threading.Lock()
        # Create/open the library that is authoritative on start-up, exactly
        # as the original broker did (including schema creation).
        self.current()

    def current_path(self):
        return self.relocator.authority()

    def current(self):
        path = self.current_path()
        with self._lock:
            store = self._stores.get(path)
            if store is None:
                store = Releases(path)
                self._stores[path] = store
            return store

    @property
    def path(self):
        return self.current_path()

    # -- guarded access ----------------------------------------------------

    @contextmanager
    def transaction(self, write=False):
        guard = (self.relocator.guard_write() if write
                 else self.relocator.guard_read())
        with guard:
            with self.current().transaction(write=write) as db:
                yield db

    def connect(self):
        return self.current().connect()

    def inspect(self, name):
        with self.relocator.guard_read():
            return self.current().inspect(name)

    def admit(self, name, samples):
        with self.relocator.guard_write():
            return self.current().admit(name, samples)

    def change(self, generation, required):
        with self.relocator.guard_write():
            return self.current().change(generation, required)

    def review(self, name, reviewer, generation, accepted):
        with self.relocator.guard_write():
            return self.current().review(name, reviewer, generation, accepted)

    def admit_batch_frozen(self, entries):
        with self.relocator.guard_write():
            return self.current().admit_batch_frozen(entries)


class OpsBroker:
    """HTTP backend combining the original Releases store with the ops queue."""

    def __init__(self, path, standby_path=None):
        self.path = os.path.abspath(str(path))
        self.relocator = Relocator(self.path, standby_path)
        self.releases = Calibration(self.relocator)
        self.store = OpsStore(self.path)
        self.handoffs = HandoffManager(
            self.path, releases=self.releases,
            path_provider=self.releases.current_path,
            guard=self.relocator.guard_read)
        self.runs = RunsManager(self.path, self.store.active)
        self.instance_id = f'{uuid.uuid4().hex[:12]}-{os.getpid()}'
        self._stop = threading.Event()
        self._kick = threading.Event()
        self._dispatcher = threading.Thread(
            target=self._dispatch_loop, name='ops-dispatch', daemon=True)
        self._dispatcher.start()
        # A relocation only needs background attention once one is requested;
        # an otherwise idle broker must not write to disk every few seconds.
        self._relocation_kick = threading.Event()
        self._relocation_thread = threading.Thread(
            target=self._relocation_loop, name='relocate-dispatch', daemon=True)
        self._relocation_thread.start()

    def close(self):
        if getattr(self, '_closed', False):
            return
        self._closed = True
        self.runs.close()
        self.relocator.close()
        self.store.close()
        self._stop.set()
        self._kick.set()
        self._dispatcher.join(timeout=2)
        self._relocation_thread.join(timeout=2)

    # -- relocation worker -------------------------------------------------

    def _relocation_loop(self):
        """Wake the relocator only when a relocation exists or is created."""
        while not self._stop.is_set():
            try:
                row = self.relocator.record()
            except sqlite3.Error:
                row = None
            if row is not None:
                self.relocator.start()
                self.relocator._stop.wait()
                return
            self._relocation_kick.wait(0.25)
            self._relocation_kick.clear()

    # -- Original calibration endpoints (unchanged semantics) --------------

    def inspect(self, name):
        return self.releases.inspect(name)

    def admit(self, name, samples):
        return self.releases.admit(name, samples)

    def change(self, generation, required):
        return self.releases.change(generation, required)

    def review(self, name, reviewer, generation, accepted):
        return self.releases.review(name, reviewer, generation, accepted)

    # -- Online calibration library relocation -----------------------------

    def prepare_relocation(self, reloc_id):
        result = {'state': self.relocator.prepare(reloc_id)}
        self._relocation_kick.set()
        return result

    def commit_relocation(self, reloc_id):
        result = {'state': self.relocator.commit(reloc_id)}
        self._relocation_kick.set()
        return result

    def get_relocation(self, reloc_id):
        return {'state': self.relocator.state(reloc_id)}

    # -- New ops endpoints -------------------------------------------------

    def submit_op(self, op_id, body):
        if not valid_id(op_id):
            raise ValueError('invalid operation identifier')
        canon, _kind = validate_instruction(body)
        outcome = self.store.submit(op_id, canon, body.get('kind'), canon)
        if outcome == 'different':
            raise Conflict('operation id is already used by a different instruction')
        self._kick.set()
        # The POST contract promises 202; the durable receipt is fetched via GET.
        return {'state': 'pending'}

    def get_op(self, op_id):
        if not valid_id(op_id):
            raise ValueError('invalid operation identifier')
        row = self.store.get_row(op_id)
        if row is None:
            raise KeyError(op_id)
        _id, state, status, result, _payload, _kind, _seq = row
        if state == 'done':
            return {'state': 'done', 'status': status, 'result': json.loads(result)}
        return {'state': 'pending'}

    def active(self, station):
        if not valid_id(station):
            raise ValueError('invalid station identifier')
        return self.store.active(station)

    # -- Handoff package and receiving archive endpoints -------------------

    def create_handoff(self, handoff_id, body):
        return self.handoffs.create_handoff(handoff_id, body)

    def get_handoff(self, handoff_id):
        return self.handoffs.get_handoff(handoff_id)

    def receive_package(self, receive_id, body):
        return self.handoffs.receive_package(receive_id, body)

    def get_receive(self, receive_id):
        return self.handoffs.get_receive(receive_id)

    # -- Dual-probe measurement batch endpoints -------------------------------

    def open_run(self, run_id, body):
        return self.runs.open_run(run_id, body)

    def get_run(self, run_id):
        return self.runs.get_run(run_id)

    def post_fragment(self, run_id, probe, offset, body):
        return self.runs.post_fragment(run_id, probe, offset, body)

    def get_fragment(self, run_id, probe, offset):
        return self.runs.get_fragment(run_id, probe, offset)

    def deliver_run(self, run_id):
        return self.runs.deliver(run_id)

    def repair_run(self, run_id, probe, offset, body):
        return self.runs.repair(run_id, probe, offset, body)

    def verified_run(self, run_id, start, end):
        return self.runs.verified(run_id, start, end)

    def set_retention(self, run_id, body):
        return self.runs.set_retention(run_id, body)

    def retire_run(self, run_id, body):
        return self.runs.retire(run_id, body)

    # -- Ordered background dispatcher -------------------------------------

    def _dispatch_loop(self):
        while not self._stop.is_set():
            try:
                op = self.store.claim_head(self.instance_id, os.getpid())
            except sqlite3.OperationalError as exc:
                if OpsStore._locked(exc):
                    time.sleep(IDLE_POLL)
                    continue
                time.sleep(0.2)
                continue
            if op is None:
                self._kick.wait(IDLE_POLL)
                self._kick.clear()
                continue

            heartbeat = _Heartbeat(self.store, op['id'], self.instance_id)
            heartbeat.start()
            try:
                self._handle(op)
            except RetryableLock:
                try:
                    self.store.requeue(op['id'])
                except sqlite3.Error:
                    pass
                self._stop.wait(0.15)
            except Exception as exc:  # never leave a receipt stuck forever
                try:
                    self.store.complete(op['id'], 500, {'error': f'operation failed: {exc}'})
                except sqlite3.Error:
                    time.sleep(0.2)
            finally:
                heartbeat.stop()
                heartbeat.join(timeout=1)

    @staticmethod
    def _main_call(func, *args):
        try:
            return func(*args)
        except sqlite3.OperationalError as exc:
            if OpsStore._locked(exc):
                raise RetryableLock(str(exc))
            raise

    def _policy_already_applied(self, generation, required):
        """Crash-window reconciliation for the non-idempotent policy change."""
        try:
            with self.releases.transaction() as db:
                row = Releases.policy_row(db)
        except sqlite3.OperationalError as exc:
            if OpsStore._locked(exc):
                raise RetryableLock(str(exc))
            raise
        if row is None:
            return None
        current_generation, current_required = row
        try:
            if (current_generation == generation + 1
                    and json.loads(current_required) == sorted(required)):
                return {'generation': generation + 1, 'required': sorted(required)}
        except (ValueError, TypeError):
            return None
        return None

    def _handle(self, op):
        kind = op['kind']
        payload = json.loads(op['payload'])

        if kind == 'policy':
            generation = payload['generation']
            required = payload['required']
            try:
                result = self._main_call(self.releases.change, generation, required)
                self.store.complete(op['id'], 200, result)
            except Conflict as exc:
                applied = self._policy_already_applied(generation, required)
                if applied is not None:
                    self.store.complete(op['id'], 200, applied)
                else:
                    self.store.complete(op['id'], 409, {'error': str(exc)})
            except ValueError as exc:
                self.store.complete(op['id'], 400, {'error': str(exc)})

        elif kind == 'admit':
            try:
                result = self._main_call(
                    self.releases.admit, payload['artifact'], payload['samples'])
            except Conflict as exc:
                self.store.complete(op['id'], 409, {'error': str(exc)})
            except ValueError as exc:
                self.store.complete(op['id'], 400, {'error': str(exc)})
            else:
                self.store.complete(op['id'], 200, result)

        elif kind == 'review':
            try:
                result = self._main_call(
                    self.releases.review, payload['artifact'], payload['reviewer'],
                    payload['generation'], payload['accepted'])
            except KeyError:
                self.store.complete(op['id'], 404,
                                    {'error': 'artifact or endpoint not found'})
            except Conflict as exc:
                self.store.complete(op['id'], 409, {'error': str(exc)})
            except ValueError as exc:
                self.store.complete(op['id'], 400, {'error': str(exc)})
            else:
                self.store.complete(op['id'], 200, result)

        else:  # activate
            station = payload['station']
            artifact = payload['artifact']
            expected = payload['expected']
            try:
                target = self._main_call(self.releases.inspect, artifact)
            except KeyError:
                self.store.complete(op['id'], 404,
                                    {'error': 'artifact or endpoint not found'})
                return
            if target['stage'] != 'released':
                self.store.complete(
                    op['id'], 409,
                    {'error': f'artifact {artifact} is not released'})
                return
            snapshot = {'artifact': artifact,
                        'generation': target['generation'],
                        'samples': target['samples']}
            # This records the terminal receipt and the station switch atomically.
            self.store.finish_activation(
                op['id'], station, artifact, expected, snapshot,
                target['generation'])
