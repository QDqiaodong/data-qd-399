"""Dual-probe measurement batches with durable raw sample fragments.

A *run* (product batch) is opened against an enabled station and freezes the
station's full install snapshot (``calibration``) at open time, so a later
station cutover never changes the calibration an already-open batch is
checked against.  Collectors then push raw little-endian signed 16-bit
sample fragments for the ``primary`` and ``witness`` probes in arbitrary
order and arbitrary non-overlapping shards.

Everything lives in a dedicated sidecar database ``<calibration-path>.runs``
(WAL, ``synchronous=FULL``) next to the calibration file and the receipts
sidecar.  This is a third, independent lock domain: intake of fragments never
touches the calibration database (a maintenance transaction may hold its
write lock for seconds) and never blocks the receipts queue, while every
broker opened against the same path sees the same confirmed fragments and
verdicts — including after a force-kill and cold restart.

Fragment confirmation is atomic per request: the body is only judged once it
has been received completely, so a paused or interrupted transfer reserves
nothing.  An exact replay (same probe, same start offset, same bytes)
returns ``200``; any other overlap with already-confirmed ranges is a
``409``.  Confirmed coverage is tracked per probe in the same transaction,
so completeness is an O(1) check instead of a table scan.

Quality control runs in a small per-broker checker thread.  As soon as both
probes are fully covered (or when a broker starts and finds complete but
undecided batches) it compares the two probes sample by sample, streaming
fragments in offset order so peak memory stays bounded by the fragment size
rather than the batch size.  The verdict is deterministic — the earliest
out-of-limit sample index — and is written with a guarded ``UPDATE ... WHERE
decision IS NULL``, so checkers in two brokers sharing the path can race
without ever producing diverging decisions.
"""

import array
import json
import operator
import os
import re
import sqlite3
import sys
import tempfile
import threading
import time
from contextlib import closing, contextmanager

from releases import Conflict

#: Identifier grammar shared with every other broker resource.
ID_RE = re.compile(r'[A-Za-z0-9_-]{1,40}\Z')

#: Sample offsets are plain zero-based decimal integers in the path.
OFFSET_RE = re.compile(r'[0-9]{1,20}\Z')

PROBES = ('primary', 'witness')

#: Contract limits (inclusive).
MAX_RUNS = 16
MAX_COUNT = 8_388_608          # 2**23 samples per probe
MAX_LIMIT = 65_535
MAX_FRAGMENT_BYTES = 1024 * 1024  # 1 MiB wire limit per fragment

#: At most this many retired batch ids stay answerable (with 410) per store.
MAX_RETIRED = 64

#: Separate open-time capacity: two probes, two bytes per sample, reserved
#: for the whole batch at open time, before any fragment has arrived.
OPEN_QUOTA_BYTES = 80 * 1024 * 1024
BYTES_PER_SAMPLE = 2

#: A truncating checkpoint returns disk blocks after a retire; a pinned
#: reader (e.g. an in-flight delivery snapshot) must make it fail fast and
#: retry inside the retire confirmation budget instead of blocking.
CHECKPOINT_BUSY_TIMEOUT_MS = 250
RETIRE_CHECKPOINT_BUDGET_SECONDS = 4.0

#: Delivery spools live next to the database so a paused download never
#: pins a SQLite snapshot (which would block WAL truncation on retire).
SPOOL_PREFIX = '.deliver-'
SPOOL_CHUNK_BYTES = 1024 * 1024

#: The checker re-scans for undecided complete runs at this interval; a
#: completing fragment upload kicks it for an immediate pass.
CHECK_POLL_SECONDS = 0.25

_BIG_ENDIAN = sys.byteorder == 'big'

class Gone(Exception):
    """The batch existed once, has been retired and all its data is gone."""


SCHEMA = '''
CREATE TABLE IF NOT EXISTS runs(
    id TEXT PRIMARY KEY,
    station TEXT NOT NULL,
    samples INTEGER NOT NULL,
    dev_limit INTEGER NOT NULL,
    calibration TEXT NOT NULL,
    complete INTEGER NOT NULL DEFAULT 0,
    decision TEXT,
    first_bad INTEGER,
    keep INTEGER NOT NULL DEFAULT 0,
    created_at REAL NOT NULL
);
CREATE TABLE IF NOT EXISTS fragments(
    run TEXT NOT NULL,
    probe TEXT NOT NULL,
    base INTEGER NOT NULL,
    n INTEGER NOT NULL,
    data BLOB NOT NULL,
    created_at REAL NOT NULL,
    PRIMARY KEY (run, probe, base)
);
CREATE TABLE IF NOT EXISTS coverage(
    run TEXT NOT NULL,
    probe TEXT NOT NULL,
    n INTEGER NOT NULL,
    PRIMARY KEY (run, probe)
);
CREATE TABLE IF NOT EXISTS retired(
    id TEXT PRIMARY KEY,
    retired_at REAL NOT NULL
);
'''


def valid_id(value):
    return isinstance(value, str) and ID_RE.fullmatch(value) is not None


class Raw:
    """A non-JSON HTTP response: byte content with a known length.

    ``chunks`` is either a bytes-like object or an iterable of bytes-like
    objects (used to stream large deliveries straight from the database
    without materialising them in memory).
    """

    __slots__ = ('chunks', 'length', 'code')

    def __init__(self, chunks, length, code=200):
        self.chunks = chunks
        self.length = length
        self.code = code


def parse_offset(text):
    """Parse a zero-based decimal sample offset or raise ``ValueError``."""
    if not isinstance(text, str) or OFFSET_RE.fullmatch(text) is None:
        raise ValueError('invalid sample offset')
    return int(text)


def check_probe(probe):
    if probe not in PROBES:
        raise ValueError('invalid probe identifier')
    return probe


def check_fragment_body(body):
    """Validate the wire body: non-empty, even-sized, at most 1 MiB."""
    if not isinstance(body, (bytes, bytearray, memoryview)):
        raise ValueError('expected raw sample bytes')
    size = len(body)
    if size == 0 or size > MAX_FRAGMENT_BYTES or size % 2:
        raise ValueError(
            'fragment body must be a non-empty even number of bytes '
            f'up to {MAX_FRAGMENT_BYTES}')
    return bytes(body)


def _scan(chunk_p, pos_p, chunk_w, pos_w, nbytes, limit):
    """First out-of-limit sample index within one aligned window.

    Compares ``chunk_p[pos_p:pos_p+nbytes]`` against
    ``chunk_w[pos_w:pos_w+nbytes]`` (little-endian signed 16-bit samples).
    Returns the window-relative index of the first sample whose absolute
    deviation exceeds ``limit``, or ``None``.
    """
    raw_p = chunk_p[pos_p:pos_p + nbytes]
    raw_w = chunk_w[pos_w:pos_w + nbytes]
    if raw_p == raw_w:  # memcmp fast path: identical shards
        return None
    samples_p = array.array('h')
    samples_p.frombytes(raw_p)
    samples_w = array.array('h')
    samples_w.frombytes(raw_w)
    if _BIG_ENDIAN:
        samples_p.byteswap()
        samples_w.byteswap()
    # C-speed rejection: only windows that actually contain a violation pay
    # for the per-element Python scan below.
    if (max(map(operator.sub, samples_p, samples_w)) <= limit
            and min(map(operator.sub, samples_p, samples_w)) >= -limit):
        return None
    for index, (left, right) in enumerate(zip(samples_p, samples_w)):
        delta = left - right
        if delta > limit or delta < -limit:
            return index
    return None


def first_deviation(primary, witness, count, limit):
    """Earliest sample index whose absolute deviation exceeds ``limit``.

    ``primary`` and ``witness`` are iterators of bytes chunks that together
    cover exactly ``count`` samples each, in offset order.  Returns the
    index, or ``None`` when every sample is within ``limit``.
    """
    chunk_p, pos_p = b'', 0
    chunk_w, pos_w = b'', 0
    index = 0
    while index < count:
        if pos_p == len(chunk_p):
            chunk_p, pos_p = next(primary), 0
        if pos_w == len(chunk_w):
            chunk_w, pos_w = next(witness), 0
        nbytes = min(len(chunk_p) - pos_p, len(chunk_w) - pos_w)
        bad = _scan(chunk_p, pos_p, chunk_w, pos_w, nbytes, limit)
        if bad is not None:
            return index + bad
        index += nbytes // 2
        pos_p += nbytes
        pos_w += nbytes
    return None


class RunsManager:
    """Batch lifecycle, fragment intake and quality control for one path."""

    def __init__(self, calibration_path, station_snapshot):
        self.calibration_path = str(calibration_path)
        self.db_path = self.calibration_path + '.runs'
        #: callable(station) -> {'artifact', 'generation', 'samples'} or
        #: KeyError for a station that was never enabled.
        self.station_snapshot = station_snapshot
        self._init_storage()
        self._stop = threading.Event()
        self._kick = threading.Event()
        self._checker = threading.Thread(
            target=self._check_loop, name='runs-check', daemon=True)
        self._checker.start()

    def _init_storage(self):
        """Open the sidecar and make every store auto-vacuum capable.

        Retiring a batch deletes its rows and then truncates the WAL; with
        ``auto_vacuum=FULL`` the freed database pages are returned to the
        filesystem by the checkpoint itself.  Stores created by earlier
        versions default to ``auto_vacuum=NONE``; the one-time mode change is
        followed by a VACUUM, which is skipped (and retried by a peer) when
        another broker holds the database.
        """
        with closing(self._connect()) as db:
            had_runs = db.execute(
                "SELECT 1 FROM sqlite_master WHERE type='table' AND name='runs'"
            ).fetchone() is not None
            mode = db.execute('PRAGMA auto_vacuum').fetchone()[0]
            if not had_runs and mode != 1:
                # On an empty store the auto_vacuum mode must be chosen
                # before journal_mode=WAL takes effect; a later pragma on a
                # WAL file is silently ignored without a VACUUM.
                db.execute('PRAGMA auto_vacuum=FULL')
                mode = 1
            db.execute('PRAGMA journal_mode=WAL')
            db.executescript(SCHEMA)
            # Upgrade stores created before retention existed.
            columns = {row[1] for row in db.execute('PRAGMA table_info(runs)')}
            if 'keep' not in columns:
                db.execute(
                    'ALTER TABLE runs ADD COLUMN keep INTEGER NOT NULL DEFAULT 0')
        if mode != 1:  # 1 = FULL; 0 = NONE; 2 = INCREMENTAL
            # A populated legacy store needs the mode change plus one VACUUM
            # to reorganise its pages; a peer broker holding the database
            # makes the VACUUM retry instead of failing the open.
            with closing(self._connect()) as db:
                db.execute('PRAGMA busy_timeout=10000')
                for attempt in range(5):
                    if db.execute('PRAGMA auto_vacuum').fetchone()[0] == 1:
                        break
                    db.execute('PRAGMA auto_vacuum=FULL')
                    try:
                        db.execute('VACUUM')
                        break
                    except sqlite3.OperationalError as exc:
                        if not self._locked(exc) or attempt == 4:
                            raise
                        time.sleep(0.1)
        # Finish any space return interrupted by a previous process exit and
        # sweep delivery spools whose broker never came back.
        with closing(self._connect()) as db:
            db.execute('PRAGMA busy_timeout=2000')
            try:
                db.execute('PRAGMA wal_checkpoint(TRUNCATE)')
            except sqlite3.OperationalError:
                pass
        self._sweep_spools()

    def _sweep_spools(self):
        directory = os.path.dirname(os.path.abspath(self.db_path)) or '.'
        try:
            names = os.listdir(directory)
        except FileNotFoundError:
            return
        for name in names:
            if name.startswith(SPOOL_PREFIX):
                try:
                    os.unlink(os.path.join(directory, name))
                except FileNotFoundError:
                    pass
                except OSError:
                    pass

    def close(self):
        if self._stop.is_set():
            return
        self._stop.set()
        self._kick.set()
        self._checker.join(timeout=2)

    # -- storage helpers ----------------------------------------------------

    def _connect(self):
        db = sqlite3.connect(self.db_path, timeout=10)
        db.execute('PRAGMA synchronous=FULL')
        db.execute('PRAGMA busy_timeout=10000')
        return db

    @staticmethod
    def _locked(exc):
        text = str(exc).lower()
        return 'locked' in text or 'busy' in text

    @contextmanager
    def _immediate(self):
        db = self._connect()
        try:
            db.execute('BEGIN IMMEDIATE')
            yield db
            db.commit()
        except Exception:
            db.rollback()
            raise
        finally:
            db.close()

    @staticmethod
    def _row_to_run(row):
        return {
            'id': row[0], 'station': row[1], 'samples': row[2],
            'dev_limit': row[3], 'calibration': row[4], 'complete': row[5],
            'decision': row[6], 'first_bad': row[7], 'keep': bool(row[8]),
        }

    _RUN_COLUMNS = ('SELECT id, station, samples, dev_limit, calibration, '
                    'complete, decision, first_bad, keep FROM runs')

    def _is_retired(self, db, run_id):
        return db.execute(
            'SELECT 1 FROM retired WHERE id=?', (run_id,)).fetchone() is not None

    def _find_run(self, db, run_id):
        row = db.execute(self._RUN_COLUMNS + ' WHERE id=?', (run_id,)).fetchone()
        return None if row is None else self._row_to_run(row)

    def _require_live_run(self, db, run_id):
        """Look up a batch, mapping a retired id to 410 and an unknown one
        to 404.  Every batch-specific endpoint funnels through here so a
        retired id is never mistaken for an unknown one."""
        run = self._find_run(db, run_id)
        if run is not None:
            return run
        if self._is_retired(db, run_id):
            raise Gone(f'run {run_id} has been retired')
        raise KeyError(run_id)

    @staticmethod
    def _view(run):
        if run['decision'] is not None:
            state = run['decision']
        elif run['complete']:
            state = 'checking'
        else:
            state = 'recording'
        view = {
            'id': run['id'],
            'station': run['station'],
            'count': run['samples'],
            'limit': run['dev_limit'],
            'calibration': json.loads(run['calibration']),
            'state': state,
        }
        if run['decision'] == 'held':
            view['first_bad'] = run['first_bad']
        return view

    # -- batch open / query ---------------------------------------------------

    @staticmethod
    def _check_params(body):
        if not isinstance(body, dict):
            raise ValueError('expected request object')
        station = body.get('station')
        count = body.get('count')
        limit = body.get('limit')
        if not valid_id(station):
            raise ValueError('invalid station identifier')
        if type(count) is not int or not 1 <= count <= MAX_COUNT:
            raise ValueError(
                f'count must be an integer in 1..{MAX_COUNT}')
        if type(limit) is not int or not 0 <= limit <= MAX_LIMIT:
            raise ValueError(
                f'limit must be an integer in 0..{MAX_LIMIT}')
        return station, count, limit

    @staticmethod
    def _replay(run, station, count, limit):
        if (run['station'], run['samples'], run['dev_limit']) != (station, count, limit):
            raise Conflict('run id is already open with different parameters')
        return RunsManager._view(run), 200

    def open_run(self, run_id, body):
        """Open a batch (201) or reconcile an idempotent replay (200)."""
        if not valid_id(run_id):
            raise ValueError('invalid run identifier')
        station, count, limit = self._check_params(body)

        with closing(self._connect()) as db:
            run = self._find_run(db, run_id)
            if run is None and self._is_retired(db, run_id):
                raise Gone(f'run {run_id} has been retired')
        if run is not None:
            return self._replay(run, station, count, limit)

        # The open-time station install snapshot is frozen into the batch;
        # a later station cutover must not change it.  KeyError -> 404.
        snapshot = self.station_snapshot(station)
        calibration = json.dumps(snapshot, ensure_ascii=False)
        # Both probes' full raw size is reserved up front, before any
        # fragment has been confirmed, plus the per-database batch cap.
        reserved = count * BYTES_PER_SAMPLE * len(PROBES)

        with self._immediate() as db:
            run = self._find_run(db, run_id)
            if run is not None:  # a concurrent opener committed first
                return self._replay(run, station, count, limit)
            if self._is_retired(db, run_id):
                raise Gone(f'run {run_id} has been retired')
            total = db.execute('SELECT COUNT(*) FROM runs').fetchone()[0]
            if total >= MAX_RUNS:
                raise Conflict(f'capacity of {MAX_RUNS} runs per database reached')
            quota = db.execute(
                'SELECT COALESCE(SUM(samples), 0) * ? * ? FROM runs',
                (BYTES_PER_SAMPLE, len(PROBES))).fetchone()[0]
            if quota + reserved > OPEN_QUOTA_BYTES:
                raise Conflict(
                    f'open quota of {OPEN_QUOTA_BYTES // (1024 * 1024)} MiB '
                    'would be exceeded')
            db.execute(
                '''INSERT INTO runs(id, station, samples, dev_limit, calibration,
                                    complete, keep, created_at)
                   VALUES (?, ?, ?, ?, ?, 0, 0, ?)''',
                (run_id, station, count, limit, calibration, time.time()))
            return self._view(self._find_run(db, run_id)), 201

    def get_run(self, run_id):
        if not valid_id(run_id):
            raise ValueError('invalid run identifier')
        with closing(self._connect()) as db:
            return self._view(self._require_live_run(db, run_id))

    # -- fragment intake / query ----------------------------------------------

    def post_fragment(self, run_id, probe, offset_text, body):
        """Confirm a raw fragment (201), reconcile an exact replay (200)."""
        if not valid_id(run_id):
            raise ValueError('invalid run identifier')
        probe = check_probe(probe)
        offset = parse_offset(offset_text)
        body = check_fragment_body(body)
        samples = len(body) // 2

        completed = False
        with self._immediate() as db:
            run = self._require_live_run(db, run_id)
            count = run['samples']
            if offset + samples > count:
                raise ValueError('fragment range exceeds the probe sample count')
            end = offset + samples
            overlaps = db.execute(
                '''SELECT base, n, data FROM fragments
                   WHERE run=? AND probe=? AND base < ? AND base + n > ?
                   ORDER BY base''',
                (run_id, probe, end, offset)).fetchall()
            if overlaps:
                hit = overlaps[0]
                if (len(overlaps) == 1 and hit[0] == offset
                        and hit[1] == samples and bytes(hit[2]) == body):
                    return self._view(run), 200
                raise Conflict('fragment overlaps an already confirmed range')

            db.execute(
                '''INSERT INTO fragments(run, probe, base, n, data, created_at)
                   VALUES (?, ?, ?, ?, ?, ?)''',
                (run_id, probe, offset, samples, body, time.time()))
            db.execute(
                '''INSERT INTO coverage(run, probe, n) VALUES (?, ?, ?)
                   ON CONFLICT(run, probe) DO UPDATE SET n = n + excluded.n''',
                (run_id, probe, samples))
            covered = dict(db.execute(
                'SELECT probe, n FROM coverage WHERE run=?', (run_id,)))
            if covered.get('primary') == count and covered.get('witness') == count:
                completed = db.execute(
                    'UPDATE runs SET complete=1 WHERE id=? AND complete=0',
                    (run_id,)).rowcount == 1
            view = self._view(self._find_run(db, run_id))

        if completed:
            self._kick.set()
        return view, 201

    def get_fragment(self, run_id, probe, offset_text):
        """Return the confirmed raw bytes starting exactly at ``offset``."""
        if not valid_id(run_id):
            raise ValueError('invalid run identifier')
        probe = check_probe(probe)
        offset = parse_offset(offset_text)
        with closing(self._connect()) as db:
            self._require_live_run(db, run_id)  # 410 for retired, 404 unknown
            row = db.execute(
                'SELECT data FROM fragments WHERE run=? AND probe=? AND base=?',
                (run_id, probe, offset)).fetchone()
        if row is None:
            raise KeyError(f'{run_id}/{probe}/{offset}')
        data = bytes(row[0])
        return Raw(data, len(data))

    # -- delivery ---------------------------------------------------------------

    def deliver(self, run_id):
        """Spool every primary sample in order, then stream the spool file.

        Only a ``released`` batch is deliverable.  The database snapshot is
        held only while the confirmed bytes are copied into a private temp
        file in the data directory; streaming afterwards keeps no SQLite
        read transaction open, so a client that pauses the download never
        blocks the WAL truncation that returns a retired batch's disk space.
        A delivery whose response headers were already sent always owns a
        complete private copy and finishes with the original bytes, even if
        the batch is retired while the transfer is paused.
        """
        if not valid_id(run_id):
            raise ValueError('invalid run identifier')
        spool_path = None
        with closing(self._connect()) as db:
            db.execute('BEGIN')
            try:
                row = db.execute(
                    'SELECT samples, decision FROM runs WHERE id=?',
                    (run_id,)).fetchone()
                if row is None:
                    if self._is_retired(db, run_id):
                        raise Gone(f'run {run_id} has been retired')
                    raise KeyError(run_id)
                count, decision = row
                if decision != 'released':
                    raise Conflict('run is not released for delivery')
                spool = tempfile.NamedTemporaryFile(
                    prefix=SPOOL_PREFIX,
                    dir=os.path.dirname(os.path.abspath(self.db_path)) or '.',
                    delete=False)
                spool_path = spool.name
                try:
                    for (data,) in db.execute(
                            'SELECT data FROM fragments WHERE run=? '
                            "AND probe='primary' ORDER BY base", (run_id,)):
                        spool.write(data)
                    spool.flush()
                    os.fsync(spool.fileno())
                finally:
                    spool.close()
            except BaseException:
                if spool_path is not None:
                    try:
                        os.unlink(spool_path)
                    except OSError:
                        pass
                raise
            finally:
                db.rollback()

        def chunks():
            try:
                with open(spool_path, 'rb') as handle:
                    while True:
                        chunk = handle.read(SPOOL_CHUNK_BYTES)
                        if not chunk:
                            break
                        yield chunk
            finally:
                try:
                    os.unlink(spool_path)
                except FileNotFoundError:
                    pass

        return Raw(chunks(), count * 2)

    # -- retention and retirement ----------------------------------------------

    def set_retention(self, run_id, body):
        """Pin (``keep:true``) or release (``keep:false``) a batch's evidence.

        The default is not kept; an auditor's explicit choice is durable and
        survives broker restarts.  Retired ids answer 410, unknown ids 404.
        """
        if not valid_id(run_id):
            raise ValueError('invalid run identifier')
        if not isinstance(body, dict) or type(body.get('keep')) is not bool:
            raise ValueError('request must be {"keep": <boolean>}')
        keep = body['keep']
        with self._immediate() as db:
            run = self._find_run(db, run_id)
            if run is None:
                if self._is_retired(db, run_id):
                    raise Gone(f'run {run_id} has been retired')
                raise KeyError(run_id)
            db.execute('UPDATE runs SET keep=? WHERE id=?',
                       (1 if keep else 0, run_id))
        return {'keep': keep}

    def retire(self, run_id, body):
        """Delete a decidable, unkept batch and return its disk quota.

        Eligibility, the tombstone insert and the row deletes commit in one
        transaction: a process exit at any point leaves either the complete
        old batch or the retired state, never a partially visible one.
        Replaying a retired id is an idempotent 200.  A paused download
        keeps only its private delivery spool open, so the truncating
        checkpoint after the commit can still return the batch's blocks.
        """
        if not valid_id(run_id):
            raise ValueError('invalid run identifier')
        if not isinstance(body, dict):
            raise ValueError('expected request object')

        with self._immediate() as db:
            run = self._find_run(db, run_id)
            if run is None:
                # The authoritative check lives inside the write
                # transaction: a concurrent retire may have committed the
                # tombstone after an outer read snapshot was taken.
                if self._is_retired(db, run_id):
                    return {'retired': run_id}
                raise KeyError(run_id)
            if run['keep']:
                raise Conflict('run is retained for forensic evidence')
            if run['decision'] is None:
                # Still recording, or complete but inside the QC window.
                raise Conflict('run has no final quality decision yet')
            retired_count = db.execute(
                'SELECT COUNT(*) FROM retired').fetchone()[0]
            if retired_count >= MAX_RETIRED:
                raise Conflict(
                    f'retired-id memory limit of {MAX_RETIRED} reached')
            now = time.time()
            db.execute('INSERT INTO retired(id, retired_at) VALUES (?, ?)',
                       (run_id, now))
            db.execute('DELETE FROM coverage WHERE run=?', (run_id,))
            db.execute('DELETE FROM fragments WHERE run=?', (run_id,))
            db.execute('DELETE FROM runs WHERE id=?', (run_id,))

        self._truncate_wal()
        return {'retired': run_id}

    def _truncate_wal(self):
        """Return freed pages to the filesystem, bounded by the retire budget.

        A live snapshot makes the truncating checkpoint return busy instead
        of blocking; the next retry (or the startup checkpoint) finishes it.
        """
        deadline = time.monotonic() + RETIRE_CHECKPOINT_BUDGET_SECONDS
        with closing(self._connect()) as db:
            db.execute(f'PRAGMA busy_timeout={CHECKPOINT_BUSY_TIMEOUT_MS}')
            while True:
                try:
                    row = db.execute(
                        'PRAGMA wal_checkpoint(TRUNCATE)').fetchone()
                except sqlite3.OperationalError as exc:
                    if not self._locked(exc):
                        raise
                    row = (1, -1, -1)
                if row[0] == 0 or time.monotonic() >= deadline:
                    return
                time.sleep(0.05)

    # -- quality control --------------------------------------------------------

    def _judge(self, run_id, count, limit):
        """Compare both probes sample by sample, streaming from the store."""
        with closing(self._connect()) as db:
            cursors = []
            for probe in PROBES:
                cursor = db.execute(
                    'SELECT data FROM fragments WHERE run=? AND probe=? '
                    'ORDER BY base', (run_id, probe))
                cursors.append(self._rows(cursor))
            bad = first_deviation(cursors[0], cursors[1], count, limit)
        if bad is None:
            return 'released', None
        return 'held', bad

    @staticmethod
    def _rows(cursor):
        # Row-at-a-time iteration keeps peak memory at one shard.
        for (data,) in cursor:
            yield data

    def _decide_pending(self):
        with closing(self._connect()) as db:
            pending = db.execute(
                'SELECT id, samples, dev_limit FROM runs '
                'WHERE complete=1 AND decision IS NULL').fetchall()
        for run_id, count, limit in pending:
            decision, first_bad = self._judge(run_id, count, limit)
            with closing(self._connect()) as db:
                db.execute('BEGIN IMMEDIATE')
                try:
                    # Guarded write-once update: a peer broker's checker may
                    # commit the same deterministic verdict concurrently.
                    db.execute(
                        'UPDATE runs SET decision=?, first_bad=? '
                        'WHERE id=? AND decision IS NULL',
                        (decision, first_bad, run_id))
                    db.commit()
                except Exception:
                    db.rollback()
                    raise

    def _check_loop(self):
        while not self._stop.is_set():
            try:
                self._decide_pending()
            except Exception:
                # Never let the checker die; the next pass retries.
                pass
            self._kick.wait(CHECK_POLL_SECONDS)
            self._kick.clear()
