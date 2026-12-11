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
import base64
import json
import operator
import os
import re
import sqlite3
import sys
import tempfile
import threading
import time
import zlib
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

#: A station-side repair record carries the same little-endian sample coding
#: as a normal fragment, but may span fragment boundaries.
MAX_REPAIR_BYTES = 3 * 1024 * 1024  # 3 MiB wire limit per repair record
MAX_REPAIR_FRAGMENTS = 64           # at most this many confirmed fragments

#: Verified delivery emits at most this many primary samples per JSONL line.
VERIFIED_LINE_SAMPLES = 65_536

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
    repairable INTEGER NOT NULL DEFAULT 0,
    created_at REAL NOT NULL
);
CREATE TABLE IF NOT EXISTS fragments(
    run TEXT NOT NULL,
    probe TEXT NOT NULL,
    base INTEGER NOT NULL,
    n INTEGER NOT NULL,
    data BLOB NOT NULL,
    created_at REAL NOT NULL,
    crc INTEGER,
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


class Lines:
    """A streamed response with no upfront length (JSON Lines).

    The connection is closed after the final line, so a response whose size
    is only known while it is produced needs no ``Content-Length``.  Every
    yielded chunk is already wire-encoded text; the server writes it through
    the same loop used for raw deliveries and never buffers the whole body.
    """

    __slots__ = ('chunks', 'code', 'content_type')

    def __init__(self, chunks, code=200, content_type='application/x-ndjson'):
        self.chunks = chunks
        self.code = code
        self.content_type = content_type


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


def check_repair_body(body):
    """Validate a station repair record: same coding, at most 3 MiB."""
    if not isinstance(body, (bytes, bytearray, memoryview)):
        raise ValueError('expected raw sample bytes')
    size = len(body)
    if size == 0 or size > MAX_REPAIR_BYTES or size % 2:
        raise ValueError(
            'repair body must be a non-empty even number of bytes '
            f'up to {MAX_REPAIR_BYTES}')
    return bytes(body)


def digest(data):
    """First-confirmed-bytes digest used to detect equal-length corruption.

    The archive is otherwise trusted; the digest only has to catch a
    same-length bit flip in a stored shard, so a 32-bit CRC is plenty and
    costs almost nothing when fragments are confirmed.
    """
    return zlib.crc32(data) & 0xFFFFFFFF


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
        self._anchor = None
        self._init_storage()
        self._hold_open()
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
            # Repairable batches and the first-confirmed fragment digests.
            if 'repairable' not in columns:
                db.execute(
                    'ALTER TABLE runs ADD COLUMN repairable INTEGER NOT NULL DEFAULT 0')
            fragment_columns = {
                row[1] for row in db.execute('PRAGMA table_info(fragments)')}
            if 'crc' not in fragment_columns:
                # NULL marks rows confirmed by an older version; they are
                # treated as healthy and never rewritten by repairs.
                db.execute('ALTER TABLE fragments ADD COLUMN crc INTEGER')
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
        anchor, self._anchor = getattr(self, '_anchor', None), None
        if anchor is not None:
            anchor.close()

    # -- storage helpers ----------------------------------------------------

    def _connect(self):
        db = sqlite3.connect(self.db_path, timeout=10)
        db.execute('PRAGMA synchronous=FULL')
        db.execute('PRAGMA busy_timeout=10000')
        return db

    def _hold_open(self):
        """Keep one idle connection open for the store's lifetime.

        SQLite checkpoints the WAL whenever the last connection closes, so
        without a long-lived handle every short poll read rewrites pages back
        into the database file for no benefit.
        """
        if getattr(self, '_anchor', None) is None:
            self._anchor = self._connect()
        return self._anchor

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
            'repairable': bool(row[9]),
        }

    _RUN_COLUMNS = ('SELECT id, station, samples, dev_limit, calibration, '
                    'complete, decision, first_bad, keep, repairable '
                    'FROM runs')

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
            'repairable': run['repairable'],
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
        repairable = body.get('repairable', False)
        if type(repairable) is not bool:
            raise ValueError('repairable must be a boolean')
        return station, count, limit, repairable

    @staticmethod
    def _replay(run, station, count, limit, repairable):
        if (run['station'], run['samples'], run['dev_limit'],
                run['repairable']) != (station, count, limit, repairable):
            raise Conflict('run id is already open with different parameters')
        return RunsManager._view(run), 200

    def open_run(self, run_id, body):
        """Open a batch (201) or reconcile an idempotent replay (200)."""
        if not valid_id(run_id):
            raise ValueError('invalid run identifier')
        station, count, limit, repairable = self._check_params(body)

        with closing(self._connect()) as db:
            run = self._find_run(db, run_id)
            if run is None and self._is_retired(db, run_id):
                raise Gone(f'run {run_id} has been retired')
        if run is not None:
            return self._replay(run, station, count, limit, repairable)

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
                return self._replay(run, station, count, limit, repairable)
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
                                    complete, keep, repairable, created_at)
                   VALUES (?, ?, ?, ?, ?, 0, 0, ?, ?)''',
                (run_id, station, count, limit, calibration,
                 1 if repairable else 0, time.time()))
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
                '''INSERT INTO fragments(run, probe, base, n, data, created_at, crc)
                   VALUES (?, ?, ?, ?, ?, ?, ?)''',
                (run_id, probe, offset, samples, body, time.time(),
                 digest(body)))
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
        """Return the confirmed raw bytes starting exactly at ``offset``.

        A stored shard whose bytes no longer match the digest of its first
        confirmed bytes (equal-length archive corruption) answers ``409``:
        the start was confirmed, so it is not a 404, but its current bytes
        are not the archived evidence.  Healthy shards still return their
        original bytes, and shards written by older versions (NULL digest)
        keep the legacy behaviour.
        """
        if not valid_id(run_id):
            raise ValueError('invalid run identifier')
        probe = check_probe(probe)
        offset = parse_offset(offset_text)
        with closing(self._connect()) as db:
            self._require_live_run(db, run_id)  # 410 for retired, 404 unknown
            row = db.execute(
                'SELECT data, crc FROM fragments WHERE run=? AND probe=? AND base=?',
                (run_id, probe, offset)).fetchone()
        if row is None:
            raise KeyError(f'{run_id}/{probe}/{offset}')
        data, crc = bytes(row[0]), row[1]
        if crc is not None and (crc & 0xFFFFFFFF) != digest(data):
            raise Conflict(
                f'fragment {run_id}/{probe}/{offset} is corrupted; '
                'repair required')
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
                    'SELECT samples, decision, repairable FROM runs WHERE id=?',
                    (run_id,)).fetchone()
                if row is None:
                    if self._is_retired(db, run_id):
                        raise Gone(f'run {run_id} has been retired')
                    raise KeyError(run_id)
                count, decision, repairable = row
                if repairable:
                    # Repairable batches are served exclusively through the
                    # evidence-aware /verified entry, never this raw spool.
                    raise Conflict(
                        'repairable runs deliver through /runs/<id>/verified')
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

    # -- archive repair and evidence-aware delivery ----------------------------

    def repair(self, run_id, probe, offset_text, body):
        """Restore damaged shards from the station's own raw collection record.

        The record uses the same little-endian sample coding as a fragment
        but may cross fragment boundaries.  It must line up exactly with the
        confirmed fragment grid (first fragment starts at the record offset,
        the last one ends at the record end, no gaps), cover at least one
        and at most :data:`MAX_REPAIR_FRAGMENTS` complete confirmed
        fragments, and stay inside the probe.

        Every covered fragment — healthy ones included — must agree with the
        bytes first confirmed for that shard: a healthy shard is compared
        directly, a damaged shard's replacement must hash to the immutable
        first-confirmed digest.  A single failure rejects the whole request,
        so a repair is all-or-nothing; a valid record is idempotent and may
        be resubmitted any number of times.
        """
        if not valid_id(run_id):
            raise ValueError('invalid run identifier')
        probe = check_probe(probe)
        offset = parse_offset(offset_text)
        body = check_repair_body(body)
        samples = len(body) // 2
        record_end = offset + samples

        with self._immediate() as db:
            run = self._require_live_run(db, run_id)
            count = run['samples']
            if not run['repairable'] or run['decision'] != 'released':
                raise Conflict(
                    'repair is only open to released, repairable runs')
            if record_end > count:
                raise ValueError('repair range exceeds the probe sample count')

            covered = db.execute(
                '''SELECT base, n, data, crc FROM fragments
                   WHERE run=? AND probe=? AND base < ? AND base + n > ?
                   ORDER BY base''',
                (run_id, probe, record_end, offset)).fetchall()
            # Grid/boundary/coverage problems are malformed requests (400).
            if not covered:
                raise ValueError('repair record covers no confirmed fragment')
            if len(covered) > MAX_REPAIR_FRAGMENTS:
                raise ValueError(
                    f'a repair record covers at most {MAX_REPAIR_FRAGMENTS} '
                    'confirmed fragments')
            first_base = covered[0][0]
            last_base, last_n = covered[-1][0], covered[-1][1]
            if first_base != offset or last_base + last_n != record_end:
                raise ValueError(
                    'repair record must start and end on confirmed fragment '
                    'boundaries')
            cursor = first_base
            for base, n, _data, _crc in covered:
                if base != cursor:
                    raise ValueError(
                        'repair record must cover whole fragments with no gaps')
                cursor = base + n

            updates = []
            for base, n, stored, crc in covered:
                stored = bytes(stored)
                rel = base - offset
                candidate = body[rel * 2:(rel + n) * 2]
                if stored == candidate:
                    # The archive already holds these bytes.  When the shard
                    # is damaged the station record repeats the corrupted
                    # value: it cannot serve as a repair.
                    if crc is not None and (crc & 0xFFFFFFFF) != digest(stored):
                        raise Conflict(
                            f'repair record keeps corrupted fragment at {base}')
                    continue
                # A differing record is only acceptable for a shard whose
                # stored bytes actually fail their first-confirmed digest,
                # and only when the replacement restores those bytes.
                if crc is None or (crc & 0xFFFFFFFF) == digest(stored):
                    raise Conflict(
                        f'repair record disagrees with healthy fragment at {base}')
                if (crc & 0xFFFFFFFF) != digest(candidate):
                    raise Conflict(
                        f'repair record does not restore fragment at {base}')
                updates.append((candidate, run_id, probe, base))

            for candidate, rid, prb, base in updates:
                # Only the blob changes: fragment start, length and the
                # immutable first-confirmed digest stay in place.
                db.execute(
                    'UPDATE fragments SET data=? WHERE run=? AND probe=? AND base=?',
                    (candidate, rid, prb, base))
            view = self._view(self._find_run(db, run_id))
        return view, 200

    def verified(self, run_id, start, end):
        """Open an evidence-aware JSON Lines delivery of a primary interval.

        Eligibility (known/live, repairable, released, in-bounds non-empty
        range) is settled before the first byte so contract failures are
        ordinary JSON error responses; the streamed body then re-verifies
        the archive at every step instead of trusting an opening snapshot.
        """
        if not valid_id(run_id):
            raise ValueError('invalid run identifier')
        if type(start) is not int or type(end) is not int:
            raise ValueError('start and end must be integers')
        with closing(self._connect()) as db:
            run = self._require_live_run(db, run_id)
            count = run['samples']
            if not 0 <= start < end <= count:
                raise ValueError(
                    'range must be non-empty and inside the batch: '
                    f'0 <= start < end <= {count}')
            if not run['repairable'] or run['decision'] != 'released':
                raise Conflict(
                    'verified delivery requires a released, repairable run')
        return Lines(self._verified_lines(run_id, start, end))

    @staticmethod
    def _terminal(next_pos, status):
        return (json.dumps({'next': next_pos, 'status': status},
                           ensure_ascii=False) + '\n').encode()

    def _verified_lines(self, run_id, start, end):
        """Yield JSONL lines, re-checking both probes against the archive.

        Each primary position is emitted only once the primary shard and
        every overlapping witness shard have been read and matched against
        their first-confirmed digests *in this request*.  Corruption
        appearing while the response is in flight therefore stops the
        stream at the intersection of the damaged shard and the requested
        range; bytes already verified earlier in the same response remain
        deliverable.  Queries are short, autocommitted reads, so a paused
        client holds no SQLite snapshot and no spool file is created.
        """
        primary_sql = (
            'SELECT base, n, data, crc FROM fragments '
            "WHERE run=? AND probe='primary' AND base<=? AND base+n>? "
            'ORDER BY base LIMIT 1')
        witness_sql = (
            'SELECT base, n, data, crc FROM fragments '
            "WHERE run=? AND probe='witness' AND base<? AND base+n>? "
            'ORDER BY base')
        db = self._connect()
        try:
            pos = start
            while pos < end:
                row = db.execute(primary_sql, (run_id, pos, pos)).fetchone()
                if row is None:
                    # No confirmed primary fragment covers this position.
                    yield self._terminal(pos, 'needs_repair')
                    return
                base, n, data, crc = row
                data = bytes(data)
                if crc is not None and (crc & 0xFFFFFFFF) != digest(data):
                    # Damaged primary shard: stop at its entry into the range.
                    yield self._terminal(max(base, pos), 'needs_repair')
                    return
                stop = min(base + n, end)

                # Walk every witness shard overlapping [pos, stop) to find
                # the first position whose two-probe evidence is incomplete.
                # Rows stream one at a time so the peak footprint stays at
                # one shard per probe.
                good_until = pos
                witness_cursor = db.execute(witness_sql, (run_id, stop, pos))
                blocked = False
                for wb, _wn, wdata, wcrc in witness_cursor:
                    if wb > good_until:
                        break  # a gap in the confirmed witness coverage
                    wdata = bytes(wdata)
                    if wcrc is not None and (wcrc & 0xFFFFFFFF) != digest(wdata):
                        # A damaged witness shard still leaves every earlier
                        # position (up to its start) fully evidenced.
                        good_until = max(good_until, wb)
                        blocked = True
                        break
                    good_until = max(good_until, wb + _wn)
                witness_cursor.close()

                # Only the verified prefix of this primary shard is sent;
                # the first under-evidenced position is the resume point.
                emit_until = min(good_until, stop)
                segment = data[(pos - base) * 2:(emit_until - base) * 2]
                sent = 0
                while sent < len(segment):
                    step = min(VERIFIED_LINE_SAMPLES * 2, len(segment) - sent)
                    line = {
                        'offset': pos + sent // 2,
                        'data': base64.b64encode(
                            segment[sent:sent + step]).decode('ascii'),
                    }
                    yield (json.dumps(line, ensure_ascii=False) + '\n').encode()
                    sent += step
                if emit_until < stop:
                    yield self._terminal(emit_until, 'needs_repair')
                    return
                pos = stop
            yield self._terminal(end, 'complete')
        finally:
            db.close()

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
