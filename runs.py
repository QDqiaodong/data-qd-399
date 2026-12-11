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
import re
import sqlite3
import sys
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

#: The checker re-scans for undecided complete runs at this interval; a
#: completing fragment upload kicks it for an immediate pass.
CHECK_POLL_SECONDS = 0.25

_BIG_ENDIAN = sys.byteorder == 'big'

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
        with closing(self._connect()) as db:
            db.execute('PRAGMA journal_mode=WAL')
            db.executescript(SCHEMA)
        self._stop = threading.Event()
        self._kick = threading.Event()
        self._checker = threading.Thread(
            target=self._check_loop, name='runs-check', daemon=True)
        self._checker.start()

    def close(self):
        self._stop.set()
        self._kick.set()
        self._checker.join(timeout=2)

    # -- storage helpers ----------------------------------------------------

    def _connect(self):
        db = sqlite3.connect(self.db_path, timeout=10)
        db.execute('PRAGMA synchronous=FULL')
        db.execute('PRAGMA busy_timeout=10000')
        return db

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
            'decision': row[6], 'first_bad': row[7],
        }

    _RUN_COLUMNS = ('SELECT id, station, samples, dev_limit, calibration, '
                    'complete, decision, first_bad FROM runs')

    def _find_run(self, db, run_id):
        row = db.execute(self._RUN_COLUMNS + ' WHERE id=?', (run_id,)).fetchone()
        return None if row is None else self._row_to_run(row)

    def _require_run(self, db, run_id):
        run = self._find_run(db, run_id)
        if run is None:
            raise KeyError(run_id)
        return run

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
        if run is not None:
            return self._replay(run, station, count, limit)

        # The open-time station install snapshot is frozen into the batch;
        # a later station cutover must not change it.  KeyError -> 404.
        snapshot = self.station_snapshot(station)
        calibration = json.dumps(snapshot, ensure_ascii=False)

        with self._immediate() as db:
            run = self._find_run(db, run_id)
            if run is not None:  # a concurrent opener committed first
                return self._replay(run, station, count, limit)
            total = db.execute('SELECT COUNT(*) FROM runs').fetchone()[0]
            if total >= MAX_RUNS:
                raise Conflict(f'capacity of {MAX_RUNS} runs per database reached')
            db.execute(
                '''INSERT INTO runs(id, station, samples, dev_limit, calibration,
                                    complete, created_at)
                   VALUES (?, ?, ?, ?, ?, 0, ?)''',
                (run_id, station, count, limit, calibration, time.time()))
            return self._view(self._require_run(db, run_id)), 201

    def get_run(self, run_id):
        if not valid_id(run_id):
            raise ValueError('invalid run identifier')
        with closing(self._connect()) as db:
            return self._view(self._require_run(db, run_id))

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
            run = self._require_run(db, run_id)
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
            view = self._view(self._require_run(db, run_id))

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
            row = db.execute(
                'SELECT data FROM fragments WHERE run=? AND probe=? AND base=?',
                (run_id, probe, offset)).fetchone()
        if row is None:
            raise KeyError(f'{run_id}/{probe}/{offset}')
        data = bytes(row[0])
        return Raw(data, len(data))

    # -- delivery ---------------------------------------------------------------

    def deliver(self, run_id):
        """Stream every primary sample in offset order (released runs only)."""
        if not valid_id(run_id):
            raise ValueError('invalid run identifier')
        with closing(self._connect()) as db:
            row = db.execute(
                'SELECT samples, decision FROM runs WHERE id=?',
                (run_id,)).fetchone()
        if row is None:
            raise KeyError(run_id)
        count, decision = row
        if decision != 'released':
            raise Conflict('run is not released for delivery')
        return Raw(self._stream(run_id, 'primary'), count * 2)

    def _stream(self, run_id, probe):
        db = self._connect()
        try:
            # One row at a time: a shard may be a full MiB, so batching
            # fetches would multiply peak memory by the batch size.
            for (data,) in db.execute(
                    'SELECT data FROM fragments WHERE run=? AND probe=? '
                    'ORDER BY base', (run_id, probe)):
                yield data
        finally:
            db.close()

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
