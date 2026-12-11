"""Source handoff packages and receiving-lab archives.

A handoff package is a *point-in-time, internally consistent* export of a
source broker's calibration state: every artifact query result (including its
frozen policy and review conclusions) and every enabled station install
snapshot, exactly as the original ``GET /artifact/<id>`` and
``GET /active/<station>`` endpoints would return them.

The calibration database (``<path>``) and the durable receipts sidecar
(``<path>.ops``) are separate SQLite files so that a maintenance write
transaction on the calibration database never blocks handoff creation: the
snapshot only reads already-committed WAL data and the confirmed package is
persisted in the receipts sidecar, which is an independent lock domain.

Both source brokers started against the same calibration path share the
sidecar, so a package confirmed by one broker is immediately readable from the
other and survives a force-kill + cold restart.  The receiving lab stores its
own archived packages in *its* broker's sidecar and imports only the source
artifacts whose frozen stage is ``released``, stamping all of them with the
receiver's single current policy generation and with no local verdicts.
"""

import json
import re
import sqlite3
import time
from contextlib import closing

from releases import REVIEWERS, Conflict

#: Identifier grammar shared by every broker endpoint.
ID_RE = re.compile(r'[A-Za-z0-9_-]{1,40}\Z')

#: Source package capacity (inclusive maxima).
MAX_ARTIFACTS_PER_PACKAGE = 2048
MAX_STATIONS_PER_PACKAGE = 128
MAX_SOURCE_PACKAGES = 8

#: Receiving lab limits.
MAX_RECEIVED_PACKAGES = 8
RECEIVE_BODY_LIMIT = 2 * 1024 * 1024  # 2 MiB
HANDOFF_BODY_LIMIT = 4096

STAGES = ('pending', 'released', 'rejected')


def valid_id(value):
    return isinstance(value, str) and ID_RE.fullmatch(value) is not None


def canonical_json(body):
    """Order-independent canonical text used for replay comparison."""
    return json.dumps(body, sort_keys=True, separators=(',', ':'),
                      ensure_ascii=False)


def check_identifier(value, what):
    if not valid_id(value):
        raise ValueError(f'invalid {what} identifier')


def check_samples(samples):
    """Same sample validation as ``Releases.admit``."""
    if not isinstance(samples, list) or not 1 <= len(samples) <= 64 or any(
            type(n) is not int or not -32768 <= n <= 32767 for n in samples):
        raise ValueError('expected 1–64 signed integer calibration points')


def stage_from_conclusions(required, reviews):
    """Mirror ``Releases.outcome`` stage derivation exactly."""
    scores = {key: bool(value) for key, value in reviews.items()}
    if not all(scores.values()):
        return 'rejected'
    if all(key in scores for key in required):
        return 'released'
    return 'pending'


def validate_package(body):
    """Validate a downloaded handoff package's shape and internal evidence.

    Returns ``(canonical_text, package, released)`` where ``released`` is a
    list of ``(artifact_id, samples)`` pairs that must be transferred into the
    receiving lab's pending inspection queue.  Every problem raises
    ``ValueError`` (mapped to HTTP 400).
    """
    if not isinstance(body, dict):
        raise ValueError('handoff package must be a JSON object')
    artifacts = body.get('artifacts')
    stations = body.get('stations')
    if not isinstance(artifacts, dict) or not isinstance(stations, dict):
        raise ValueError('package must contain "artifacts" and "stations" objects')

    checked_artifacts = {}
    for aid, view in artifacts.items():
        check_identifier(aid, 'artifact')
        if not isinstance(view, dict):
            raise ValueError(f'artifact {aid!r} result must be an object')
        samples = view.get('samples')
        generation = view.get('generation')
        required = view.get('required')
        stage = view.get('stage')
        reviews = view.get('reviews')

        check_samples(samples)
        if type(generation) is not int or generation < 0:
            raise ValueError(f'artifact {aid!r} has invalid generation')
        if (not isinstance(required, list) or not required
                or any(not isinstance(item, str) or item not in REVIEWERS
                       for item in required)
                or len(set(required)) != len(required)):
            raise ValueError(f'artifact {aid!r} has invalid frozen reviewers')
        if stage not in STAGES:
            raise ValueError(f'artifact {aid!r} has invalid stage')
        if not isinstance(reviews, dict):
            raise ValueError(f'artifact {aid!r} reviews must be an object')

        scores = {}
        for reviewer, accepted in reviews.items():
            if not isinstance(reviewer, str) or reviewer not in REVIEWERS:
                raise ValueError(f'artifact {aid!r} has invalid review reviewer')
            if type(accepted) is not bool:
                raise ValueError(f'artifact {aid!r} review verdict must be boolean')
            scores[reviewer] = accepted

        expected_stage = stage_from_conclusions(required, scores)
        if stage != expected_stage:
            raise ValueError(
                f'artifact {aid!r} stage {stage!r} contradicts its frozen '
                f'review conclusions (expected {expected_stage!r})')

        checked_artifacts[aid] = {
            'samples': samples, 'generation': generation,
            'required': list(required), 'stage': stage, 'reviews': scores}

    for sid, snap in stations.items():
        check_identifier(sid, 'station')
        if not isinstance(snap, dict):
            raise ValueError(f'station {sid!r} install result must be an object')
        aid = snap.get('artifact')
        generation = snap.get('generation')
        samples = snap.get('samples')
        check_identifier(aid, 'station artifact')
        check_samples(samples)
        if type(generation) is not int or generation < 0:
            raise ValueError(f'station {sid!r} has invalid generation')

        if aid not in checked_artifacts:
            raise ValueError(
                f'station {sid!r} references missing artifact {aid!r}')
        target = checked_artifacts[aid]
        if target['stage'] != 'released':
            raise ValueError(
                f'station {sid!r} references artifact {aid!r} which is not '
                f'released in the package')
        if target['generation'] != generation:
            raise ValueError(
                f'station {sid!r} generation {generation} does not match '
                f'artifact {aid!r} generation {target["generation"]}')
        if target['samples'] != samples:
            raise ValueError(
                f'station {sid!r} samples do not match artifact {aid!r}')

    released = [(aid, view['samples'])
                for aid, view in checked_artifacts.items()
                if view['stage'] == 'released']
    return canonical_json(body), body, released


class HandoffManager:
    """Source package creation/query and receiver archive/import operations.

    Archive tables live in the receipts sidecar next to the calibration file,
    so they are shared by every broker process opened against that path and
    survive broker restarts.
    """

    def __init__(self, calibration_path, releases=None, path_provider=None,
                 guard=None):
        self.calibration_path = str(calibration_path)
        self.ops_path = self.calibration_path + '.ops'
        self.releases = releases
        #: Returns the calibration path that currently owns the truth.  After
        #: an online relocation that is the standby file.
        self.path_provider = path_provider or (lambda: self.calibration_path)
        #: Context manager serialising reads against a relocation switch.
        self.guard = guard
        with closing(self._ops_connect()) as db:
            db.execute('PRAGMA journal_mode=WAL')
            db.executescript('''
                CREATE TABLE IF NOT EXISTS handoffs(
                    id TEXT PRIMARY KEY,
                    canon TEXT NOT NULL,
                    created_at REAL NOT NULL
                );
                CREATE TABLE IF NOT EXISTS receives(
                    id TEXT PRIMARY KEY,
                    canon TEXT NOT NULL,
                    created_at REAL NOT NULL
                );
            ''')

    def _ops_connect(self):
        db = sqlite3.connect(self.ops_path, timeout=10)
        db.execute('PRAGMA synchronous=FULL')
        db.execute('PRAGMA busy_timeout=10000')
        return db

    # -- Source side -------------------------------------------------------

    def _snapshot_package(self):
        """Build one consistent package from committed source state.

        A single connection attaches the receipts sidecar and runs one read
        transaction.  The calibration tables (artifacts + reviews) are read
        first and the station table second, so the artifact/review snapshot is
        never newer than the station snapshot: a station install read before
        a concurrent switch cannot be paired with review conclusions committed
        after that switch.  All rows of each domain share one snapshot.
        """
        db = sqlite3.connect(self.path_provider(), timeout=2,
                             isolation_level=None)
        try:
            db.execute('PRAGMA busy_timeout=2000')
            db.execute('ATTACH DATABASE ? AS ops_sidecar', (self.ops_path,))
            db.execute('BEGIN')
            try:
                art_rows = db.execute(
                    'SELECT id, data, generation, required FROM artifacts'
                ).fetchall()
                review_rows = db.execute(
                    'SELECT artifact, reviewer, accepted FROM reviews'
                ).fetchall()
                station_rows = db.execute(
                    'SELECT station, artifact, generation, samples '
                    'FROM ops_sidecar.stations'
                ).fetchall()
            finally:
                db.execute('COMMIT')
        except Exception:
            try:
                db.execute('ROLLBACK')
            except sqlite3.Error:
                pass
            raise
        finally:
            db.close()

        reviews_by_artifact = {}
        for artifact_id, reviewer, accepted in review_rows:
            reviews_by_artifact.setdefault(artifact_id, {})[reviewer] = bool(accepted)

        artifacts = {}
        for aid, data, generation, required_text in art_rows:
            target = {
                'samples': json.loads(data),
                'generation': generation,
                'required': json.loads(required_text),
            }
            scores = reviews_by_artifact.get(aid, {})
            artifacts[aid] = {
                **target,
                'stage': stage_from_conclusions(target['required'], scores),
                'reviews': scores,
            }

        stations = {}
        for sid, aid, generation, samples_text in station_rows:
            stations[sid] = {
                'artifact': aid,
                'generation': generation,
                'samples': json.loads(samples_text),
            }

        return {'artifacts': artifacts, 'stations': stations}

    def create_handoff(self, handoff_id, body):
        """Create (201) or idempotently replay (200) a source handoff."""
        check_identifier(handoff_id, 'handoff')
        if not isinstance(body, dict) or body != {}:
            raise ValueError('handoff request must be an empty JSON object')

        with closing(self._ops_connect()) as db:
            row = db.execute(
                'SELECT canon FROM handoffs WHERE id=?', (handoff_id,)).fetchone()
            if row is not None:
                return json.loads(row[0]), 200
            count = db.execute('SELECT COUNT(*) FROM handoffs').fetchone()[0]
            if count >= MAX_SOURCE_PACKAGES:
                raise Conflict(
                    f'capacity of {MAX_SOURCE_PACKAGES} handoff packages reached')

        if self.guard is not None:
            with self.guard():
                package = self._snapshot_package()
        else:
            package = self._snapshot_package()
        if (len(package['artifacts']) > MAX_ARTIFACTS_PER_PACKAGE
                or len(package['stations']) > MAX_STATIONS_PER_PACKAGE):
            raise Conflict(
                'source records exceed handoff package capacity '
                f'({MAX_ARTIFACTS_PER_PACKAGE} artifacts / '
                f'{MAX_STATIONS_PER_PACKAGE} stations)')

        canon = canonical_json(package)
        now = time.time()
        try:
            with closing(self._ops_connect()) as db:
                db.execute('BEGIN IMMEDIATE')
                row = db.execute(
                    'SELECT canon FROM handoffs WHERE id=?',
                    (handoff_id,)).fetchone()
                if row is not None:
                    db.commit()
                    return json.loads(row[0]), 200
                count = db.execute(
                    'SELECT COUNT(*) FROM handoffs').fetchone()[0]
                if count >= MAX_SOURCE_PACKAGES:
                    raise Conflict(
                        f'capacity of {MAX_SOURCE_PACKAGES} handoff '
                        f'packages reached')
                db.execute(
                    'INSERT INTO handoffs(id, canon, created_at) '
                    'VALUES (?, ?, ?)',
                    (handoff_id, canon, now))
                db.commit()
        except sqlite3.IntegrityError:
            # Concurrent first request for the same id: the winner's package
            # is the canonical answer for this id.
            return self.get_handoff(handoff_id), 200

        return package, 201

    def get_handoff(self, handoff_id):
        check_identifier(handoff_id, 'handoff')
        with closing(self._ops_connect()) as db:
            row = db.execute(
                'SELECT canon FROM handoffs WHERE id=?', (handoff_id,)).fetchone()
        if row is None:
            raise KeyError(handoff_id)
        return json.loads(row[0])

    # -- Receiving lab side ------------------------------------------------

    def receive_package(self, receive_id, body):
        check_identifier(receive_id, 'receive')
        canon, package, released = validate_package(body)

        # Claim the archive id / capacity atomically in the sidecar first.
        with closing(self._ops_connect()) as db:
            db.execute('BEGIN IMMEDIATE')
            row = db.execute(
                'SELECT canon FROM receives WHERE id=?',
                (receive_id,)).fetchone()
            if row is not None:
                if row[0] != canon:
                    raise Conflict(
                        f'receive id {receive_id!r} is already archived '
                        f'with a different package')
                db.commit()
                return json.loads(row[0]), 200
            count = db.execute('SELECT COUNT(*) FROM receives').fetchone()[0]
            if count >= MAX_RECEIVED_PACKAGES:
                raise Conflict(
                    f'receiving lab capacity of {MAX_RECEIVED_PACKAGES} '
                    f'packages reached')
            db.execute(
                'INSERT INTO receives(id, canon, created_at) '
                'VALUES (?, ?, ?)',
                (receive_id, canon, time.time()))
            db.commit()

        # Import every released artifact under the receiver's single current
        # policy generation, all in one calibration transaction.  Any occupied
        # target id (even with identical samples) is a 409 and the archive
        # claim above is rolled back by compensation so a failed receive leaves
        # neither artifacts nor an archive.
        try:
            self.releases.admit_batch_frozen(released)
        except Exception:
            with closing(self._ops_connect()) as db:
                db.execute('BEGIN IMMEDIATE')
                try:
                    db.execute('DELETE FROM receives WHERE id=?', (receive_id,))
                    db.commit()
                except Exception:
                    db.rollback()
                    raise
            raise

        return package, 201

    def get_receive(self, receive_id):
        check_identifier(receive_id, 'receive')
        with closing(self._ops_connect()) as db:
            row = db.execute(
                'SELECT canon FROM receives WHERE id=?', (receive_id,)).fetchone()
        if row is None:
            raise KeyError(receive_id)
        return json.loads(row[0])
