"""Tests for source handoff packages and receiving-lab reception."""

import http.client
import json
import tempfile
import threading
import time
import unittest
from contextlib import closing
from pathlib import Path
from urllib.error import HTTPError
from urllib.request import Request, urlopen

from demo import local
from handoff import (
    MAX_ARTIFACTS_PER_PACKAGE,
    MAX_RECEIVED_PACKAGES,
    MAX_SOURCE_PACKAGES,
    MAX_STATIONS_PER_PACKAGE,
    RECEIVE_BODY_LIMIT,
    validate_package,
)
from ops import OpsBroker
from service import Worker


def http_call(address, path, payload=None, method=None, raw=None):
    if raw is not None:
        data = raw if isinstance(raw, bytes) else raw.encode()
    elif payload is not None:
        data = json.dumps(payload).encode()
    else:
        data = None
    req = Request(f'http://{address}{path}', data=data, method=method)
    try:
        with urlopen(req, timeout=8) as response:
            return response.status, json.load(response)
    except HTTPError as error:
        with error:
            body = json.load(error)
        return error.code, body


def raw_post(address, path, raw_bytes):
    conn = http.client.HTTPConnection(address, timeout=8)
    try:
        conn.request('POST', path, body=raw_bytes,
                     headers={'Content-Type': 'application/json'})
        response = conn.getresponse()
        data = response.read()
        try:
            return response.status, json.loads(data)
        except json.JSONDecodeError:
            return response.status, {'raw': data.decode('utf-8', 'replace')}
    finally:
        conn.close()


def install_station(broker, station, artifact, generation, samples, seq=1):
    now = time.time()
    with closing(broker.store.connect()) as db:
        db.execute(
            '''INSERT INTO stations(station, artifact, generation, samples,
                                    op_seq, updated_at)
               VALUES (?, ?, ?, ?, ?, ?)
               ON CONFLICT(station) DO UPDATE SET
                   artifact=excluded.artifact, generation=excluded.generation,
                   samples=excluded.samples, op_seq=excluded.op_seq,
                   updated_at=excluded.updated_at''',
            (station, artifact, generation, json.dumps(samples), seq, now))
        db.commit()


def released_source(broker, name, samples, reviewer='range', generation=None):
    admitted = broker.admit(name, samples)
    gen = admitted['generation'] if generation is None else generation
    broker.review(name, reviewer, gen, True)
    return admitted


class PackageValidationTests(unittest.TestCase):
    def _pkg(self, **overrides):
        pkg = {
            'artifacts': {
                'a': {'samples': [1, 2, 3], 'generation': 0,
                      'required': ['range'], 'stage': 'released',
                      'reviews': {'range': True}},
            },
            'stations': {
                'bench': {'artifact': 'a', 'generation': 0,
                          'samples': [1, 2, 3]},
            },
        }
        pkg.update(overrides)
        return pkg

    def test_valid_package(self):
        canon, body, released = validate_package(self._pkg())
        self.assertEqual(released, [('a', [1, 2, 3])])
        self.assertIn('"artifacts"', canon)

    def test_key_order_independent_canon(self):
        a = self._pkg()
        b = {'stations': a['stations'], 'artifacts': a['artifacts']}
        self.assertEqual(validate_package(a)[0], validate_package(b)[0])

    def test_malformed_packages(self):
        bad_packages = [
            {},
            {'artifacts': {}},  # missing stations
            {'stations': {}},   # missing artifacts
            {'artifacts': [], 'stations': {}},
            {'artifacts': {'bad/id': self._pkg()['artifacts']['a']},
             'stations': {}},
            {'artifacts': {'a': {'samples': [], 'generation': 0,
                                 'required': ['range'], 'stage': 'pending',
                                 'reviews': {}}},
             'stations': {}},
            {'artifacts': {'a': {'samples': [True], 'generation': 0,
                                 'required': ['range'], 'stage': 'pending',
                                 'reviews': {}}},
             'stations': {}},
            {'artifacts': {'a': {'samples': [40000], 'generation': 0,
                                 'required': ['range'], 'stage': 'pending',
                                 'reviews': {}}},
             'stations': {}},
            {'artifacts': {'a': {'samples': [1], 'generation': True,
                                 'required': ['range'], 'stage': 'pending',
                                 'reviews': {}}},
             'stations': {}},
            {'artifacts': {'a': {'samples': [1], 'generation': 0,
                                 'required': ['bogus'], 'stage': 'pending',
                                 'reviews': {}}},
             'stations': {}},
            {'artifacts': {'a': {'samples': [1], 'generation': 0,
                                 'required': ['range', 'range'],
                                 'stage': 'pending', 'reviews': {}}},
             'stations': {}},
            {'artifacts': {'a': {'samples': [1], 'generation': 0,
                                 'required': ['range'], 'stage': 'weird',
                                 'reviews': {}}},
             'stations': {}},
            {'artifacts': {'a': {'samples': [1], 'generation': 0,
                                 'required': ['range'], 'stage': 'pending',
                                 'reviews': {'nope': True}}},
             'stations': {}},
            {'artifacts': {'a': {'samples': [1], 'generation': 0,
                                 'required': ['range'], 'stage': 'pending',
                                 'reviews': {'range': 'yes'}}},
             'stations': {}},
        ]
        for pkg in bad_packages:
            with self.subTest(pkg=pkg):
                with self.assertRaises(ValueError):
                    validate_package(pkg)

    def test_stage_contradictions(self):
        # all required verdicts present and true but stage says pending
        pkg = self._pkg(artifacts={'a': {
            'samples': [1], 'generation': 1,
            'required': ['range', 'sequence'], 'stage': 'pending',
            'reviews': {'range': True, 'sequence': True}}})
        with self.assertRaises(ValueError):
            validate_package(pkg)
        # a false verdict must be rejected
        pkg = self._pkg(artifacts={'a': {
            'samples': [1], 'generation': 0,
            'required': ['range'], 'stage': 'released',
            'reviews': {'range': False}}})
        with self.assertRaises(ValueError):
            validate_package(pkg)
        # declared rejected agrees with false verdict
        pkg = self._pkg(artifacts={'a': {
            'samples': [1], 'generation': 0,
            'required': ['range'], 'stage': 'rejected',
            'reviews': {'range': False}}}, stations={})
        _, _, released = validate_package(pkg)
        self.assertEqual(released, [])

    def test_station_evidence_errors(self):
        base_art = self._pkg()['artifacts']['a']
        # missing referenced artifact
        pkg = self._pkg(stations={'bench': {'artifact': 'ghost',
                                            'generation': 0, 'samples': [1, 2, 3]}})
        with self.assertRaises(ValueError):
            validate_package(pkg)
        # references unreleased artifact
        art = dict(base_art, stage='pending', reviews={})
        pkg = {'artifacts': {'a': art},
               'stations': {'bench': {'artifact': 'a', 'generation': 0,
                                      'samples': [1, 2, 3]}}}
        with self.assertRaises(ValueError):
            validate_package(pkg)
        # generation mismatch
        pkg = self._pkg(stations={'bench': {'artifact': 'a',
                                            'generation': 9, 'samples': [1, 2, 3]}})
        with self.assertRaises(ValueError):
            validate_package(pkg)
        # samples mismatch
        pkg = self._pkg(stations={'bench': {'artifact': 'a',
                                            'generation': 0, 'samples': [4, 5]}})
        with self.assertRaises(ValueError):
            validate_package(pkg)
        # bad station id
        pkg = self._pkg(stations={'bad/id': {'artifact': 'a',
                                             'generation': 0, 'samples': [1, 2, 3]}})
        with self.assertRaises(ValueError):
            validate_package(pkg)


class HandoffHttpTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.path = Path(self.temp.name) / 'source.sqlite'
        self.broker = OpsBroker(self.path)
        self.addCleanup(self.broker.close)
        self._stack = local(self.broker)
        self.address = self._stack.__enter__()
        self.addCleanup(self._stack.__exit__, None, None, None)

    def test_package_values_equal_original_queries(self):
        released_source(self.broker, 'original', [20, 15, 10, 5])
        self.broker.admit('late', [1, 2, 3])
        self.broker.admit('desc', [4, 1, 3])
        # A negative range verdict under the frozen gen-0 range-only rule
        # leaves the artifact rejected and its evidence in the package.
        self.broker.review('desc', 'range', 0, False)
        install_station(self.broker, 'bench', 'original', 0, [20, 15, 10, 5])
        install_station(self.broker, 'bench2', 'original', 0, [20, 15, 10, 5], seq=2)

        code, created = http_call(self.address, '/handoff/h-main', {})
        self.assertEqual(code, 201, created)
        code, fetched = http_call(self.address, '/handoff/h-main')
        self.assertEqual(code, 200)
        self.assertEqual(fetched, created)

        self.assertEqual(set(fetched['artifacts']),
                         {'original', 'late', 'desc'})
        self.assertEqual(set(fetched['stations']), {'bench', 'bench2'})
        for aid, view in fetched['artifacts'].items():
            self.assertEqual(view, self.broker.inspect(aid), aid)
        for sid, snap in fetched['stations'].items():
            self.assertEqual(snap, self.broker.active(sid), sid)

        # Replay with reordered/identical empty body -> 200, same package.
        code, replay = http_call(self.address, '/handoff/h-main', {})
        self.assertEqual(code, 200)
        self.assertEqual(replay, fetched)

        # Unknown and malformed ids.
        code, _ = http_call(self.address, '/handoff/missing')
        self.assertEqual(code, 404)
        code, _ = http_call(self.address, '/handoff/bad%20id', {})
        self.assertEqual(code, 400)
        code, _ = http_call(self.address, '/handoff/bad%20id')
        self.assertEqual(code, 400)

    def test_empty_object_required(self):
        code, _ = http_call(self.address, '/handoff/h', {'unexpected': 1})
        self.assertEqual(code, 400)
        code, _ = raw_post(self.address, '/handoff/h-empty', b'')
        self.assertEqual(code, 201)

    def test_eight_package_capacity(self):
        for i in range(MAX_SOURCE_PACKAGES):
            code, body = http_call(self.address, f'/handoff/p{i}', {})
            self.assertEqual(code, 201, (i, body))
        code, body = http_call(self.address, '/handoff/p-over', {})
        self.assertEqual(code, 409, body)
        # Existing id replay still succeeds and keeps its package.
        code, _ = http_call(self.address, '/handoff/p0', {})
        self.assertEqual(code, 200)
        code, _ = http_call(self.address, '/handoff/p0')
        self.assertEqual(code, 200)

    def test_record_count_capacity(self):
        # Bulk-insert 2050 artifacts in one transaction; the package cap is
        # 2048 and a new package must be refused with 409.
        with self.broker.releases.transaction(write=True) as db:
            for i in range(MAX_ARTIFACTS_PER_PACKAGE + 2):
                db.execute('INSERT INTO artifacts VALUES (?,?,?,?)',
                           (f'big-{i}', json.dumps([i % 100]), 0,
                            '["range"]'))
        code, body = http_call(self.address, '/handoff/too-many-art', {})
        self.assertEqual(code, 409, body)

    def test_station_count_capacity(self):
        # Keep artifacts small and add 129 stations directly.
        self.broker.admit('base', [1])
        with closing(self.broker.store.connect()) as db:
            db.execute('BEGIN IMMEDIATE')
            for i in range(MAX_STATIONS_PER_PACKAGE + 1):
                db.execute(
                    '''INSERT INTO stations(station, artifact, generation,
                                            samples, op_seq, updated_at)
                       VALUES (?, 'base', 0, '[1]', ?, ?)''',
                    (f'st-{i}', i, time.time()))
            db.commit()
        code, body = http_call(self.address, '/handoff/too-many-st', {})
        self.assertEqual(code, 409, body)
        # Exactly at capacity is allowed.
        with closing(self.broker.store.connect()) as db:
            db.execute('DELETE FROM stations WHERE station=?', ('st-128',))
            db.commit()
        code, body = http_call(self.address, '/handoff/at-cap', {})
        self.assertEqual(code, 201, body)

    def test_cross_broker_and_cold_restart_same_package(self):
        released_source(self.broker, 'original', [20, 15, 10, 5])
        self.broker.admit('late', [1, 2, 3])
        install_station(self.broker, 'bench', 'original', 0, [20, 15, 10, 5])
        code, pkg = http_call(self.address, '/handoff/h-cross', {})
        self.assertEqual(code, 201)

        # A second live broker on the same path sees the same package.
        peer = OpsBroker(self.path)
        self.addCleanup(peer.close)
        peer_stack = local(peer)
        peer_address = peer_stack.__enter__()
        self.addCleanup(peer_stack.__exit__, None, None, None)
        code, peer_pkg = http_call(peer_address, '/handoff/h-cross')
        self.assertEqual(code, 200)
        self.assertEqual(peer_pkg, pkg)
        code, replay = http_call(peer_address, '/handoff/h-cross', {})
        self.assertEqual(code, 200)
        self.assertEqual(replay, pkg)

        # Cold restart of the first broker process (close all in-process
        # servers/backends, reopen the path) preserves the package.
        self._stack.__exit__(None, None, None)
        self.broker.close()
        reopened = OpsBroker(self.path)
        self.addCleanup(reopened.close)
        stack = local(reopened)
        addr = stack.__enter__()
        self.addCleanup(stack.__exit__, None, None, None)
        code, restarted = http_call(addr, '/handoff/h-cross')
        self.assertEqual(code, 200)
        self.assertEqual(restarted, pkg)

    def test_concurrent_mutations_never_produce_torn_package(self):
        released_source(self.broker, 'original', [20, 15, 10, 5])
        released_source(self.broker, 'temp', [7, 7, 7])
        install_station(self.broker, 'bench', 'original', 0, [20, 15, 10, 5])
        self.broker.admit('p1', [1, 2])
        self.broker.admit('p2', [3, 4])

        errors = []
        stop = threading.Event()

        def snapshotter():
            mgr = self.broker.handoffs
            while not stop.is_set():
                try:
                    pkg = mgr._snapshot_package()
                    validate_package(pkg)
                except Exception as exc:  # pragma: no cover - failure signal
                    errors.append(exc)

        def mutator(wid):
            i = 0
            while not stop.is_set():
                try:
                    name = f'flow-{wid}-{i}'
                    self.broker.admit(name, [i % 97, (i + 1) % 97])
                    if i % 3 == 0:
                        self.broker.review('p1', 'range', 0, True)
                    if i % 3 == 1:
                        self.broker.review('p2', 'range', 0, True)
                    install_station(
                        self.broker, 'bench',
                        'temp' if i % 2 else 'original', 0,
                        [7, 7, 7] if i % 2 else [20, 15, 10, 5],
                        seq=1000 + wid * 100000 + i)
                    i += 1
                except Exception as exc:  # pragma: no cover
                    errors.append(exc)

        threads = [threading.Thread(target=snapshotter) for _ in range(3)]
        threads += [threading.Thread(target=mutator, args=(w,))
                    for w in range(2)]
        for thread in threads:
            thread.start()
        time.sleep(1.2)
        stop.set()
        for thread in threads:
            thread.join(timeout=5)
        self.assertEqual(errors, [])

    def test_race_order_switch_then_release_excludes_torn_combo(self):
        """Mirror the acceptance race: temp station online, then two releases."""
        forbidden_seen = []
        for iteration in range(12):
            temp_dir = tempfile.TemporaryDirectory()
            self.addCleanup(temp_dir.cleanup)
            path = Path(temp_dir.name) / 'race.sqlite'
            broker = OpsBroker(path)
            server_stack = local(broker)
            address = server_stack.__enter__()

            released_source(broker, 'original', [20, 15, 10, 5])
            released_source(broker, 'temp', [7, 7, 7])
            install_station(broker, 'bench', 'original', 0, [20, 15, 10, 5])
            broker.admit('p1', [1, 2])
            broker.admit('p2', [3, 4])

            result = {}

            def create():
                code, pkg = http_call(address, '/handoff/race', {})
                result['code'] = code
                result['pkg'] = pkg

            worker = threading.Thread(target=create)
            worker.start()
            # Narrative order: temporary install goes online first, and the
            # two artifacts are released one after another while it is online.
            install_station(broker, 'bench', 'temp', 0, [7, 7, 7], seq=2)
            broker.review('p1', 'range', 0, True)
            broker.review('p2', 'range', 0, True)
            worker.join(timeout=8)
            server_stack.__exit__(None, None, None)
            broker.close()

            self.assertEqual(result.get('code'), 201, result)
            pkg = result['pkg']
            validate_package(pkg)
            bench = pkg['stations'].get('bench', {})
            torn = (bench.get('artifact') == 'original'
                    and pkg['artifacts']['p1']['stage'] == 'released'
                    and pkg['artifacts']['p2']['stage'] == 'pending')
            if torn:
                forbidden_seen.append(iteration)
        self.assertEqual(forbidden_seen, [])


class ReceiveHttpTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.path = Path(self.temp.name) / 'receive.sqlite'
        self.broker = OpsBroker(self.path)
        self.addCleanup(self.broker.close)
        self._stack = local(self.broker)
        self.address = self._stack.__enter__()
        self.addCleanup(self._stack.__exit__, None, None, None)
        # Receiving lab currently requires both readers at generation 1.
        self.assertEqual(
            self.broker.change(0, ['range', 'sequence']),
            {'generation': 1, 'required': ['range', 'sequence']})

    def source_package(self, with_late=True):
        src_dir = tempfile.TemporaryDirectory()
        self.addCleanup(src_dir.cleanup)
        src = OpsBroker(Path(src_dir.name) / 'src.sqlite')
        self.addCleanup(src.close)
        released_source(src, 'original', [20, 15, 10, 5])
        if with_late:
            src.admit('late', [1, 2, 3])
        install_station(src, 'bench', 'original', 0, [20, 15, 10, 5])
        pkg, code = src.create_handoff('h-src', {})
        self.assertEqual(code, 201)
        return pkg

    def test_receive_transfers_only_released_under_receiver_rules(self):
        pkg = self.source_package()
        code, body = http_call(self.address, '/receive/R1', pkg)
        self.assertEqual(code, 201, body)

        original = self.broker.inspect('original')
        self.assertEqual(original['samples'], [20, 15, 10, 5])
        self.assertEqual(original['generation'], 1)
        self.assertEqual(original['required'], ['range', 'sequence'])
        self.assertEqual(original['stage'], 'pending')
        self.assertEqual(original['reviews'], {})
        with self.assertRaises(KeyError):
            self.broker.inspect('late')

        code, archived = http_call(self.address, '/receive/R1')
        self.assertEqual(code, 200)
        self.assertEqual(archived, pkg)

        code, _ = http_call(self.address, '/receive/unknown')
        self.assertEqual(code, 404)

    def test_replay_order_independent_and_identical(self):
        pkg = self.source_package()
        code, _ = http_call(self.address, '/receive/R1', pkg)
        self.assertEqual(code, 201)
        reordered = {'stations': pkg['stations'], 'artifacts': pkg['artifacts']}
        code, replay = http_call(self.address, '/receive/R1', reordered)
        self.assertEqual(code, 200, replay)
        self.assertEqual(self.broker.inspect('original')['generation'], 1)
        # Still exactly one archive and one transferred artifact.
        with closing(self.broker.store.connect()) as db:
            self.assertEqual(
                db.execute('SELECT COUNT(*) FROM receives').fetchone()[0], 1)
        with closing(self.broker.releases.connect()) as db:
            self.assertEqual(
                db.execute('SELECT COUNT(*) FROM artifacts').fetchone()[0], 1)

    def test_same_id_different_package_conflicts(self):
        pkg = self.source_package(with_late=False)
        code, _ = http_call(self.address, '/receive/R1', pkg)
        self.assertEqual(code, 201)
        # Build a second valid package with a different released artifact.
        other_dir = tempfile.TemporaryDirectory()
        self.addCleanup(other_dir.cleanup)
        other = OpsBroker(Path(other_dir.name) / 'src2.sqlite')
        self.addCleanup(other.close)
        released_source(other, 'other', [1, 1])
        other_pkg, _ = other.create_handoff('h2', {})
        code, body = http_call(self.address, '/receive/R1', other_pkg)
        self.assertEqual(code, 409, body)
        # Original archive and transfer untouched.
        archived = http_call(self.address, '/receive/R1')[1]
        self.assertEqual(archived, pkg)
        self.assertEqual(self.broker.inspect('original')['stage'], 'pending')
        with self.assertRaises(KeyError):
            self.broker.inspect('other')

    def test_receive_capacity_eight(self):
        for i in range(MAX_RECEIVED_PACKAGES):
            pkg = self.source_package(with_late=False)
            # Give each package a unique released artifact so transfers do not
            # collide with each other.
            pkg['artifacts'] = {
                f'art-{i}': {
                    'samples': [i + 1], 'generation': 0,
                    'required': ['range'], 'stage': 'released',
                    'reviews': {'range': True}}}
            pkg['stations'] = {}
            code, body = http_call(self.address, f'/receive/R{i}', pkg)
            self.assertEqual(code, 201, (i, body))
        pkg = self.source_package(with_late=False)
        pkg['artifacts'] = {'art-extra': {
            'samples': [9], 'generation': 0, 'required': ['range'],
            'stage': 'released', 'reviews': {'range': True}}}
        pkg['stations'] = {}
        code, body = http_call(self.address, '/receive/R-over', pkg)
        self.assertEqual(code, 409, body)
        with closing(self.broker.store.connect()) as db:
            self.assertEqual(
                db.execute('SELECT COUNT(*) FROM receives').fetchone()[0],
                MAX_RECEIVED_PACKAGES)
        with self.assertRaises(KeyError):
            self.broker.inspect('art-extra')
        # Replaying an existing archive (exact downloaded body) still returns
        # 200 at capacity.
        archived = http_call(self.address, '/receive/R0')[1]
        code, _ = http_call(self.address, '/receive/R0', archived)
        self.assertEqual(code, 200)

    def test_occupied_artifact_id_conflicts_even_same_samples_atomic(self):
        # Receiver already holds 'original' with identical samples.
        self.broker.admit('original', [20, 15, 10, 5])
        pkg = self.source_package()
        code, body = http_call(self.address, '/receive/R-busy', pkg)
        self.assertEqual(code, 409, body)
        with closing(self.broker.store.connect()) as db:
            self.assertEqual(
                db.execute('SELECT COUNT(*) FROM receives').fetchone()[0], 0)
        # The pre-existing artifact keeps its own receiver generation/rules.
        self.assertEqual(self.broker.inspect('original')['generation'], 1)
        self.assertEqual(self.broker.inspect('original')['required'],
                         ['range', 'sequence'])

    def test_invalid_packages_return_400_and_change_nothing(self):
        good = self.source_package()
        mutations = []

        def mutate(fn):
            pkg = json.loads(json.dumps(good))
            fn(pkg)
            mutations.append(pkg)

        mutate(lambda p: p.pop('stations'))
        mutate(lambda p: p['stations']['bench'].update(artifact='ghost'))
        mutate(lambda p: p['stations']['bench'].update(samples=[1, 2]))
        mutate(lambda p: p['stations']['bench'].update(generation=7))
        mutate(lambda p: p['artifacts']['original'].update(stage='pending',
                                                            reviews={}))
        mutate(lambda p: p['artifacts']['original'].update(samples=[40000]))
        mutate(lambda p: p['artifacts']['original'].update(
            required=['range', 'sequence']))
        mutate(lambda p: p['stations'].update({'bad id': p['stations']['bench']}))

        for i, pkg in enumerate(mutations):
            code, body = http_call(self.address, f'/receive/bad-{i}', pkg)
            self.assertEqual(code, 400, (i, body))
            code, _ = http_call(self.address, f'/receive/bad-{i}')
            self.assertEqual(code, 404)
        with closing(self.broker.store.connect()) as db:
            self.assertEqual(
                db.execute('SELECT COUNT(*) FROM receives').fetchone()[0], 0)
        with self.assertRaises(KeyError):
            self.broker.inspect('original')

    def test_body_over_2mib_rejected(self):
        padding = b'a' * (RECEIVE_BODY_LIMIT + 64)
        raw = (b'{"artifacts":{},"stations":{},"pad":"' + padding + b'"}')
        self.assertGreater(len(raw), RECEIVE_BODY_LIMIT)
        code, body = raw_post(self.address, '/receive/huge', raw)
        self.assertEqual(code, 400, body)
        code, _ = http_call(self.address, '/receive/huge')
        self.assertEqual(code, 404)

    def test_receiver_station_install_untouched_and_worker_rejects_descending(self):
        # Receiver's own existing station installation must survive import
        # and all subsequent reviews.
        self.broker.admit('recv-base', [1, 2, 3])
        self.broker.review('recv-base', 'range', 1, True)
        self.broker.review('recv-base', 'sequence', 1, True)
        install_station(self.broker, 'bench', 'recv-base', 1, [1, 2, 3])

        pkg = self.source_package()  # original samples [20,15,10,5] decreasing
        code, _ = http_call(self.address, '/receive/R-flow', pkg)
        self.assertEqual(code, 201)
        self.assertEqual(self.broker.active('bench')['artifact'], 'recv-base')

        # Original review workers assess the imported artifact over HTTP.
        range_server = local(Worker(self.address, 'range'))
        range_addr = range_server.__enter__()
        self.addCleanup(range_server.__exit__, None, None, None)
        seq_server = local(Worker(self.address, 'sequence'))
        seq_addr = seq_server.__enter__()
        self.addCleanup(seq_server.__exit__, None, None, None)

        code, assessed = http_call(range_addr, '/assess/original', {})
        self.assertEqual(code, 200, assessed)
        self.assertEqual(assessed['stage'], 'pending')
        self.assertEqual(assessed['reviews'], {'range': True})

        code, assessed = http_call(seq_addr, '/assess/original', {})
        self.assertEqual(code, 200, assessed)
        self.assertEqual(assessed['stage'], 'rejected')
        self.assertEqual(assessed['reviews'],
                         {'range': True, 'sequence': False})

        # The receiver station keeps its original installation throughout.
        self.assertEqual(self.broker.active('bench'),
                         {'artifact': 'recv-base', 'generation': 1,
                          'samples': [1, 2, 3]})
        # And the archived source package still records source bench=original.
        archived = http_call(self.address, '/receive/R-flow')[1]
        self.assertEqual(archived['stations']['bench']['artifact'], 'original')
        self.assertEqual(archived['artifacts']['original']['stage'], 'released')


if __name__ == '__main__':
    unittest.main()
