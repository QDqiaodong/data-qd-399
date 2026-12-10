"""Tests for durable operation receipts and station install snapshots."""

import json
import tempfile
import time
import unittest
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from pathlib import Path
from urllib.error import HTTPError
from urllib.request import Request, urlopen

from demo import local
from ops import OpsBroker, OpsStore, canonical_json, validate_instruction


def http_call(address, path, payload=None, method=None):
    data = json.dumps(payload).encode() if payload is not None else None
    req = Request(f'http://{address}{path}', data=data, method=method)
    try:
        with urlopen(req, timeout=5) as response:
            return response.status, json.load(response)
    except HTTPError as error:
        with error:
            return error.code, json.load(error)


def wait_done(address, op_id, timeout=10):
    deadline = time.monotonic() + timeout
    view = None
    while time.monotonic() < deadline:
        code, view = http_call(address, f'/ops/{op_id}')
        if code == 200 and view.get('state') == 'done':
            return view
        time.sleep(0.02)
    raise AssertionError(f'operation {op_id} did not finish: {view}')


class ValidationTests(unittest.TestCase):
    def test_key_order_is_canonical(self):
        a = {'kind': 'policy', 'generation': 0, 'required': ['range']}
        b = {'required': ['range'], 'generation': 0, 'kind': 'policy'}
        self.assertEqual(canonical_json(a), canonical_json(b))
        canon, kind = validate_instruction(b)
        self.assertEqual(kind, 'policy')
        self.assertEqual(canon, canonical_json(a))

    def test_malformed_instructions(self):
        bad = [
            {},
            {'kind': 'nope'},
            {'kind': 'policy', 'generation': True, 'required': ['range']},
            {'kind': 'policy', 'generation': 0, 'required': []},
            {'kind': 'policy', 'generation': 0, 'required': ['bogus']},
            {'kind': 'policy', 'generation': 0, 'required': ['range', 'range']},
            {'kind': 'admit', 'artifact': 'bad/id', 'samples': [1]},
            {'kind': 'admit', 'artifact': 'a', 'samples': []},
            {'kind': 'admit', 'artifact': 'a', 'samples': [True]},
            {'kind': 'admit', 'artifact': 'a', 'samples': [40000]},
            {'kind': 'review', 'artifact': 'a', 'reviewer': 'range',
             'generation': '1', 'accepted': True},
            {'kind': 'review', 'artifact': 'a', 'reviewer': 'range',
             'generation': 1, 'accepted': 'yes'},
            {'kind': 'activate', 'station': 'bench', 'artifact': 'a',
             'expected': 1},
            {'kind': 'activate', 'station': 'bad station', 'artifact': 'a',
             'expected': None},
            {'kind': 'activate', 'station': 'bench', 'artifact': 'a'},
        ]
        for body in bad:
            with self.subTest(body=body):
                with self.assertRaises(ValueError):
                    validate_instruction(body)

    def test_valid_activate_null_expected(self):
        canon, kind = validate_instruction(
            {'kind': 'activate', 'station': 'bench', 'artifact': 'base',
             'expected': None})
        self.assertEqual(kind, 'activate')
        self.assertIn('"expected":null', canon)


class ClaimConcurrencyTests(unittest.TestCase):
    def test_claim_never_returns_a_finished_or_double_claimed_head(self):
        import os
        import threading

        with tempfile.TemporaryDirectory() as temp:
            store = OpsStore(Path(temp) / 'claim.sqlite')
            total = 120
            for i in range(total):
                store.submit(f'c-{i:04d}', f'canon-{i}', 'policy', f'canon-{i}')

            seen = {}
            duplicates = []
            lock = threading.Lock()
            stop = False
            real_pid = os.getpid()

            def worker(wid):
                nonlocal stop
                while not stop:
                    op = store.claim_head(f'claim-inst-{wid}', real_pid)
                    if op is None:
                        time.sleep(0.001)
                        continue
                    with lock:
                        if op['id'] in seen:
                            duplicates.append((op['id'], seen[op['id']], wid))
                        seen[op['id']] = wid
                    store.complete(op['id'], 200, {'ok': True})

            threads = [threading.Thread(target=worker, args=(w,), daemon=True)
                       for w in range(8)]
            for thread in threads:
                thread.start()
            deadline = time.monotonic() + 20
            while time.monotonic() < deadline and len(seen) < total:
                time.sleep(0.02)
            stop = True
            for thread in threads:
                thread.join(timeout=2)
            self.assertEqual(len(seen), total)
            self.assertEqual(duplicates, [])
            # Every receipt is exactly terminal once.
            with closing(store.connect()) as db:
                states = dict(db.execute('SELECT id, state FROM ops').fetchall())
            self.assertEqual(set(states.values()), {'done'})


class OpsHttpTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.path = Path(self.temp.name) / 'cal.sqlite'
        self.broker = OpsBroker(self.path)
        self.addCleanup(self.broker.close)
        self._stack = local(self.broker)
        self.address = self._stack.__enter__()
        self.addCleanup(self._stack.__exit__, None, None, None)

    def test_unknown_receipt_404_and_bad_id_400(self):
        code, body = http_call(self.address, '/ops/missing')
        self.assertEqual(code, 404)
        code, _ = http_call(self.address, '/ops/not%20valid')
        self.assertEqual(code, 400)
        with self.assertRaises(ValueError):
            self.broker.get_op('bad/id')

    def test_idempotent_replay_conflict_and_malformed_preserve_state(self):
        body = {'kind': 'policy', 'generation': 0,
                'required': ['range', 'sequence']}
        code, first = http_call(self.address, '/ops/p1', body)
        self.assertEqual(code, 202)
        self.assertEqual(first['state'], 'pending')

        # reordered keys -> same receipt, still 202
        reordered = {'required': ['range', 'sequence'], 'generation': 0,
                     'kind': 'policy'}
        code, replay = http_call(self.address, '/ops/p1', reordered)
        self.assertEqual(code, 202)
        self.assertEqual(replay['state'], 'pending')

        done = wait_done(self.address, 'p1')
        self.assertEqual(done['status'], 200)
        self.assertEqual(done['result'],
                         {'generation': 1, 'required': ['range', 'sequence']})

        # replay after completion still 202 and keeps the original receipt
        code, _ = http_call(self.address, '/ops/p1', body)
        self.assertEqual(code, 202)
        self.assertEqual(http_call(self.address, '/ops/p1')[1], done)

        # different content -> 409, original state untouched
        code, conflict = http_call(
            self.address, '/ops/p1',
            {'kind': 'policy', 'generation': 1, 'required': ['range']})
        self.assertEqual(code, 409)
        self.assertIn('error', conflict)
        self.assertEqual(http_call(self.address, '/ops/p1')[1], done)

        # malformed body against existing id -> 400, state preserved
        code, _ = http_call(self.address, '/ops/p1', {'kind': 'nope'})
        self.assertEqual(code, 400)
        self.assertEqual(http_call(self.address, '/ops/p1')[1], done)

    def test_policy_stale_generation_is_terminal_409(self):
        http_call(self.address, '/ops/policy-ok',
                  {'kind': 'policy', 'generation': 0, 'required': ['range']})
        wait_done(self.address, 'policy-ok')
        http_call(self.address, '/ops/policy-stale',
                  {'kind': 'policy', 'generation': 0, 'required': ['range', 'sequence']})
        view = wait_done(self.address, 'policy-stale')
        self.assertEqual(view['status'], 409)
        self.assertIn('stale', view['result']['error'])

    def test_admit_review_and_activate_lifecycle(self):
        # admit base under generation 0 (default policy requires range)
        code, _ = http_call(self.address, '/ops/admit-base',
                            {'kind': 'admit', 'artifact': 'base',
                             'samples': [1, 2, 3]})
        self.assertEqual(code, 202)
        admitted = wait_done(self.address, 'admit-base')
        self.assertEqual(admitted['status'], 200)
        self.assertEqual(admitted['result']['generation'], 0)
        self.assertEqual(admitted['result']['required'], ['range'])

        # range verdict releases the gen-0 artifact
        http_call(self.address, '/ops/review-base-range',
                  {'kind': 'review', 'artifact': 'base', 'reviewer': 'range',
                   'generation': 0, 'accepted': True})
        reviewed = wait_done(self.address, 'review-base-range')
        self.assertEqual(reviewed['status'], 200)
        self.assertEqual(reviewed['result']['stage'], 'released')

        # activate bench with expected null
        http_call(self.address, '/ops/act-base',
                  {'kind': 'activate', 'station': 'bench', 'artifact': 'base',
                   'expected': None})
        activated = wait_done(self.address, 'act-base')
        self.assertEqual(activated['status'], 200)
        self.assertEqual(activated['result'],
                         {'artifact': 'base', 'generation': 0, 'samples': [1, 2, 3]})

        code, active = http_call(self.address, '/active/bench')
        self.assertEqual(code, 200)
        self.assertEqual(active, activated['result'])

        # unknown station
        code, _ = http_call(self.address, '/active/nope')
        self.assertEqual(code, 404)

        # activate missing artifact -> terminal 404
        http_call(self.address, '/ops/act-missing',
                  {'kind': 'activate', 'station': 'bench2', 'artifact': 'ghost',
                   'expected': None})
        missing = wait_done(self.address, 'act-missing')
        self.assertEqual(missing['status'], 404)

        # activate unreleased candidate -> terminal 409, station unchanged
        http_call(self.address, '/ops/admit-cand',
                  {'kind': 'admit', 'artifact': 'cand', 'samples': [4, 1, 3]})
        wait_done(self.address, 'admit-cand')
        http_call(self.address, '/ops/act-cand',
                  {'kind': 'activate', 'station': 'bench', 'artifact': 'cand',
                   'expected': 'base'})
        blocked = wait_done(self.address, 'act-cand')
        self.assertEqual(blocked['status'], 409)
        self.assertEqual(http_call(self.address, '/active/bench')[1]['artifact'], 'base')

        # wrong expected -> 409 even for a released candidate
        http_call(self.address, '/ops/review-cand-range',
                  {'kind': 'review', 'artifact': 'cand', 'reviewer': 'range',
                   'generation': 0, 'accepted': True})
        wait_done(self.address, 'review-cand-range')
        # cand is gen-0 range-only and now released
        http_call(self.address, '/ops/act-cand-wrong-expected',
                  {'kind': 'activate', 'station': 'bench', 'artifact': 'cand',
                   'expected': 'other'})
        wrong = wait_done(self.address, 'act-cand-wrong-expected')
        self.assertEqual(wrong['status'], 409)
        self.assertEqual(http_call(self.address, '/active/bench')[1]['artifact'], 'base')

        # correct CAS with equal generation succeeds and swaps the snapshot
        http_call(self.address, '/ops/act-cand-ok',
                  {'kind': 'activate', 'station': 'bench', 'artifact': 'cand',
                   'expected': 'base'})
        ok = wait_done(self.address, 'act-cand-ok')
        self.assertEqual(ok['status'], 200)
        self.assertEqual(ok['result']['artifact'], 'cand')
        self.assertEqual(http_call(self.address, '/active/bench')[1], ok['result'])

    def test_released_artifact_serves_multiple_stations(self):
        http_call(self.address, '/ops/admit-shared',
                  {'kind': 'admit', 'artifact': 'shared', 'samples': [7, 8]})
        wait_done(self.address, 'admit-shared')
        http_call(self.address, '/ops/review-shared',
                  {'kind': 'review', 'artifact': 'shared', 'reviewer': 'range',
                   'generation': 0, 'accepted': True})
        wait_done(self.address, 'review-shared')
        for station in ('bench-a', 'bench-b', 'bench-c'):
            oid = 'act-' + station
            http_call(self.address, f'/ops/{oid}',
                      {'kind': 'activate', 'station': station, 'artifact': 'shared',
                       'expected': None})
            view = wait_done(self.address, oid)
            self.assertEqual(view['status'], 200)
            code, snap = http_call(self.address, f'/active/{station}')
            self.assertEqual(code, 200)
            self.assertEqual(snap['artifact'], 'shared')

    def test_concurrent_same_expected_one_winner(self):
        # two released gen-0 artifacts
        for name, samples in (('one', [1, 2]), ('two', [3, 4])):
            http_call(self.address, f'/ops/admit-{name}',
                      {'kind': 'admit', 'artifact': name, 'samples': samples})
            wait_done(self.address, f'admit-{name}')
            http_call(self.address, f'/ops/rev-{name}',
                      {'kind': 'review', 'artifact': name, 'reviewer': 'range',
                       'generation': 0, 'accepted': True})
            wait_done(self.address, f'rev-{name}')
        # install base0 first as the common expected current artifact
        http_call(self.address, '/ops/admit-base0',
                  {'kind': 'admit', 'artifact': 'base0', 'samples': [0]})
        wait_done(self.address, 'admit-base0')
        http_call(self.address, '/ops/rev-base0',
                  {'kind': 'review', 'artifact': 'base0', 'reviewer': 'range',
                   'generation': 0, 'accepted': True})
        wait_done(self.address, 'rev-base0')
        http_call(self.address, '/ops/act-base0',
                  {'kind': 'activate', 'station': 'race', 'artifact': 'base0',
                   'expected': None})
        wait_done(self.address, 'act-base0')

        bodies = [
            ('race-one', {'kind': 'activate', 'station': 'race', 'artifact': 'one',
                          'expected': 'base0'}),
            ('race-two', {'kind': 'activate', 'station': 'race', 'artifact': 'two',
                          'expected': 'base0'}),
        ]
        with ThreadPoolExecutor(max_workers=2) as pool:
            results = list(pool.map(
                lambda item: http_call(self.address, '/ops/' + item[0], item[1]),
                bodies))
        self.assertTrue(all(code == 202 for code, _ in results))
        views = [wait_done(self.address, oid) for oid, _ in bodies]
        statuses = sorted(v['status'] for v in views)
        self.assertEqual(statuses, [200, 409])
        current = http_call(self.address, '/active/race')[1]['artifact']
        winners = {v['result']['artifact'] for v in views if v['status'] == 200}
        self.assertEqual(winners, {current})

    def test_capacity_64_ops_8_stations(self):
        for i in range(64):
            code, _ = http_call(
                self.address, f'/ops/cap-{i:03d}',
                {'kind': 'policy', 'generation': i, 'required': ['range']})
            # Each policy op carries the expected current generation, so strict
            # seq ordering lets the chain advance generation 0 -> 64.
            self.assertEqual(code, 202, i)
        for i in range(64):
            view = wait_done(self.address, f'cap-{i:03d}')
            self.assertEqual(view['status'], 200, view)
            self.assertEqual(view['result']['generation'], i + 1)

        # Fixture artifact is frozen at the current policy generation (64).
        fixture = self.broker.admit('capbase', [1])
        self.assertEqual(fixture['generation'], 64)
        self.broker.review('capbase', 'range', fixture['generation'], True)
        for s in range(8):
            oid = f'cap-station-{s}'
            http_call(self.address, '/ops/' + oid,
                      {'kind': 'activate', 'station': f'station-{s}',
                       'artifact': 'capbase', 'expected': None})
            view = wait_done(self.address, oid)
            self.assertEqual(view['status'], 200)
            code, snap = http_call(self.address, f'/active/station-{s}')
            self.assertEqual(code, 200)
            self.assertEqual(snap['artifact'], 'capbase')
            self.assertEqual(snap['generation'], 64)

    def test_policy_crash_window_reconciles_original_success(self):
        # Stop this broker's dispatcher so the crafted 'running' row is not
        # claimed concurrently; we drive _handle directly.
        broker = self.broker
        broker._stop.set()
        broker._kick.set()
        broker._dispatcher.join(timeout=2)

        # The policy effect already committed on the calibration DB (gen 0->1)
        # but the receipt had not yet been marked done when the process died.
        self.assertEqual(
            broker.releases.change(0, ['range', 'sequence']),
            {'generation': 1, 'required': ['range', 'sequence']})
        body = {'kind': 'policy', 'generation': 0,
                'required': ['range', 'sequence']}
        canon = canonical_json(body)
        now = time.time()
        with closing(broker.store.connect()) as db:
            db.execute(
                '''INSERT INTO ops(id, seq, canon, kind, payload, state, owner,
                                   owner_pid, lease_until, heartbeat, attempts,
                                   created_at, updated_at)
                   VALUES ('crash-policy', 1, ?, 'policy', ?, 'running',
                           'dead-instance', 1, ?, ?, 1, ?, ?)''',
                (canon, canon, now - 30, now - 30, now, now))
            db.commit()

        broker._handle({'id': 'crash-policy', 'seq': 1,
                        'kind': 'policy', 'payload': canon})
        view = broker.get_op('crash-policy')
        # The original success receipt is reconstructed, not a stale-409.
        self.assertEqual(view, {
            'state': 'done', 'status': 200,
            'result': {'generation': 1, 'required': ['range', 'sequence']}})

    def test_reopen_preserves_receipts_and_stations(self):
        http_call(self.address, '/ops/reopen-admit',
                  {'kind': 'admit', 'artifact': 'keep', 'samples': [9, 9]})
        wait_done(self.address, 'reopen-admit')
        http_call(self.address, '/ops/reopen-review',
                  {'kind': 'review', 'artifact': 'keep', 'reviewer': 'range',
                   'generation': 0, 'accepted': True})
        wait_done(self.address, 'reopen-review')
        http_call(self.address, '/ops/reopen-act',
                  {'kind': 'activate', 'station': 'keep-station', 'artifact': 'keep',
                   'expected': None})
        done = wait_done(self.address, 'reopen-act')
        self.assertEqual(done['status'], 200)

        self.broker.close()
        self._stack.__exit__(None, None, None)

        reopened = OpsBroker(self.path)
        self.addCleanup(reopened.close)
        # Direct store reads prove durability independent of the old process.
        view = reopened.get_op('reopen-act')
        self.assertEqual(view, done)
        self.assertEqual(reopened.active('keep-station'), done['result'])
        self.assertEqual(reopened.inspect('keep')['stage'], 'released')


if __name__ == '__main__':
    unittest.main()
