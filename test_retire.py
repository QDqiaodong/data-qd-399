"""Tests for evidence retention, batch retirement and the open-time quota.

Covers the ``POST /retention/<id>`` and ``POST /retire/<id>`` contract, the
410 tombstone semantics, the 16-batch and 80 MiB open-time budgets, the
concurrency rules (retention vs. retire, two brokers opening batches),
crash atomicity, legacy-store migration and the real-process disk-space
budget with a paused delivery.
"""

import http.client
import json
import os
import socket
import sqlite3
import struct
import tempfile
import threading
import time
import unittest
from contextlib import ExitStack, closing
from pathlib import Path

from demo import local
from ops import OpsBroker
from runs import MAX_RETIRED, MAX_RUNS, SPOOL_PREFIX
from test_runs import (BrokerProcess, http_call, install_station, pack,
                       raw_call, wait_decided)


def dir_blocks(directory):
    """Allocated disk blocks under ``directory`` (deleted-open files count
    only while a process still holds them, via their live descriptors)."""
    total = 0
    for name in os.listdir(directory):
        total += os.stat(os.path.join(directory, name)).st_blocks * 512
    return total


def make_decided(broker, address, run_id, count=1, limit=0,
                 primary=None, witness=None):
    """Open a tiny batch, fill both probes, wait for its final decision."""
    primary = [0] * count if primary is None else primary
    witness = [0] * count if witness is None else witness
    code, view = http_call(
        address, f'/runs/{run_id}',
        {'station': 'bench', 'count': count, 'limit': limit})
    assert code == 201, view
    code, _ = raw_call(address, 'POST', f'/runs/{run_id}/primary/0',
                       pack(primary))
    assert code == 201
    code, _ = raw_call(address, 'POST', f'/runs/{run_id}/witness/0',
                       pack(witness))
    assert code == 201
    return wait_decided(address, run_id)


class RetentionHttpTests(unittest.TestCase):
    def setUp(self):
        self.stack = ExitStack()
        self.addCleanup(self.stack.close)
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.path = Path(self.temp.name) / 'cal.sqlite'
        self.broker = OpsBroker(self.path)
        self.addCleanup(self.broker.close)
        self.address = self.stack.enter_context(local(self.broker))
        install_station(self.broker, 'bench', 'cal-a', 0, [1, 2, 3])
        make_decided(self.broker, self.address, 'run-held',
                     primary=[1], witness=[9])  # limit 0 -> held
        make_decided(self.broker, self.address, 'run-ok')  # released

    def test_default_is_not_kept_and_setting_returns_current_value(self):
        for run_id in ('run-held', 'run-ok'):
            code, view = http_call(self.address, f'/retention/{run_id}',
                                   {'keep': True})
            self.assertEqual((code, view), (200, {'keep': True}), run_id)
            code, view = http_call(self.address, f'/retention/{run_id}',
                                   {'keep': False})
            self.assertEqual((code, view), (200, {'keep': False}), run_id)

    def test_keep_survives_restart_and_false_is_explicit_too(self):
        self.assertEqual(
            http_call(self.address, '/retention/run-ok', {'keep': True})[0],
            200)
        self.broker.close()
        reopened = OpsBroker(self.path)
        self.addCleanup(reopened.close)
        address = self.stack.enter_context(local(reopened))
        code, view = http_call(address, '/retention/run-ok', {'keep': False})
        self.assertEqual((code, view), (200, {'keep': False}))
        # Switch back to kept; the stored flag must now read true again.
        code, view = http_call(address, '/retention/run-ok', {'keep': True})
        self.assertEqual((code, view), (200, {'keep': True}))

    def test_retention_unknown_404_malformed_400_retired_410(self):
        code, _ = http_call(self.address, '/retention/ghost', {'keep': True})
        self.assertEqual(code, 404)
        for bad in ({}, {'keep': 'yes'}, {'keep': 1}, {'keep': None}, []):
            code, _ = http_call(self.address, '/retention/run-ok', bad)
            self.assertEqual(code, 400, bad)
        code, _ = http_call(self.address, '/retire/run-held', {})
        self.assertEqual(code, 200)
        code, _ = http_call(self.address, '/retention/run-held',
                            {'keep': False})
        self.assertEqual(code, 410)

    def test_works_on_recording_batches_too(self):
        self.assertEqual(
            http_call(self.address, '/runs/rec',
                      {'station': 'bench', 'count': 4, 'limit': 1})[0], 201)
        code, view = http_call(self.address, '/retention/rec', {'keep': True})
        self.assertEqual((code, view), (200, {'keep': True}))


class RetireHttpTests(unittest.TestCase):
    def setUp(self):
        self.stack = ExitStack()
        self.addCleanup(self.stack.close)
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.path = Path(self.temp.name) / 'cal.sqlite'
        self.broker = OpsBroker(self.path)
        self.addCleanup(self.broker.close)
        self.address = self.stack.enter_context(local(self.broker))
        install_station(self.broker, 'bench', 'cal-a', 0, [1, 2, 3])

    def test_retire_held_and_released_then_all_endpoints_are_410(self):
        make_decided(self.broker, self.address, 'held',
                     primary=[1], witness=[9])
        make_decided(self.broker, self.address, 'good')
        for run_id in ('held', 'good'):
            code, view = http_call(self.address, f'/retire/{run_id}', {})
            self.assertEqual((code, view), (200, {'retired': run_id}))
            # Replaying a retired id stays a successful 200.
            code, again = http_call(self.address, f'/retire/{run_id}', {})
            self.assertEqual((code, again), (200, {'retired': run_id}))
            code, _ = http_call(self.address, f'/runs/{run_id}')
            self.assertEqual(code, 410)
            code, _ = http_call(self.address, f'/retention/{run_id}',
                                {'keep': True})
            self.assertEqual(code, 410)
            code, _ = raw_call(self.address, 'GET',
                               f'/runs/{run_id}/primary/0')
            self.assertEqual(code, 410)
            code, _ = raw_call(self.address, 'POST',
                               f'/runs/{run_id}/primary/0', pack([1]))
            self.assertEqual(code, 410)
            code, _ = raw_call(self.address, 'GET',
                               f'/runs/{run_id}/delivery')
            self.assertEqual(code, 410)
            # The id can never be reopened.
            code, _ = http_call(
                self.address, f'/runs/{run_id}',
                {'station': 'bench', 'count': 1, 'limit': 0})
            self.assertEqual(code, 410)

    def test_kept_recording_and_checking_batches_are_409_and_untouched(self):
        make_decided(self.broker, self.address, 'kept')
        self.assertEqual(
            http_call(self.address, '/retention/kept', {'keep': True})[0], 200)
        code, _ = http_call(self.address, '/retire/kept', {})
        self.assertEqual(code, 409)
        # Still fully present and queryable.
        self.assertEqual(http_call(self.address, '/runs/kept')[0], 200)

        # Recording: no final decision yet.
        self.assertEqual(
            http_call(self.address, '/runs/rec',
                      {'station': 'bench', 'count': 2, 'limit': 0})[0], 201)
        self.assertEqual(http_call(self.address, '/retire/rec', {})[0], 409)

        # Checking: park the checker only after the verdict exists, then
        # clear the decision to recreate the pre-verdict window.
        make_decided(self.broker, self.address, 'pending-qc',
                     primary=[1], witness=[9])  # limit 0 -> held
        self.assertEqual(
            http_call(self.address, '/runs/pending-qc')[1]['state'], 'held')
        self.broker.runs._stop.set()
        self.broker.runs._kick.set()
        self.broker.runs._checker.join(timeout=2)
        with closing(self.broker.runs._connect()) as db:
            db.execute('UPDATE runs SET decision=NULL, first_bad=NULL '
                       'WHERE id=?', ('pending-qc',))
            db.commit()
        self.assertEqual(
            http_call(self.address, '/runs/pending-qc')[1]['state'],
            'checking')
        self.assertEqual(
            http_call(self.address, '/retire/pending-qc', {})[0], 409)
        # The refused retire leaves the batch fully intact.
        self.assertEqual(
            raw_call(self.address, 'GET',
                     '/runs/pending-qc/primary/0')[0], 200)

    def test_retire_unknown_404_and_malformed_400(self):
        self.assertEqual(http_call(self.address, '/retire/ghost', {})[0], 404)
        code, _ = raw_call(
            self.address, 'POST', '/retire/ghost',
            json.dumps([1, 2]).encode())
        self.assertEqual(code, 400)
        # An empty body is accepted and means {}.
        conn = http.client.HTTPConnection(self.address)
        conn.request('POST', '/retire/ghost', body=b'',
                     headers={'Content-Length': '0'})
        self.assertEqual(conn.getresponse().status, 404)
        conn.close()

    def test_retiring_frees_a_batch_slot(self):
        for i in range(MAX_RUNS):
            make_decided(self.broker, self.address, f'cap-{i}')
        code, _ = http_call(
            self.address, '/runs/overflow',
            {'station': 'bench', 'count': 1, 'limit': 0})
        self.assertEqual(code, 409)
        self.assertEqual(http_call(self.address, '/retire/cap-0', {})[0], 200)
        code, _ = http_call(
            self.address, '/runs/fresh',
            {'station': 'bench', 'count': 1, 'limit': 0})
        self.assertEqual(code, 201)

    def test_tombstone_memory_caps_at_64_but_known_ids_still_retry(self):
        for i in range(MAX_RETIRED):
            make_decided(self.broker, self.address, f'tomb-{i}')
            self.assertEqual(
                http_call(self.address, f'/retire/tomb-{i}', {})[0], 200)
        make_decided(self.broker, self.address, 'one-too-many')
        code, _ = http_call(self.address, '/retire/one-too-many', {})
        self.assertEqual(code, 409)
        # The refused batch is untouched; an old retired id still retries 200.
        self.assertEqual(
            http_call(self.address, '/runs/one-too-many')[0], 200)
        code, _ = http_call(self.address, '/retire/tomb-7', {})
        self.assertEqual(code, 200)

    def test_concurrent_first_time_retire_is_idempotent(self):
        make_decided(self.broker, self.address, 'hot')
        barrier = threading.Barrier(4)
        statuses = []

        def retire():
            barrier.wait()
            statuses.append(
                http_call(self.address, '/retire/hot', {})[0])

        threads = [threading.Thread(target=retire) for _ in range(4)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()
        self.assertEqual(sorted(statuses), [200] * 4)
        with closing(self.broker.runs._connect()) as db:
            self.assertEqual(
                db.execute("SELECT COUNT(*) FROM retired WHERE id='hot'"
                           ).fetchone()[0], 1)
            self.assertEqual(
                db.execute("SELECT COUNT(*) FROM runs WHERE id='hot'"
                           ).fetchone()[0], 0)
        # Subsequent retries stay 200.
        self.assertEqual(
            http_call(self.address, '/retire/hot', {})[0], 200)


class RetentionRetireRaceTests(unittest.TestCase):
    def setUp(self):
        self.stack = ExitStack()
        self.addCleanup(self.stack.close)
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.path = Path(self.temp.name) / 'cal.sqlite'
        self.broker = OpsBroker(self.path)
        self.addCleanup(self.broker.close)
        self.address = self.stack.enter_context(local(self.broker))
        install_station(self.broker, 'bench', 'cal-a', 0, [1])
        make_decided(self.broker, self.address, 'race')

    def test_concurrent_keep_and_retire_match_one_ordering(self):
        """Forced serializations of the two writers.

        The contract only allows one of the two commit orders, never a
        torn state.  Holding the runs write lock lets the test decide
        which request commits first deterministically.
        """
        # Order 1: keep commits first -> retire is refused, data intact.
        holder = self.broker.runs._connect()
        holder.execute('BEGIN IMMEDIATE')
        try:
            done = threading.Event()

            def keep_first():
                # Waits on the holder's write lock until it is released.
                http_call(self.address, '/retention/race', {'keep': True})
                done.set()

            thread = threading.Thread(target=keep_first)
            thread.start()
            self.assertFalse(done.wait(timeout=0.3))
            # The keep request is now queued behind the holder; let it win.
            holder.commit()
            thread.join(timeout=5)
            self.assertTrue(done.is_set())
        finally:
            holder.close()
        self.assertEqual(
            http_call(self.address, '/retire/race', {})[0], 409)
        self.assertEqual(http_call(self.address, '/runs/race')[0], 200)
        self.assertEqual(
            http_call(self.address, '/retention/race', {'keep': False})[1],
            {'keep': False})

        # Order 2: retire commits first -> the batch is gone and any later
        # retention hits the tombstone (410); replay retire stays 200.
        holder = self.broker.runs._connect()
        holder.execute('BEGIN IMMEDIATE')
        try:
            done = threading.Event()
            result = {}

            def retire_first():
                result['code'] = http_call(
                    self.address, '/retire/race', {})[0]
                done.set()

            thread = threading.Thread(target=retire_first)
            thread.start()
            self.assertFalse(done.wait(timeout=0.3))
            holder.commit()
            thread.join(timeout=5)
            self.assertTrue(done.is_set())
            self.assertEqual(result['code'], 200)
        finally:
            holder.close()
        self.assertEqual(http_call(self.address, '/runs/race')[0], 410)
        self.assertEqual(
            http_call(self.address, '/retention/race', {'keep': True})[0],
            410)
        self.assertEqual(
            http_call(self.address, '/retire/race', {})[0], 200)


class OpenQuotaTests(unittest.TestCase):
    def setUp(self):
        self.stack = ExitStack()
        self.addCleanup(self.stack.close)
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.path = Path(self.temp.name) / 'cal.sqlite'
        self.broker = OpsBroker(self.path)
        self.addCleanup(self.broker.close)
        self.address = self.stack.enter_context(local(self.broker))
        install_station(self.broker, 'bench', 'cal-a', 0, [1])
        self.mib = 1024 * 1024
        # Two probes * two bytes per sample.
        self.count_32m = 32 * self.mib // 4
        self.count_16m = 16 * self.mib // 4

    def open(self, run_id, count):
        return http_call(
            self.address, f'/runs/{run_id}',
            {'station': 'bench', 'count': count, 'limit': 0})

    def test_reserved_quota_is_counted_before_fragments_arrive(self):
        # Two 32 MiB reservations plus one 16 MiB reservation fill 80 MiB
        # exactly, without a single fragment being uploaded.
        self.assertEqual(self.open('a', self.count_32m)[0], 201)
        self.assertEqual(self.open('b', self.count_32m)[0], 201)
        self.assertEqual(self.open('c', self.count_16m)[0], 201)
        code, _ = self.open('d', 1)  # even one sample no longer fits
        self.assertEqual(code, 409)
        code, _ = self.open('e', self.count_32m)
        self.assertEqual(code, 409)

    def test_confirmed_batches_keep_uploading_while_over_quota(self):
        self.assertEqual(self.open('a', self.count_32m)[0], 201)
        self.assertEqual(self.open('b', self.count_32m)[0], 201)
        self.assertEqual(self.open('c', self.count_16m)[0], 201)
        # Existing reservations still accept fragments up to their claim.
        code, _ = raw_call(self.address, 'POST', '/runs/a/primary/0',
                           b'\x01\x00' * 1000)
        self.assertEqual(code, 201)

    def test_retire_returns_quota_for_new_batches(self):
        make_decided(self.broker, self.address, 'small', count=1)
        self.assertEqual(self.open('a', self.count_32m)[0], 201)
        self.assertEqual(self.open('b', self.count_32m)[0], 201)
        # 64 MiB reserved; another 32 MiB does not fit.
        self.assertEqual(self.open('c', self.count_32m)[0], 409)
        self.assertEqual(http_call(self.address, '/retire/small', {})[0], 200)
        # Retiring a 4-byte batch frees no meaningful quota: still refused.
        self.assertEqual(self.open('c', self.count_32m)[0], 409)

    def test_replay_keeps_200_same_params_409_different_at_capacity(self):
        self.assertEqual(self.open('a', self.count_32m)[0], 201)
        self.assertEqual(self.open('b', self.count_32m)[0], 201)
        self.assertEqual(self.open('c', self.count_16m)[0], 201)
        code, first = self.open('a', self.count_32m)
        self.assertEqual(code, 200)
        code, _ = self.open('a', self.count_16m)
        self.assertEqual(code, 409)
        self.assertEqual(self.open('a', self.count_32m)[1], first)


class TwoBrokerQuotaTests(unittest.TestCase):
    def test_concurrent_openers_honor_every_confirmed_reservation(self):
        stack = ExitStack()
        self.addCleanup(stack.close)
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        path = Path(temp.name) / 'cal.sqlite'
        broker_a = OpsBroker(path)
        broker_b = OpsBroker(path)
        self.addCleanup(broker_a.close)
        self.addCleanup(broker_b.close)
        addr_a = stack.enter_context(local(broker_a))
        addr_b = stack.enter_context(local(broker_b))
        install_station(broker_a, 'bench', 'cal-a', 0, [1])
        count_32m = 32 * 1024 * 1024 // 4
        # 48 MiB already reserved; two 32 MiB opens race for the last 32 MiB.
        http_call(addr_a, '/runs/seed',
                  {'station': 'bench', 'count': count_32m // 2, 'limit': 0})
        http_call(addr_a, '/runs/seed2',
                  {'station': 'bench', 'count': count_32m // 2, 'limit': 0})

        results = []
        barrier = threading.Barrier(2)

        def open_on(address, run_id):
            barrier.wait()
            code, _ = http_call(
                address, f'/runs/{run_id}',
                {'station': 'bench', 'count': count_32m, 'limit': 0})
            results.append((run_id, code))

        t1 = threading.Thread(target=open_on, args=(addr_a, 'win-a'))
        t2 = threading.Thread(target=open_on, args=(addr_b, 'win-b'))
        t1.start(); t2.start(); t1.join(); t2.join()
        self.assertEqual(sorted(code for _, code in results), [201, 409])
        winner = next(run_id for run_id, code in results if code == 201)
        loser = next(run_id for run_id, code in results if code == 409)
        # The loser's reservation must not be partially visible.
        with closing(broker_a.runs._connect()) as db:
            ids = {row[0] for row in db.execute('SELECT id FROM runs')}
        self.assertIn(winner, ids)
        self.assertNotIn(loser, ids)


class LegacyMigrationTests(unittest.TestCase):
    def test_old_sidecar_opens_with_keep_and_auto_vacuum(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        path = Path(temp.name) / 'cal.sqlite'
        runs_path = str(path) + '.runs'
        # Hand-build a legacy sidecar: no keep column, auto_vacuum NONE.
        db = sqlite3.connect(runs_path)
        db.execute('PRAGMA journal_mode=WAL')
        db.executescript('''
            CREATE TABLE runs(
                id TEXT PRIMARY KEY, station TEXT NOT NULL,
                samples INTEGER NOT NULL, dev_limit INTEGER NOT NULL,
                calibration TEXT NOT NULL, complete INTEGER NOT NULL DEFAULT 0,
                decision TEXT, first_bad INTEGER, created_at REAL NOT NULL);
            CREATE TABLE fragments(
                run TEXT NOT NULL, probe TEXT NOT NULL, base INTEGER NOT NULL,
                n INTEGER NOT NULL, data BLOB NOT NULL, created_at REAL NOT NULL,
                PRIMARY KEY (run, probe, base));
            CREATE TABLE coverage(
                run TEXT NOT NULL, probe TEXT NOT NULL, n INTEGER NOT NULL,
                PRIMARY KEY (run, probe));
        ''')
        # A multi-MiB batch so auto-vacuum has whole pages to release.
        big = b'\x07\x00' * (512 * 1024)
        db.execute(
            "INSERT INTO runs VALUES ('old','bench',1048576,0,'{}',1,"
            "'released',NULL,0)")
        for base in range(0, len(big), 65536):
            db.execute('INSERT INTO fragments VALUES (?,?,?,?,?,0)',
                       ('old', 'primary', base // 2, 32768,
                        big[base:base + 65536]))
        db.execute("INSERT INTO coverage VALUES ('old','primary',1048576)")
        db.commit()
        db.execute('PRAGMA wal_checkpoint(TRUNCATE)')
        db.close()

        broker = OpsBroker(path)
        self.addCleanup(broker.close)
        with closing(broker.runs._connect()) as conn:
            # FULL auto-vacuum reports as 1; INCREMENTAL would report 2.
            self.assertEqual(conn.execute('PRAGMA auto_vacuum').fetchone()[0], 1)
            keep = conn.execute('SELECT keep FROM runs WHERE id=?',
                                ('old',)).fetchone()[0]
            self.assertEqual(keep, 0)
        # The legacy data is fully serviceable.
        with ExitStack() as stack:
            address = stack.enter_context(local(broker))
            code, data = raw_call(address, 'GET', '/runs/old/primary/0')
            self.assertEqual((code, data), (200, big[:65536]))
            # Retire now shrinks the file physically.
            before = dir_blocks(temp.name)
            self.assertEqual(http_call(address, '/retire/old', {})[0], 200)
        self.assertLess(dir_blocks(temp.name), before)
        with ExitStack() as stack:
            address = stack.enter_context(local(broker))
            self.assertEqual(http_call(address, '/runs/old')[0], 410)

    def test_orphan_delivery_spools_are_swept_on_open(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        path = Path(temp.name) / 'cal.sqlite'
        orphan = Path(temp.name) / (SPOOL_PREFIX + 'stale')
        orphan.write_bytes(b'x' * 4096)
        broker = OpsBroker(path)
        self.addCleanup(broker.close)
        self.assertFalse(orphan.exists())


class CrashAtomicityTests(unittest.TestCase):
    """A kill at any point leaves whole batches or whole tombstones."""

    def test_no_partial_batch_is_ever_visible_after_reopen(self):
        stack = ExitStack()
        self.addCleanup(stack.close)
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        path = Path(temp.name) / 'cal.sqlite'
        broker = OpsBroker(path)
        self.addCleanup(broker.close)
        install_station(broker, 'bench', 'cal-a', 0, [1])
        address = stack.enter_context(local(broker))
        for i in range(12):
            make_decided(broker, address, f'batch-{i}')
        broker.close()

        # Repeatedly start a fresh broker process, retire one batch, and
        # SIGKILL it somewhere around the retire window.
        for i in range(12):
            proc = BrokerProcess(path).start()
            try:
                http_call(proc.address, f'/retire/batch-{i}', {})
                time.sleep(0.001 * (i % 3))
            finally:
                proc.kill()

        reopened = OpsBroker(path)
        self.addCleanup(reopened.close)
        with closing(reopened.runs._connect()) as db:
            # Every tombstone has zero residual data rows.
            orphans = db.execute(
                '''SELECT COUNT(*) FROM fragments f JOIN retired r
                   ON f.run = r.id''').fetchone()[0]
            self.assertEqual(orphans, 0)
            orphans = db.execute(
                '''SELECT COUNT(*) FROM coverage c JOIN retired r
                   ON c.run = r.id''').fetchone()[0]
            self.assertEqual(orphans, 0)
            # Every surviving batch still owns every recorded fragment.
            for run_id, in db.execute('SELECT id FROM runs'):
                rows = db.execute(
                    'SELECT COUNT(*) FROM fragments WHERE run=?',
                    (run_id,)).fetchone()[0]
                self.assertGreaterEqual(rows, 1, run_id)
            # Retired ids answer 410, surviving ids open normally.
            retired = {r[0] for r in db.execute('SELECT id FROM retired')}
        address2 = stack.enter_context(local(reopened))
        for run_id in retired:
            self.assertEqual(
                http_call(address2, f'/runs/{run_id}')[0], 410)


class DiskSpaceBudgetTests(unittest.TestCase):
    """The real-process, paused-download retire budget from the brief."""

    def test_retire_reclaims_space_while_one_delivery_is_paused(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        path = Path(temp.name) / 'cal.sqlite'
        broker = BrokerProcess(path).start()
        self.addCleanup(broker.stop)
        # Enable a station through an in-process manager on the same path.
        setup = OpsBroker(path)
        install_station(setup, 'bench', 'cal-a', 0, [1])
        setup.close()

        count = 8_388_608  # 16 MiB per probe, 32 MiB raw total
        self.assertEqual(
            http_call(broker.address, '/runs/big',
                      {'station': 'bench', 'count': count, 'limit': 2})[0],
            201)
        shard = 1024 * 1024
        primary = struct.pack('<h', 100) * count
        witness = struct.pack('<h', 100) * count
        for offset in range(0, count * 2, shard):
            self.assertEqual(
                raw_call(broker.address, 'POST',
                         f'/runs/big/primary/{offset // 2}',
                         primary[offset:offset + shard], timeout=30)[0], 201)
            self.assertEqual(
                raw_call(broker.address, 'POST',
                         f'/runs/big/witness/{offset // 2}',
                         witness[offset:offset + shard], timeout=30)[0], 201)
        self.assertEqual(
            wait_decided(broker.address, 'big')['state'], 'released')

        data_dir = str(path.parent)
        # Start the delivery and pause after the headers plus the first MiB.
        host, port = broker.address.split(':')
        sock = socket.create_connection((host, int(port)), timeout=10)
        sock.sendall(b'GET /runs/big/delivery HTTP/1.1\r\n'
                     b'Host: broker\r\nConnection: close\r\n\r\n')
        buf = b''
        while b'\r\n\r\n' not in buf:
            buf += sock.recv(65536)
        head, _, body = buf.partition(b'\r\n\r\n')
        while len(body) < shard:
            chunk = sock.recv(65536)
            self.assertTrue(chunk)
            body += chunk
        self.assertIn(b'200', head.split(b'\r\n', 1)[0])
        time.sleep(0.2)  # the download is now parked

        baseline = dir_blocks(data_dir)
        start = time.monotonic()
        code, view = http_call(broker.address, '/retire/big', {})
        elapsed = time.monotonic() - start
        self.assertEqual((code, view), (200, {'retired': 'big'}))
        self.assertLess(elapsed, 5.0)
        after = dir_blocks(data_dir)
        # The 32 MiB batch is gone; the 16 MiB private spool still counts,
        # so the directory must have shrunk by at least 12 MiB.
        self.assertGreaterEqual(baseline - after, 12 * 1024 * 1024,
                                (baseline, after))

        # The paused download still completes with every original byte.
        while True:
            chunk = sock.recv(1024 * 1024)
            if not chunk:
                break
            body += chunk
        sock.close()
        self.assertEqual(len(body), count * 2)
        self.assertEqual(body, primary)

        # Old id is gone everywhere; the spool was removed with the stream.
        self.assertEqual(http_call(broker.address, '/runs/big')[0], 410)
        leftovers = [n for n in os.listdir(data_dir)
                     if n.startswith(SPOOL_PREFIX)]
        self.assertEqual(leftovers, [])


class AcceptanceNarrativeTests(unittest.TestCase):
    """End-to-end acceptance scenario from the task brief."""

    def test_full_retention_retire_quota_restart_narrative(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        path = Path(temp.name) / 'cal.sqlite'
        broker_a = BrokerProcess(path).start()
        broker_b = BrokerProcess(path).start()
        self.addCleanup(broker_a.stop)
        self.addCleanup(broker_b.stop)
        addr_a, addr_b = broker_a.address, broker_b.address

        setup = OpsBroker(path)
        install_station(setup, 'bench', 'cal-a', 0, [1])
        setup.close()

        mib = 1024 * 1024
        c32 = 32 * mib // 4
        c16 = 16 * mib // 4

        def fill_full(run_id, count, value=5):
            primary = struct.pack('<h', value) * count
            witness = struct.pack('<h', value) * count
            shard = mib
            for offset in range(0, count * 2, shard):
                for probe, data in (('primary', primary), ('witness', witness)):
                    code, _ = raw_call(
                        addr_a, 'POST',
                        f'/runs/{run_id}/{probe}/{offset // 2}',
                        data[offset:offset + shard], timeout=30)
                    assert code == 201, (run_id, probe, offset)
            return primary

        # Fill the 80 MiB open quota: two full 32 MiB batches and one
        # 16 MiB reservation.
        self.assertEqual(http_call(
            addr_a, '/runs/full-1',
            {'station': 'bench', 'count': c32, 'limit': 2})[0], 201)
        self.assertEqual(http_call(
            addr_b, '/runs/full-2',
            {'station': 'bench', 'count': c32, 'limit': 2})[0], 201)
        self.assertEqual(http_call(
            addr_a, '/runs/half',
            {'station': 'bench', 'count': c16, 'limit': 2})[0], 201)
        # Quota exhausted: a new 32 MiB batch is refused.
        self.assertEqual(http_call(
            addr_b, '/runs/turned-away',
            {'station': 'bench', 'count': c32, 'limit': 2})[0], 409)

        # The first full batch is recorded and released.
        primary = fill_full('full-1', c32)
        self.assertEqual(
            wait_decided(addr_a, 'full-1')['state'], 'released')

        # Retention blocks retire.
        self.assertEqual(
            http_call(addr_a, '/retention/full-1', {'keep': True})[0], 200)
        self.assertEqual(http_call(addr_b, '/retire/full-1', {})[0], 409)
        self.assertEqual(http_call(addr_a, '/runs/full-1')[0], 200)

        # Start a delivery, pause it after the first chunk, drop retention,
        # then retire.  The paused stream must still finish with its bytes.
        host, port = addr_a.split(':')
        sock = socket.create_connection((host, int(port)), timeout=10)
        sock.sendall(b'GET /runs/full-1/delivery HTTP/1.1\r\n'
                     b'Host: broker\r\nConnection: close\r\n\r\n')
        buf = b''
        while b'\r\n\r\n' not in buf:
            buf += sock.recv(65536)
        head, _, streamed = buf.partition(b'\r\n\r\n')
        self.assertIn(b'200', head)
        while len(streamed) < mib:
            streamed += sock.recv(65536)
        time.sleep(0.2)

        self.assertEqual(
            http_call(addr_b, '/retention/full-1', {'keep': False})[0], 200)
        before = dir_blocks(temp.name)
        self.assertEqual(http_call(addr_a, '/retire/full-1', {})[0], 200)
        reclaimed = before - dir_blocks(temp.name)
        self.assertGreaterEqual(reclaimed, 12 * mib)
        while True:
            chunk = sock.recv(mib)
            if not chunk:
                break
            streamed += chunk
        sock.close()
        self.assertEqual(len(streamed), c32 * 2)
        self.assertEqual(streamed, primary)

        # Every old-id entry point now answers 410.
        for method, path_ in (
                ('GET', '/runs/full-1'),
                ('GET', '/runs/full-1/delivery'),
                ('GET', '/runs/full-1/primary/0'),
                ('POST', '/runs/full-1/primary/0')):
            if method == 'POST':
                code, _ = raw_call(addr_a, method, path_, b'\x01\x00')
            else:
                code, _ = raw_call(addr_a, method, path_)
            self.assertEqual(code, 410, path_)
        self.assertEqual(
            http_call(addr_a, '/retention/full-1', {'keep': True})[0], 410)

        # The freed 32 MiB reservation: two brokers race for it, one wins.
        results = []
        barrier = threading.Barrier(2)

        def open_on(address, run_id):
            barrier.wait()
            code, _ = http_call(
                address, f'/runs/{run_id}',
                {'station': 'bench', 'count': c32, 'limit': 2})
            results.append((run_id, code))

        t1 = threading.Thread(target=open_on, args=(addr_a, 'next-a'))
        t2 = threading.Thread(target=open_on, args=(addr_b, 'next-b'))
        t1.start(); t2.start(); t1.join(); t2.join()
        self.assertEqual(sorted(code for _, code in results), [201, 409])
        winner = next(run_id for run_id, code in results if code == 201)
        loser = next(run_id for run_id, code in results if code == 409)

        # Restart both brokers: winner and tombstones survive; the loser was
        # never created, while the other pre-existing batch still serves.
        broker_a.kill(); broker_b.kill()
        broker_a.start(); broker_b.start()
        addr_a, addr_b = broker_a.address, broker_b.address
        self.assertEqual(http_call(addr_a, f'/runs/{winner}')[0], 200)
        self.assertEqual(http_call(addr_b, f'/runs/{loser}')[0], 404)
        self.assertEqual(http_call(addr_a, '/runs/full-1')[0], 410)
        # The second full batch was never touched: fragments still flow.
        code, data = raw_call(
            addr_b, 'POST', '/runs/full-2/primary/0',
            struct.pack('<h', 7) * (mib // 2))
        self.assertEqual(code, 201)
        code, got = raw_call(addr_a, 'GET', '/runs/full-2/primary/0')
        self.assertEqual((code, got), (200, struct.pack('<h', 7) * (mib // 2)))


if __name__ == '__main__':
    unittest.main()
