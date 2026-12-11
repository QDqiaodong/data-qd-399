"""Tests for online relocation of the calibration library to a standby volume."""

import json
import os
import signal
import socket
import sqlite3
import subprocess
import sys
import tempfile
import time
import unittest
from contextlib import closing
from pathlib import Path
from urllib.error import HTTPError
from urllib.request import Request, urlopen

from demo import local
from ops import OpsBroker
from relocate import Relocator


def http_call(address, path, payload=None, method=None, timeout=5):
    data = json.dumps(payload).encode() if payload is not None else None
    req = Request(f'http://{address}{path}', data=data, method=method)
    try:
        with urlopen(req, timeout=timeout) as response:
            return response.status, json.load(response)
    except HTTPError as error:
        with error:
            return error.code, json.load(error)


def wait_state(address, reloc_id, state, timeout=10):
    deadline = time.monotonic() + timeout
    last = None
    while time.monotonic() < deadline:
        code, view = http_call(address, f'/relocate/{reloc_id}')
        last = (code, view)
        if code == 200 and view.get('state') == state:
            return view
        time.sleep(0.01)
    raise AssertionError(f'relocation {reloc_id} never reached {state}: {last}')


def wait_op(address, op_id, timeout=10):
    deadline = time.monotonic() + timeout
    view = None
    while time.monotonic() < deadline:
        code, view = http_call(address, f'/ops/{op_id}')
        if code == 200 and view.get('state') == 'done':
            return view
        time.sleep(0.01)
    raise AssertionError(f'operation {op_id} did not finish: {view}')


def sqlite_rows(path, sql):
    with closing(sqlite3.connect(path)) as db:
        return db.execute(sql).fetchall()


def remove_old_library(path):
    for suffix in ('', '-wal', '-shm', '-journal'):
        try:
            os.unlink(str(path) + suffix)
        except FileNotFoundError:
            pass


class Stack:
    """Two brokers sharing the original path and a standby path."""

    def __init__(self, temp, standby=True):
        self.temp = Path(temp)
        self.old = self.temp / 'cal.sqlite'
        self.standby = self.temp / 'standby' / 'new.sqlite'
        if standby:
            self.standby.parent.mkdir()
        self.a = OpsBroker(self.old, self.standby if standby else None)
        self.b = OpsBroker(self.old, self.standby if standby else None)
        self._a = local(self.a)
        self._b = local(self.b)
        self.addr_a = self._a.__enter__()
        self.addr_b = self._b.__enter__()

    def close(self):
        for stack in (self._a, self._b):
            try:
                stack.__exit__(None, None, None)
            except Exception:
                pass
        self.a.close()
        self.b.close()


class RelocationApiTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)

    def test_unknown_malformed_and_unsupported(self):
        stack = Stack(self.temp.name, standby=False)
        self.addCleanup(stack.close)
        # No relocation exists: unknown valid id -> 404.
        self.assertEqual(http_call(stack.addr_a, '/relocate/ghost')[0], 404)
        # No standby configured: a valid prepare cannot start -> 409.
        self.assertEqual(http_call(stack.addr_a, '/relocate/r1', {})[0], 409)
        # Malformed identifiers and bodies.
        self.assertEqual(
            http_call(stack.addr_a, '/relocate/bad%20id', {})[0], 400)
        self.assertEqual(http_call(stack.addr_a, '/relocate/x')[0], 404)
        self.assertEqual(
            http_call(stack.addr_b, '/relocate/r1/commit', {})[0], 404)

    def test_prepare_commit_contract_and_retries(self):
        stack = Stack(self.temp.name)
        self.addCleanup(stack.close)
        # Malformed body is rejected before anything is persisted.
        self.assertEqual(
            http_call(stack.addr_a, '/relocate/r1', {'unexpected': 1})[0], 400)
        self.assertEqual(http_call(stack.addr_a, '/relocate/r1')[0], 404)

        code, _ = http_call(stack.addr_a, '/relocate/r1', {})
        self.assertEqual(code, 202)
        # Same-id prepare retry is a 202 at every stage.
        code, _ = http_call(stack.addr_b, '/relocate/r1', {})
        self.assertEqual(code, 202)
        # A different id cannot start a second relocation.
        self.assertEqual(http_call(stack.addr_b, '/relocate/r2', {})[0], 409)

        view = wait_state(stack.addr_b, 'r1', 'ready')
        self.assertEqual(view, {'state': 'ready'})
        # The standby is a complete, independently openable library.
        rows = sqlite_rows(stack.standby, 'SELECT generation, required FROM rules')
        self.assertEqual(rows, [(0, '["range"]')])
        self.assertEqual(
            sqlite_rows(stack.standby, 'SELECT COUNT(*) FROM artifacts')[0][0], 0)

        # Same-id commit retries stay 202 even while the switch is running
        # and after it finished.
        self.assertEqual(http_call(stack.addr_a, '/relocate/r1/commit', {})[0], 202)
        self.assertEqual(http_call(stack.addr_b, '/relocate/r1/commit', {})[0], 202)
        wait_state(stack.addr_a, 'r1', 'done')
        self.assertEqual(http_call(stack.addr_b, '/relocate/r1/commit', {})[0], 202)
        self.assertEqual(http_call(stack.addr_a, '/relocate/r1')[1],
                         {'state': 'done'})
        # Committing an unknown id is a 404, preparing another id a 409.
        self.assertEqual(
            http_call(stack.addr_a, '/relocate/other/commit', {})[0], 404)
        self.assertEqual(http_call(stack.addr_a, '/relocate/other', {})[0], 409)

    def test_commit_while_preparing_is_409(self):
        # Point the standby at a directory that does not exist so the copy
        # cannot finish; the record stays 'preparing'.
        temp = Path(self.temp.name)
        old = temp / 'cal.sqlite'
        broker = OpsBroker(old, temp / 'missing' / 'new.sqlite')
        self.addCleanup(broker.close)
        stack = local(broker)
        address = stack.__enter__()
        self.addCleanup(stack.__exit__, None, None, None)
        code, _ = http_call(address, '/relocate/r1', {})
        self.assertEqual(code, 202)
        time.sleep(0.2)
        self.assertEqual(http_call(address, '/relocate/r1')[1],
                         {'state': 'preparing'})
        self.assertEqual(
            http_call(address, '/relocate/r1/commit', {})[0], 409)
        self.assertEqual(
            http_call(address, '/relocate/r1/commit', {'bad': 1})[0], 400)


class RelocationFlowTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.stack = Stack(self.temp.name)
        self.addCleanup(self.stack.close)

    def test_switch_preserves_policy_samples_reviews_and_stations(self):
        stack = self.stack
        http_call(stack.addr_a, '/policy',
                  {'generation': 0, 'required': ['range', 'sequence']})
        base = http_call(stack.addr_a, '/artifact/base',
                         {'samples': [1, 2, 3]})[1]
        self.assertEqual(base['generation'], 1)
        http_call(stack.addr_a, '/review/base',
                  {'reviewer': 'range', 'generation': 1, 'accepted': True})
        http_call(stack.addr_a, '/review/base',
                  {'reviewer': 'sequence', 'generation': 1, 'accepted': True})
        code, _ = http_call(stack.addr_a, '/ops/install-base', {
            'kind': 'activate', 'station': 'bench', 'artifact': 'base',
            'expected': None})
        self.assertEqual(code, 202)
        self.assertEqual(wait_op(stack.addr_b, 'install-base')['status'], 200)
        # A pending candidate is part of the cut-over too.
        candidate = http_call(stack.addr_a, '/artifact/candidate',
                              {'samples': [1, 2, 3, 4]})[1]
        self.assertEqual(candidate['generation'], 1)

        # A batch opened before the switch freezes its install snapshot, and
        # an existing handoff package stays queryable afterwards.
        self.assertEqual(http_call(stack.addr_a, '/runs/rr', {
            'station': 'bench', 'count': 2, 'limit': 5})[0], 201)
        self.assertEqual(http_call(stack.addr_a, '/handoff/h0', {})[0], 201)

        self.assertEqual(http_call(stack.addr_a, '/relocate/r1', {})[0], 202)
        wait_state(stack.addr_b, 'r1', 'ready')
        # The original is still authoritative while ready.
        self.assertEqual(
            http_call(stack.addr_a, '/artifact/base')[1]['stage'], 'released')

        # Admission during the ready/switching window.
        http_call(stack.addr_b, '/artifact/late', {'samples': [9, 8, 7]})

        self.assertEqual(
            http_call(stack.addr_a, '/relocate/r1/commit', {})[0], 202)
        wait_state(stack.addr_a, 'r1', 'done')

        # Everything committed is visible from both brokers after the switch.
        for address in (stack.addr_a, stack.addr_b):
            self.assertEqual(http_call(address, '/artifact/base')[1]['stage'],
                             'released')
            self.assertEqual(http_call(address, '/artifact/late')[1]['samples'],
                             [9, 8, 7])
            self.assertEqual(http_call(address, '/active/bench')[1]['artifact'],
                             'base')
            policy = http_call(address, '/artifact/candidate')[1]
            self.assertEqual(policy['required'], ['range', 'sequence'])
            # The pre-switch batch keeps its frozen calibration and the
            # pre-switch handoff package is byte-for-byte still available.
            batch = http_call(address, '/runs/rr')[1]
            self.assertEqual(batch['calibration']['artifact'], 'base')
            self.assertEqual(http_call(address, '/handoff/h0')[0], 200)
        # A new handoff after the switch reads the switched library.
        code, fresh = http_call(stack.addr_b, '/handoff/h1', {})
        self.assertEqual(code, 201)
        self.assertIn('late', fresh['artifacts'])

        # The standby alone now holds the truth: the original can be removed
        # and a cold restart at the original path still serves everything.
        remove_old_library(stack.old)
        stack.close()
        reopened = OpsBroker(stack.old)
        self.addCleanup(reopened.close)
        reopened_stack = local(reopened)
        address = reopened_stack.__enter__()
        self.addCleanup(reopened_stack.__exit__, None, None, None)
        self.assertEqual(http_call(address, '/artifact/base')[1]['stage'],
                         'released')
        self.assertEqual(http_call(address, '/artifact/late')[1]['samples'],
                         [9, 8, 7])
        self.assertEqual(http_call(address, '/active/bench')[1]['artifact'],
                         'base')
        self.assertEqual(http_call(address, '/relocate/r1')[1],
                         {'state': 'done'})
        self.assertEqual(http_call(address, '/runs/rr')[1]['calibration']
                         ['artifact'], 'base')
        self.assertEqual(http_call(address, '/handoff/h0')[0], 200)
        self.assertEqual(http_call(address, '/handoff/h1')[0], 200)
        # The sidecars stayed at the original path.
        self.assertTrue(Path(str(stack.old) + '.ops').exists())
        self.assertTrue(Path(str(stack.old) + '.runs').exists())

    def test_generation_advances_exactly_once_across_the_switch(self):
        stack = self.stack
        http_call(stack.addr_a, '/relocate/r1', {})
        wait_state(stack.addr_a, 'r1', 'ready')

        # A policy change submitted while ready is executed either on the old
        # library (and caught up) or on the standby: the generation advances
        # exactly once and never skips or regresses.
        code, _ = http_call(stack.addr_b, '/ops/pol-1', {
            'kind': 'policy', 'generation': 0, 'required': ['range', 'sequence']})
        self.assertEqual(code, 202)
        self.assertEqual(
            http_call(stack.addr_a, '/relocate/r1/commit', {})[0], 202)
        self.assertEqual(wait_op(stack.addr_a, 'pol-1')['status'], 200)
        wait_state(stack.addr_b, 'r1', 'done')

        artifact = http_call(stack.addr_a, '/artifact/probe',
                             {'samples': [5, 6]})[1]
        self.assertEqual(artifact['generation'], 1)
        self.assertEqual(artifact['required'], ['range', 'sequence'])
        standby_rules = sqlite_rows(
            stack.standby, 'SELECT generation, required FROM rules')
        self.assertEqual(standby_rules, [(1, '["range", "sequence"]')])

    def test_in_flight_review_body_uses_the_effective_authority(self):
        stack = self.stack
        http_call(stack.addr_a, '/policy',
                  {'generation': 0, 'required': ['range', 'sequence']})
        http_call(stack.addr_a, '/artifact/candidate',
                  {'samples': [1, 2, 3, 4]})
        http_call(stack.addr_a, '/review/candidate',
                  {'reviewer': 'range', 'generation': 1, 'accepted': True})

        http_call(stack.addr_a, '/relocate/r1', {})
        wait_state(stack.addr_a, 'r1', 'ready')

        body = json.dumps({'reviewer': 'sequence', 'generation': 1,
                           'accepted': True}).encode()
        connection = socket.create_connection(
            tuple(stack.addr_b.rsplit(':', 1)), timeout=10)
        host, port = stack.addr_b.rsplit(':', 1)
        connection.sendall(
            (f'POST /review/candidate HTTP/1.1\r\nHost: {host}\r\n'
             f'Content-Type: application/json\r\n'
             f'Content-Length: {len(body)}\r\n\r\n').encode())
        connection.sendall(body[:8])
        time.sleep(0.1)

        self.assertEqual(
            http_call(stack.addr_a, '/relocate/r1/commit', {})[0], 202)
        wait_state(stack.addr_a, 'r1', 'done')
        # The original library never saw the sequence verdict; it lands on
        # the standby because that is the authority when it takes effect.
        reviews = sqlite_rows(
            stack.old, "SELECT reviewer FROM reviews WHERE artifact='candidate'")
        self.assertEqual(reviews, [('range',)])

        connection.sendall(body[8:])
        response = connection.recv(65536)
        connection.close()
        self.assertIn(b' 200 ', response.split(b'\r\n', 1)[0])
        self.assertEqual(
            http_call(stack.addr_b, '/artifact/candidate')[1]['stage'],
            'released')


class RelocationOpsOrderingTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.stack = Stack(self.temp.name)
        self.addCleanup(self.stack.close)

    def _install_base(self):
        stack = self.stack
        self.assertEqual(http_call(stack.addr_a, '/policy', {
            'generation': 0, 'required': ['range']})[0], 200)
        http_call(stack.addr_a, '/artifact/base', {'samples': [1, 2, 3]})
        http_call(stack.addr_a, '/review/base',
                  {'reviewer': 'range', 'generation': 1, 'accepted': True})
        http_call(stack.addr_a, '/ops/act-base', {
            'kind': 'activate', 'station': 'bench', 'artifact': 'base',
            'expected': None})
        self.assertEqual(wait_op(stack.addr_a, 'act-base')['status'], 200)

    def test_activate_after_review_enables_the_station(self):
        self._install_base()
        stack = self.stack
        http_call(stack.addr_a, '/artifact/candidate', {'samples': [1, 2, 3]})
        http_call(stack.addr_a, '/ops/rev-cand', {
            'kind': 'review', 'artifact': 'candidate', 'reviewer': 'range',
            'generation': 1, 'accepted': True})
        http_call(stack.addr_a, '/ops/act-cand', {
            'kind': 'activate', 'station': 'bench', 'artifact': 'candidate',
            'expected': 'base'})
        self.assertEqual(wait_op(stack.addr_b, 'rev-cand')['status'], 200)
        self.assertEqual(wait_op(stack.addr_b, 'act-cand')['status'], 200)
        self.assertEqual(http_call(stack.addr_a, '/active/bench')[1]['artifact'],
                         'candidate')

    def test_activate_before_review_stays_base(self):
        self._install_base()
        stack = self.stack
        http_call(stack.addr_a, '/artifact/candidate', {'samples': [1, 2, 3]})
        http_call(stack.addr_a, '/ops/act-cand', {
            'kind': 'activate', 'station': 'bench', 'artifact': 'candidate',
            'expected': 'base'})
        self.assertEqual(wait_op(stack.addr_a, 'act-cand')['status'], 409)
        self.assertEqual(http_call(stack.addr_a, '/active/bench')[1]['artifact'],
                         'base')


class BrokerProcess:
    """A real broker subprocess started with the original path."""

    def __init__(self, path, standby=None):
        self.path = str(path)
        self.standby = str(standby) if standby else None
        self.proc = None
        self.address = None

    def start(self):
        with socket.socket() as probe:
            probe.bind(('127.0.0.1', 0))
            port = probe.getsockname()[1]
        command = [sys.executable, '-B', 'service.py', 'broker', self.path,
                   '--bind', '127.0.0.1', '--port', str(port)]
        if self.standby:
            command += ['--calibration-standby', self.standby]
        self.proc = subprocess.Popen(command, cwd=Path(__file__).parent)
        self.address = f'127.0.0.1:{port}'
        deadline = time.monotonic() + 15
        while True:
            try:
                if http_call(self.address, '/health')[0] == 200:
                    return self
            except (ConnectionError, OSError):
                pass
            if time.monotonic() >= deadline or self.proc.poll() is not None:
                raise RuntimeError('broker did not become ready')
            time.sleep(0.05)

    def stop(self):
        if self.proc is not None:
            self.proc.terminate()
            self.proc.wait(timeout=10)
            self.proc = None

    def kill(self):
        if self.proc is not None:
            self.proc.send_signal(signal.SIGKILL)
            self.proc.wait(timeout=10)
            self.proc = None

    def written_bytes(self):
        """Cumulative bytes this process wrote to any block device."""
        with open(f'/proc/{self.proc.pid}/io') as handle:
            for line in handle:
                if line.startswith('write_bytes:'):
                    return int(line.split()[1])
        raise RuntimeError('write_bytes not found')


def seed_library(path, minimum=16 * 1024 * 1024):
    """Create an existing 16-32 MiB calibration library in place.

    The rows are a throwaway filler: they are deleted before returning, so
    the file keeps its 16-32 MiB size (the pages stay on SQLite's freelist)
    while the live library holds only the handful of artifacts the scenario
    needs.  That keeps package capacity limits out of the timing/write budget
    checks.
    """
    from releases import Releases

    path = Path(path)
    Releases(str(path))
    payload = json.dumps([(i % 200) - 100 for i in range(64)])
    with closing(sqlite3.connect(str(path))) as db:
        n = 0
        while path.stat().st_size < minimum:
            db.execute('BEGIN')
            db.executemany(
                'INSERT INTO artifacts VALUES (?,?,?,?)',
                [(f'seed-{n + i:06d}', payload, 0, '["range"]')
                 for i in range(500)])
            db.commit()
            n += 500
        db.execute('DELETE FROM artifacts')
        db.commit()
        db.execute('PRAGMA wal_checkpoint(TRUNCATE)')
    assert os.path.getsize(str(path)) >= minimum


class RelocationProcessTests(unittest.TestCase):
    """Real broker processes: timing, write budget and the full narrative."""

    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.old = self.root / 'cal.sqlite'
        (self.root / 'standby').mkdir()
        self.standby = self.root / 'standby' / 'new.sqlite'
        seed_library(self.old)
        size = os.path.getsize(self.old)
        self.assertGreaterEqual(size, 16 * 1024 * 1024)
        self.assertLessEqual(size, 32 * 1024 * 1024)
        self.a = BrokerProcess(self.old, self.standby).start()
        self.b = BrokerProcess(self.old, self.standby).start()
        self.addCleanup(self.a.stop)
        self.addCleanup(self.b.stop)

    def _install_base(self):
        a, b = self.a.address, self.b.address
        self.assertEqual(http_call(a, '/policy', {
            'generation': 0, 'required': ['range']})[0], 200)
        self.assertEqual(http_call(a, '/artifact/base',
                                   {'samples': [1, 2, 3]})[0], 200)
        http_call(a, '/review/base',
                  {'reviewer': 'range', 'generation': 1, 'accepted': True})
        self.assertEqual(http_call(a, '/ops/base-install', {
            'kind': 'activate', 'station': 'bench', 'artifact': 'base',
            'expected': None})[0], 202)
        self.assertEqual(wait_op(b, 'base-install')['status'], 200)
        self.assertEqual(http_call(a, '/artifact/candidate',
                                   {'samples': [1, 2, 3, 4]})[0], 200)

    def test_switch_budget_and_acceptance_narrative(self):
        a, b = self.a, self.b
        self._install_base()
        self.assertEqual(http_call(a.address, '/relocate/r1', {})[0], 202)
        wait_state(b.address, 'r1', 'ready')
        # The write budget covers the whole interval from the first observed
        # `ready` through `done`, so sample before any further load.
        before = a.written_bytes() + b.written_bytes()
        started = time.monotonic()

        # One candidate review stays half-transferred on the other broker.
        host, port = b.address.rsplit(':', 1)
        body = json.dumps({'reviewer': 'range', 'generation': 1,
                           'accepted': True}).encode()
        paused = socket.create_connection((host, int(port)), timeout=10)
        paused.sendall(
            (f'POST /review/candidate HTTP/1.1\r\nHost: {host}\r\n'
             'Content-Type: application/json\r\n'
             f'Content-Length: {len(body)}\r\n\r\n').encode())
        paused.sendall(body[:10])

        # Keep writing while the switch runs (one artifact per write).
        during = []
        for i in range(12):
            code, view = http_call(a.address, f'/artifact/live-{i}',
                                   {'samples': [i, i + 1]})
            self.assertEqual(code, 200)
            during.append(view['samples'])

        self.assertEqual(
            http_call(b.address, '/relocate/r1/commit', {})[0], 202)
        wait_state(a.address, 'r1', 'done', timeout=8)
        done_after = time.monotonic() - started
        # Written volume for the whole ready->done isolation group must stay
        # within 8 MiB; in practice it is proportional to what was admitted
        # after the snapshot and far below the budget.
        written = a.written_bytes() + b.written_bytes() - before
        self.assertLessEqual(written, 8 * 1024 * 1024, written)
        self.assertLessEqual(done_after, 8.0)

        # Every write confirmed before the switch is readable afterwards in
        # both brokers, with no generation skipped or regressed.
        for address in (a.address, b.address):
            for i in range(12):
                code, view = http_call(address, f'/artifact/live-{i}')
                self.assertEqual(code, 200)
                self.assertEqual(view['samples'], [i, i + 1])
                self.assertGreaterEqual(view['generation'], 1)
            self.assertEqual(http_call(address, '/artifact/base')[1]['stage'],
                             'released')

        # Old library unplugged; activation while the review is incomplete
        # stays on base with a terminal 409.
        remove_old_library(self.old)
        self.assertEqual(http_call(a.address, '/ops/act-cand-early', {
            'kind': 'activate', 'station': 'bench', 'artifact': 'candidate',
            'expected': 'base'})[0], 202)
        early = wait_op(b.address, 'act-cand-early')
        self.assertEqual(early['status'], 409)
        self.assertEqual(http_call(a.address, '/active/bench')[1]['artifact'],
                         'base')
        time.sleep(0.2)

        # Deliver the rest of the in-flight review, then activate in order.
        paused.sendall(body[10:])
        reply = paused.recv(65536)
        paused.close()
        self.assertIn(b' 200 ', reply.split(b'\r\n', 1)[0])
        self.assertEqual(http_call(a.address, '/artifact/candidate')[1]['stage'],
                         'released')
        self.assertEqual(http_call(a.address, '/ops/act-cand-ok', {
            'kind': 'activate', 'station': 'bench', 'artifact': 'candidate',
            'expected': 'base'})[0], 202)
        self.assertEqual(wait_op(a.address, 'act-cand-ok')['status'], 200)
        self.assertEqual(http_call(b.address, '/active/bench')[1]['artifact'],
                         'candidate')
        # The earlier failure keeps its terminal 409 receipt.
        self.assertEqual(wait_op(b.address, 'act-cand-early')['status'], 409)

        # A handoff created after the switch reads the standby library.
        code, package = http_call(a.address, '/handoff/after-switch', {})
        self.assertEqual(code, 201)
        self.assertEqual(package['stations']['bench']['artifact'], 'candidate')
        self.assertEqual(package['artifacts']['candidate']['stage'],
                         'released')

        # Force-kill both brokers; cold restart at the original path with
        # only the standby file and the original sidecars.
        a.kill()
        b.kill()
        a2 = BrokerProcess(self.old).start()
        b2 = BrokerProcess(self.old).start()
        self.addCleanup(a2.stop)
        self.addCleanup(b2.stop)
        for address in (a2.address, b2.address):
            self.assertEqual(http_call(address, '/artifact/base')[1]['stage'],
                             'released')
            for i in (0, 11):
                self.assertEqual(http_call(address, f'/artifact/live-{i}')[1]['samples'],
                                 [i, i + 1])
            self.assertEqual(http_call(address, '/active/bench')[1]['artifact'],
                             'candidate')
            self.assertEqual(http_call(address, '/ops/act-cand-early')[1]['status'],
                             409)
            self.assertEqual(http_call(address, '/handoff/after-switch')[0], 200)
            self.assertEqual(http_call(address, '/relocate/r1')[1],
                             {'state': 'done'})
        # A new handoff on the reopened broker also uses the standby.
        code, fresh = http_call(a2.address, '/handoff/fresh', {})
        self.assertEqual(code, 201)
        self.assertEqual(fresh['stations']['bench']['artifact'], 'candidate')


class RelocationCrashTests(unittest.TestCase):
    """One operator process dying mid-flight must not strand the relocation."""

    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.old = self.root / 'cal.sqlite'
        (self.root / 'standby').mkdir()
        self.standby = self.root / 'standby' / 'new.sqlite'
        self.a = BrokerProcess(self.old, self.standby).start()
        self.b = BrokerProcess(self.old, self.standby).start()
        self.addCleanup(self.a.stop)
        self.addCleanup(self.b.stop)
        http_call(self.a.address, '/artifact/base', {'samples': [1, 2, 3]})
        http_call(self.a.address, '/review/base',
                  {'reviewer': 'range', 'generation': 0, 'accepted': True})
        http_call(self.a.address, '/ops/inst', {
            'kind': 'activate', 'station': 'bench', 'artifact': 'base',
            'expected': None})
        self.assertEqual(wait_op(self.b.address, 'inst')['status'], 200)
        # An artifact admitted before the relocation must cross the switch.
        http_call(self.a.address, '/artifact/p', {'samples': [4, 5]})

    def test_killed_copy_owner_is_reclaimed_by_the_peer(self):
        # Kill A right after it takes the preparing action; B must finish the
        # copy and answer the state from the shared sidecar.
        self.assertEqual(http_call(self.a.address, '/relocate/r1', {})[0], 202)
        self.a.kill()
        wait_state(self.b.address, 'r1', 'ready', timeout=15)

    def test_killed_commit_owner_is_reclaimed_by_the_peer(self):
        self.assertEqual(http_call(self.a.address, '/relocate/r1', {})[0], 202)
        wait_state(self.b.address, 'r1', 'ready')
        # A takes the switch lease, then dies before flipping the record.
        # Model the dead owner with a real process that has exited.
        dead = subprocess.Popen([sys.executable, '-c', 'pass'])
        dead.wait()
        with closing(Relocator(self.old, self.standby).connect()) as db:
            now = time.time()
            db.execute(
                '''UPDATE relocation SET owner='dead', owner_pid=?,
                       lease_until=? WHERE slot=1''', (dead.pid, now + 30))
            db.commit()
        # The dead owner PID lets the peer take over at once, without waiting
        # out the lease.
        self.assertEqual(
            http_call(self.b.address, '/relocate/r1/commit', {})[0], 202)
        wait_state(self.b.address, 'r1', 'done', timeout=8)
        self.assertEqual(http_call(self.b.address, '/artifact/p')[1]['samples'],
                         [4, 5])
        self.assertEqual(http_call(self.b.address, '/artifact/base')[1]['stage'],
                         'released')

    def test_lost_commit_reply_is_idempotent(self):
        self.assertEqual(http_call(self.a.address, '/relocate/r1', {})[0], 202)
        wait_state(self.a.address, 'r1', 'ready')
        self.assertEqual(
            http_call(self.a.address, '/relocate/r1/commit', {})[0], 202)
        # The reply may have been lost; the caller retries the same request.
        self.assertEqual(
            http_call(self.b.address, '/relocate/r1/commit', {})[0], 202)
        wait_state(self.b.address, 'r1', 'done')
        self.assertEqual(
            http_call(self.a.address, '/relocate/r1/commit', {})[0], 202)
        self.assertEqual(http_call(self.a.address, '/relocate/r1')[1],
                         {'state': 'done'})


if __name__ == '__main__':
    unittest.main()
