"""Tests for dual-probe measurement batches (runs)."""

import http.client
import json
import signal
import socket
import struct
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from contextlib import closing
from pathlib import Path
from urllib.error import HTTPError
from urllib.request import Request, urlopen

from demo import local
from ops import OpsBroker
from runs import MAX_RUNS, first_deviation


def http_call(address, path, payload=None, method=None):
    data = json.dumps(payload).encode() if payload is not None else None
    req = Request(f'http://{address}{path}', data=data, method=method)
    try:
        with urlopen(req, timeout=8) as response:
            return response.status, json.load(response)
    except HTTPError as error:
        with error:
            return error.code, json.load(error)


def raw_call(address, method, path, body=None, timeout=8):
    """Raw-byte request; returns (status, response body bytes)."""
    conn = http.client.HTTPConnection(address, timeout=timeout)
    conn.request(method, path, body=body)
    response = conn.getresponse()
    data = response.read()
    status = response.status
    conn.close()
    return status, data


def pack(samples):
    return struct.pack(f'<{len(samples)}h', *samples)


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


def wait_decided(address, run_id, timeout=8):
    deadline = time.monotonic() + timeout
    view = None
    while time.monotonic() < deadline:
        code, view = http_call(address, f'/runs/{run_id}')
        if code == 200 and view['state'] in ('held', 'released'):
            return view
        time.sleep(0.05)
    raise AssertionError(f'run {run_id} was not decided in time: {view}')


class RunHttpTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.path = Path(self.temp.name) / 'cal.sqlite'
        self.broker = OpsBroker(self.path)
        self.addCleanup(self.broker.close)
        self._stack = local(self.broker)
        self.address = self._stack.__enter__()
        self.addCleanup(self._stack.__exit__, None, None, None)
        install_station(self.broker, 'bench', 'cal-a', 3, [10, 20, 30])

    def open_run(self, run_id='run-1', station='bench', count=6, limit=5):
        return http_call(self.address, f'/runs/{run_id}',
                         {'station': station, 'count': count, 'limit': limit})

    # -- batch open contract --------------------------------------------------

    def test_open_freezes_calibration_and_starts_recording(self):
        code, view = self.open_run()
        self.assertEqual(code, 201, view)
        self.assertEqual(view['calibration'],
                         {'artifact': 'cal-a', 'generation': 3,
                          'samples': [10, 20, 30]})
        self.assertEqual(view['state'], 'recording')
        self.assertEqual(view['count'], 6)
        self.assertEqual(view['limit'], 5)
        self.assertEqual(view['station'], 'bench')
        code, fetched = http_call(self.address, '/runs/run-1')
        self.assertEqual(code, 200)
        self.assertEqual(fetched, view)

    def test_replay_same_params_200_different_params_409(self):
        code, first = self.open_run()
        self.assertEqual(code, 201)
        code, replay = self.open_run()
        self.assertEqual(code, 200)
        self.assertEqual(replay, first)
        for params in ({'station': 'bench', 'count': 7, 'limit': 5},
                       {'station': 'bench', 'count': 6, 'limit': 4},
                       {'station': 'other', 'count': 6, 'limit': 5}):
            code, _ = http_call(self.address, '/runs/run-1', params)
            self.assertEqual(code, 409, params)
        # Failed replays leave the stored batch untouched.
        self.assertEqual(http_call(self.address, '/runs/run-1')[1], first)

    def test_unknown_station_404_and_no_batch_created(self):
        code, _ = self.open_run(station='ghost')
        self.assertEqual(code, 404)
        code, _ = http_call(self.address, '/runs/run-1')
        self.assertEqual(code, 404)

    def test_bad_open_requests_400(self):
        bad_bodies = [
            {},
            {'station': 'bench', 'count': 6},                      # no limit
            {'station': 'bench', 'count': 6, 'limit': 5, 'x': {}}, # ok actually
            {'station': 'bad id', 'count': 6, 'limit': 5},
            {'station': 'bench', 'count': 0, 'limit': 5},
            {'station': 'bench', 'count': 8388609, 'limit': 5},
            {'station': 'bench', 'count': '6', 'limit': 5},
            {'station': 'bench', 'count': True, 'limit': 5},
            {'station': 'bench', 'count': 6.0, 'limit': 5},
            {'station': 'bench', 'count': 6, 'limit': -1},
            {'station': 'bench', 'count': 6, 'limit': 65536},
            {'station': 'bench', 'count': 6, 'limit': '5'},
        ]
        for i, body in enumerate(bad_bodies):
            with self.subTest(i=i, body=body):
                want = 201 if 'x' in body else 400
                code, _ = http_call(self.address, f'/runs/bad-{i}', body)
                self.assertEqual(code, want, body)
        code, _ = http_call(self.address, '/runs/bad%20id',
                            {'station': 'bench', 'count': 6, 'limit': 5})
        self.assertEqual(code, 400)
        code, _ = http_call(self.address, '/runs/unknown-run')
        self.assertEqual(code, 404)

    def test_calibration_pinned_across_station_cutover(self):
        code, before = self.open_run('run-before')
        self.assertEqual(code, 201)
        # Station cutover to a new calibration version.
        install_station(self.broker, 'bench', 'cal-b', 4, [11, 22], seq=2)
        code, after = self.open_run('run-after')
        self.assertEqual(code, 201)
        self.assertEqual(after['calibration']['artifact'], 'cal-b')
        # The already-open batch keeps its open-time calibration forever.
        code, view = http_call(self.address, '/runs/run-before')
        self.assertEqual(code, 200)
        self.assertEqual(view['calibration']['artifact'], 'cal-a')
        self.assertEqual(view['calibration']['generation'], 3)
        # Replaying the open after the cutover returns the frozen snapshot.
        code, replay = self.open_run('run-before')
        self.assertEqual(code, 200)
        self.assertEqual(replay['calibration']['artifact'], 'cal-a')

    def test_capacity_sixteen_runs(self):
        for i in range(MAX_RUNS):
            code, view = self.open_run(f'cap-{i}')
            self.assertEqual(code, 201, (i, view))
        code, _ = self.open_run('cap-overflow')
        self.assertEqual(code, 409)
        # Replaying an existing id still works at capacity.
        code, _ = self.open_run('cap-0')
        self.assertEqual(code, 200)

    # -- fragment intake contract ----------------------------------------------

    def fill(self, run_id, probe, pieces):
        """Upload {offset: samples} pieces; return {offset: (code, view)}."""
        out = {}
        for offset, samples in pieces.items():
            code, view = raw_call(
                self.address, 'POST', f'/runs/{run_id}/{probe}/{offset}',
                pack(samples))
            out[offset] = (code, view)
        return out

    def test_out_of_order_shards_and_byte_exact_get(self):
        self.open_run(count=6)
        primary = {4: [40, 41], 0: [0, 1], 2: [2, 3]}   # out of order
        witness = {3: [30, 31, 32], 0: [10, 11, 12]}    # different boundaries
        got = self.fill('run-1', 'primary', primary)
        self.assertEqual([c for c, _ in got.values()], [201, 201, 201])
        got = self.fill('run-1', 'witness', witness)
        self.assertEqual([c for c, _ in got.values()], [201, 201])

        for offset, samples in primary.items():
            code, data = raw_call(
                self.address, 'GET', f'/runs/run-1/primary/{offset}')
            self.assertEqual(code, 200)
            self.assertEqual(data, pack(samples), offset)
        # A start offset that was never confirmed is a 404.
        code, _ = raw_call(self.address, 'GET', '/runs/run-1/primary/1')
        self.assertEqual(code, 404)
        code, _ = raw_call(self.address, 'GET', '/runs/run-1/primary/3')
        self.assertEqual(code, 404)
        code, _ = raw_call(self.address, 'GET', '/runs/ghost/primary/0')
        self.assertEqual(code, 404)

    def test_fragment_replay_200_and_overlap_409(self):
        self.open_run(count=6)
        self.assertEqual(self.fill('run-1', 'primary', {0: [0, 1]})[0][0], 201)
        # Exact replay: same probe, same start, same bytes.
        self.assertEqual(self.fill('run-1', 'primary', {0: [0, 1]})[0][0], 200)
        # Same start, different bytes.
        self.assertEqual(self.fill('run-1', 'primary', {0: [9, 9]})[0][0], 409)
        # Same start, longer/shorter coverage.
        self.assertEqual(self.fill('run-1', 'primary', {0: [0, 1, 2]})[0][0], 409)
        self.assertEqual(self.fill('run-1', 'primary', {0: [0]})[0][0], 409)
        # Partial overlap on both sides.
        self.assertEqual(self.fill('run-1', 'primary', {1: [5, 6]})[1][0], 409)
        # The other probe is an independent range: same offsets are free.
        self.assertEqual(self.fill('run-1', 'witness', {0: [0, 1]})[0][0], 201)
        # Adjacent, non-overlapping continuation is fine.
        self.assertEqual(self.fill('run-1', 'primary', {2: [2, 3]})[2][0], 201)
        # Spanning two confirmed fragments is an overlap, not a replay.
        self.assertEqual(
            self.fill('run-1', 'primary', {0: [0, 1, 2, 3]})[0][0], 409)
        # Confirmed bytes are unchanged by all the rejected attempts.
        code, data = raw_call(self.address, 'GET', '/runs/run-1/primary/0')
        self.assertEqual((code, data), (200, pack([0, 1])))

    def test_fragment_malformed_requests(self):
        self.open_run(count=6)
        cases = [
            b'',                 # empty
            b'\x01',             # odd length
            b'\x00' * (1024 * 1024 + 2),  # over 1 MiB
        ]
        for body in cases:
            code, _ = raw_call(self.address, 'POST', '/runs/run-1/primary/0', body)
            self.assertEqual(code, 400, len(body))
        # Range must stay inside the probe: count is 6 samples.
        self.assertEqual(
            raw_call(self.address, 'POST', '/runs/run-1/primary/5',
                     pack([1, 2]))[0], 400)
        self.assertEqual(
            raw_call(self.address, 'POST', '/runs/run-1/primary/6',
                     pack([1]))[0], 400)
        # Bad probe / offset grammar.
        self.assertEqual(
            raw_call(self.address, 'POST', '/runs/run-1/middle/0',
                     pack([1]))[0], 400)
        for bad_offset in ('x', '-1', '+1', '1.0', '0x1'):
            self.assertEqual(
                raw_call(self.address, 'POST',
                         f'/runs/run-1/primary/{bad_offset}', pack([1]))[0],
                400, bad_offset)
            self.assertEqual(
                raw_call(self.address, 'GET',
                         f'/runs/run-1/primary/{bad_offset}')[0],
                400, bad_offset)
        # Unknown run is a 404 (even for an otherwise legal fragment).
        self.assertEqual(
            raw_call(self.address, 'POST', '/runs/ghost/primary/0',
                     pack([1]))[0], 404)
        # Nothing was confirmed by any of the rejected requests.
        code, _ = raw_call(self.address, 'GET', '/runs/run-1/primary/0')
        self.assertEqual(code, 404)
        self.assertEqual(
            raw_call(self.address, 'POST', '/runs/run-1/primary/0',
                     pack([1]))[0], 201)

    def test_chunked_transfer_fragment(self):
        self.open_run(count=4)
        conn = http.client.HTTPConnection(self.address, timeout=8)
        conn.request('POST', '/runs/run-1/primary/0',
                     body=[pack([1, 2]), pack([3, 4])], encode_chunked=True)
        response = conn.getresponse()
        self.assertEqual(response.status, 201)
        response.read()
        conn.close()
        code, data = raw_call(self.address, 'GET', '/runs/run-1/primary/0')
        self.assertEqual((code, data), (200, pack([1, 2, 3, 4])))
        # Oversize chunked bodies are rejected too.
        conn = http.client.HTTPConnection(self.address, timeout=8)
        conn.request('POST', '/runs/run-1/witness/0',
                     body=[b'\x00' * (1024 * 1024), b'\x00\x00'],
                     encode_chunked=True)
        response = conn.getresponse()
        self.assertEqual(response.status, 400)
        response.read()
        conn.close()

    # -- quality control --------------------------------------------------------

    def test_held_reports_earliest_bad_and_refuses_delivery(self):
        self.open_run(count=6, limit=5)
        # The later out-of-limit sample (index 4) arrives first.
        self.fill('run-1', 'primary', {4: [100, 5], 0: [0, 1, 2, 3]})
        self.fill('run-1', 'witness', {4: [90, 5], 2: [2, 30], 0: [0, 1]})
        view = wait_decided(self.address, 'run-1')
        self.assertEqual(view['state'], 'held')
        # index 3 (|3-30|=27) is earlier than index 4 (|100-90|=10).
        self.assertEqual(view['first_bad'], 3)
        # Delivery is refused for a held batch...
        code, _ = raw_call(self.address, 'GET', '/runs/run-1/delivery')
        self.assertEqual(code, 409)
        # ...but its raw fragments stay queryable.
        code, data = raw_call(self.address, 'GET', '/runs/run-1/witness/2')
        self.assertEqual((code, data), (200, pack([2, 30])))

    def test_released_run_delivers_primary_bytes_in_order(self):
        self.open_run(count=6, limit=5)
        primary = [0, 1, 2, 3, 4, 5]
        witness = [1, 0, 4, 3, 9, 5]   # all within limit 5
        self.fill('run-1', 'primary', {3: primary[3:], 0: primary[:3]})
        self.fill('run-1', 'witness', {0: witness})
        view = wait_decided(self.address, 'run-1')
        self.assertEqual(view['state'], 'released')
        self.assertNotIn('first_bad', view)
        # Delivery refused before release is covered above; now it must
        # return exactly the primary bytes in sample order.
        conn = http.client.HTTPConnection(self.address, timeout=8)
        conn.request('GET', '/runs/run-1/delivery')
        response = conn.getresponse()
        self.assertEqual(response.status, 200)
        self.assertEqual(response.getheader('Content-Length'), str(6 * 2))
        data = response.read()
        conn.close()
        self.assertEqual(data, pack(primary))

    def test_delivery_conflicts_while_recording(self):
        self.open_run(count=2, limit=0)
        code, _ = raw_call(self.address, 'GET', '/runs/run-1/delivery')
        self.assertEqual(code, 409)
        code, _ = raw_call(self.address, 'GET', '/runs/ghost/delivery')
        self.assertEqual(code, 404)

    def test_zero_limit_and_extreme_samples(self):
        self.open_run(count=3, limit=0)
        self.fill('run-1', 'primary', {0: [32767, -32768, 0]})
        self.fill('run-1', 'witness', {0: [32767, -32768, 1]})
        view = wait_decided(self.address, 'run-1')
        self.assertEqual(view['state'], 'held')
        self.assertEqual(view['first_bad'], 2)
        # Maximal possible deviation 65535 fits the maximal limit.
        code, _ = http_call(self.address, '/runs/run-2',
                            {'station': 'bench', 'count': 1, 'limit': 65535})
        self.assertEqual(code, 201)
        self.fill('run-2', 'primary', {0: [32767]})
        self.fill('run-2', 'witness', {0: [-32768]})
        self.assertEqual(wait_decided(self.address, 'run-2')['state'], 'released')

    def test_checking_state_between_completion_and_decision(self):
        # Park the checker so the decision window is observable.
        self.broker.runs._stop.set()
        self.broker.runs._kick.set()
        self.broker.runs._checker.join(timeout=2)
        self.open_run(count=2, limit=5)
        self.fill('run-1', 'primary', {0: [1, 2]})
        self.assertEqual(
            http_call(self.address, '/runs/run-1')[1]['state'], 'recording')
        self.fill('run-1', 'witness', {0: [1, 2]})
        code, view = http_call(self.address, '/runs/run-1')
        self.assertEqual((code, view['state']), (200, 'checking'))
        # Delivery is still refused during the decision window.
        code, _ = raw_call(self.address, 'GET', '/runs/run-1/delivery')
        self.assertEqual(code, 409)


def post_partial(address, path, total_length, head_bytes):
    """Start a POST and stall after sending only part of the body."""
    host, port = address.split(':')
    sock = socket.create_connection((host, int(port)), timeout=8)
    request = (f'POST {path} HTTP/1.1\r\nHost: {address}\r\n'
               f'Content-Length: {total_length}\r\n\r\n').encode()
    sock.sendall(request + head_bytes)
    return sock


def read_response(sock):
    """Read one HTTP/1.0-style response (status, body) from a socket."""
    buf = b''
    while b'\r\n\r\n' not in buf:
        chunk = sock.recv(65536)
        if not chunk:
            break
        buf += chunk
    head, _, rest = buf.partition(b'\r\n\r\n')
    status = int(head.split(b' ', 2)[1])
    length = 0
    for line in head.split(b'\r\n')[1:]:
        if line.lower().startswith(b'content-length:'):
            length = int(line.split(b':', 1)[1].strip())
    while len(rest) < length:
        chunk = sock.recv(65536)
        if not chunk:
            break
        rest += chunk
    return status, rest


class PausedTransferTests(unittest.TestCase):
    """A half-sent fragment reserves nothing; peers confirm without it."""

    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.path = Path(self.temp.name) / 'cal.sqlite'
        self.broker_a = OpsBroker(self.path)
        self.broker_b = OpsBroker(self.path)
        self.addCleanup(self.broker_a.close)
        self.addCleanup(self.broker_b.close)
        self._stack_a = local(self.broker_a)
        self._stack_b = local(self.broker_b)
        self.addr_a = self._stack_a.__enter__()
        self.addr_b = self._stack_b.__enter__()
        self.addCleanup(self._stack_a.__exit__, None, None, None)
        self.addCleanup(self._stack_b.__exit__, None, None, None)
        install_station(self.broker_a, 'bench', 'cal-a', 0, [1, 2, 3])
        code, _ = http_call(self.addr_a, '/runs/run-x',
                            {'station': 'bench', 'count': 100, 'limit': 5})
        self.assertEqual(code, 201)

    def test_paused_fragment_reserves_nothing(self):
        stalled_body = pack(range(1000, 1050))      # 50 samples = 100 bytes
        sock = post_partial(
            self.addr_a, '/runs/run-x/primary/0', 100, stalled_body[:40])
        self.addCleanup(sock.close)
        time.sleep(0.2)  # the partial request is parked inside the server

        # A non-overlapping legal fragment on the other broker confirms
        # well within a second while the first request is paused.
        start = time.monotonic()
        code, _ = raw_call(self.addr_b, 'POST', '/runs/run-x/primary/50',
                           pack(range(50)))
        self.assertEqual(code, 201)
        self.assertLess(time.monotonic() - start, 1.0)

        # The first complete fragment for the same range wins, from the
        # other broker, also within a second.
        winner = pack(range(50))
        start = time.monotonic()
        code, _ = raw_call(self.addr_b, 'POST', '/runs/run-x/primary/0', winner)
        self.assertEqual(code, 201)
        self.assertLess(time.monotonic() - start, 1.0)

        # Completing the stalled, different fragment now conflicts with the
        # range confirmed in the meantime.
        sock.sendall(stalled_body[40:])
        status, _ = read_response(sock)
        self.assertEqual(status, 409)

        # The confirmed bytes are the winner's, from either broker.
        for address in (self.addr_a, self.addr_b):
            code, data = raw_call(address, 'GET', '/runs/run-x/primary/0')
            self.assertEqual((code, data), (200, winner))

    def test_interrupted_transfer_frees_the_range(self):
        body = pack(range(25))  # 50 bytes
        sock = post_partial(
            self.addr_a, '/runs/run-x/witness/10', 50, body[:20])
        time.sleep(0.2)
        sock.close()  # collection link drops mid-transfer
        time.sleep(0.2)
        # The range was never occupied: a fresh, different fragment confirms.
        code, _ = raw_call(self.addr_b, 'POST', '/runs/run-x/witness/10',
                           pack(range(900, 925)))
        self.assertEqual(code, 201)

    def test_four_stalled_streams_do_not_delay_a_legal_fragment(self):
        socks = []
        for i in range(4):
            body = pack([5000 + i] * 10)  # 20 bytes each
            socks.append(post_partial(
                self.addr_a, f'/runs/run-x/primary/{60 + i * 10}', 20,
                body[:8]))
        self.addCleanup(lambda: [s.close() for s in socks])
        time.sleep(0.2)
        start = time.monotonic()
        code, _ = raw_call(self.addr_b, 'POST', '/runs/run-x/witness/0',
                           pack(range(10)))
        self.assertEqual(code, 201)
        self.assertLess(time.monotonic() - start, 1.0)

    def test_paused_chunked_fragment_reserves_nothing(self):
        host, port = self.addr_a.split(':')
        sock = socket.create_connection((host, int(port)), timeout=8)
        self.addCleanup(sock.close)
        stalled = pack(range(20))  # 40 bytes, one chunk
        sock.sendall((f'POST /runs/run-x/primary/0 HTTP/1.1\r\n'
                      f'Host: {self.addr_a}\r\n'
                      'Transfer-Encoding: chunked\r\n\r\n').encode()
                     + b'28\r\n' + stalled[:16])
        time.sleep(0.2)
        # The peer's complete fragment for the same range wins.
        winner = pack(range(900, 920))
        code, _ = raw_call(self.addr_b, 'POST', '/runs/run-x/primary/0', winner)
        self.assertEqual(code, 201)
        # Completing the stalled chunked stream now conflicts.
        sock.sendall(stalled[16:] + b'\r\n0\r\n\r\n')
        status, _ = read_response(sock)
        self.assertEqual(status, 409)
        code, data = raw_call(self.addr_a, 'GET', '/runs/run-x/primary/0')
        self.assertEqual((code, data), (200, winner))


class DurabilityTests(unittest.TestCase):
    def test_cross_broker_and_cold_restart(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        path = Path(temp.name) / 'cal.sqlite'
        broker = OpsBroker(path)
        self.addCleanup(broker.close)
        install_station(broker, 'bench', 'cal-a', 0, [1, 2, 3])
        stack = local(broker)
        address = stack.__enter__()
        self.addCleanup(stack.__exit__, None, None, None)

        code, view = http_call(address, '/runs/run-1',
                               {'station': 'bench', 'count': 4, 'limit': 5})
        self.assertEqual(code, 201)
        self.assertEqual(
            raw_call(address, 'POST', '/runs/run-1/primary/0',
                     pack([7, 8, 9, 10]))[0], 201)
        self.assertEqual(
            raw_call(address, 'POST', '/runs/run-1/witness/0',
                     pack([7, 8, 9, 11]))[0], 201)
        decided = wait_decided(address, 'run-1')
        self.assertEqual(decided['state'], 'released')

        # A second broker on the same path serves everything.
        peer = OpsBroker(path)
        self.addCleanup(peer.close)
        peer_stack = local(peer)
        peer_address = peer_stack.__enter__()
        self.addCleanup(peer_stack.__exit__, None, None, None)
        code, data = raw_call(peer_address, 'GET', '/runs/run-1/primary/0')
        self.assertEqual((code, data), (200, pack([7, 8, 9, 10])))
        code, view = http_call(peer_address, '/runs/run-1')
        self.assertEqual(view['state'], 'released')
        code, data = raw_call(peer_address, 'GET', '/runs/run-1/delivery')
        self.assertEqual((code, data), (200, pack([7, 8, 9, 10])))

        # Cold restart: every confirmed fragment and the verdict survive.
        peer_stack.__exit__(None, None, None)
        peer.close()
        stack.__exit__(None, None, None)
        broker.close()
        reopened = OpsBroker(path)
        self.addCleanup(reopened.close)
        stack2 = local(reopened)
        address2 = stack2.__enter__()
        self.addCleanup(stack2.__exit__, None, None, None)
        code, data = raw_call(address2, 'GET', '/runs/run-1/primary/0')
        self.assertEqual((code, data), (200, pack([7, 8, 9, 10])))
        code, view = http_call(address2, '/runs/run-1')
        self.assertEqual(view['state'], 'released')
        code, data = raw_call(address2, 'GET', '/runs/run-1/delivery')
        self.assertEqual((code, data), (200, pack([7, 8, 9, 10])))

    def test_cold_restart_decides_already_complete_run(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        path = Path(temp.name) / 'cal.sqlite'
        broker = OpsBroker(path)
        install_station(broker, 'bench', 'cal-a', 0, [1])
        _, code = broker.open_run(
            'run-1', {'station': 'bench', 'count': 3, 'limit': 2})
        self.assertEqual(code, 201)
        broker.post_fragment('run-1', 'primary', '0', pack([1, 2, 3]))
        broker.post_fragment('run-1', 'witness', '0', pack([1, 2, 9]))
        # Simulate a broker that died right after confirming the final
        # fragment but before its checker stored the verdict.
        with closing(broker.runs._connect()) as db:
            db.execute('UPDATE runs SET decision=NULL, first_bad=NULL')
            db.commit()
        broker.close()

        reopened = OpsBroker(path)
        self.addCleanup(reopened.close)
        stack = local(reopened)
        address = stack.__enter__()
        self.addCleanup(stack.__exit__, None, None, None)
        start = time.monotonic()
        view = wait_decided(address, 'run-1', timeout=8)
        self.assertLess(time.monotonic() - start, 8)
        self.assertEqual(view['state'], 'held')
        self.assertEqual(view['first_bad'], 2)


class DeviationUnitTests(unittest.TestCase):
    def test_first_deviation_alignment_and_sign(self):
        def chunks(data, size):
            return iter(data[i:i + size] for i in range(0, len(data), size))

        primary = pack([0, 1, 2, 3, 4, 5])
        witness = pack([0, 1, 2, 3, 9, 5])
        # Different shardings per probe must still align by sample index;
        # the deviation at index 4 is |4-9| = 5.
        self.assertEqual(
            first_deviation(chunks(primary, 4), chunks(witness, 6), 6, 4), 4)
        self.assertIsNone(
            first_deviation(chunks(primary, 4), chunks(witness, 6), 6, 5))
        # Negative deviation beyond the limit is caught too.
        self.assertEqual(
            first_deviation(chunks(witness, 2), chunks(primary, 2), 6, 3), 4)
        # Exact-limit samples pass; int16 extremes work.
        edge_p = pack([32767, -32768])
        edge_w = pack([-32768, 32767])
        self.assertEqual(
            first_deviation(chunks(edge_p, 4), chunks(edge_w, 4), 2, 65534), 0)
        self.assertIsNone(
            first_deviation(chunks(edge_p, 4), chunks(edge_w, 4), 2, 65535))


class BrokerProcess:
    """A real broker subprocess against a calibration path."""

    def __init__(self, path):
        self.path = str(path)
        self.proc = None
        self.address = None

    def start(self):
        with socket.socket() as probe:
            probe.bind(('127.0.0.1', 0))
            port = probe.getsockname()[1]
        self.proc = subprocess.Popen(
            [sys.executable, '-B', 'service.py', 'broker', self.path,
             '--bind', '127.0.0.1', '--port', str(port)],
            cwd=Path(__file__).parent)
        self.address = f'127.0.0.1:{port}'
        deadline = time.monotonic() + 10
        while True:
            try:
                code, _ = http_call(self.address, '/health')
                if code == 200:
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

    def rss_kib(self):
        with open(f'/proc/{self.proc.pid}/status') as handle:
            for line in handle:
                if line.startswith('VmRSS:'):
                    return int(line.split()[1])
        raise RuntimeError('VmRSS not found')


class RssSampler:
    """Peak RSS of a process, polled on a short interval."""

    def __init__(self, broker, interval=0.01):
        self.broker = broker
        self.interval = interval
        self.peak_kib = 0
        self._stop = threading.Event()
        self._thread = threading.Thread(target=self._run, daemon=True)

    def _run(self):
        while not self._stop.is_set():
            try:
                self.peak_kib = max(self.peak_kib, self.broker.rss_kib())
            except (FileNotFoundError, ProcessLookupError, RuntimeError):
                return
            self._stop.wait(self.interval)

    def __enter__(self):
        self._thread.start()
        return self

    def __exit__(self, *exc):
        self._stop.set()
        self._thread.join(timeout=2)


def wait_op_done(address, op_id, timeout=10):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        code, view = http_call(address, f'/ops/{op_id}')
        if code == 200 and view.get('state') == 'done':
            return view
        time.sleep(0.02)
    raise AssertionError(f'operation {op_id} did not finish')


def install_station_over_ops(address, station, artifact, samples, tag='1',
                             expected=None):
    """Drive the original admit/review/activate entries to enable a station."""
    http_call(address, f'/ops/admit-{tag}',
              {'kind': 'admit', 'artifact': artifact, 'samples': samples})
    view = wait_op_done(address, f'admit-{tag}')
    assert view['status'] == 200, view
    generation = view['result']['generation']
    http_call(address, f'/ops/review-{tag}',
              {'kind': 'review', 'artifact': artifact, 'reviewer': 'range',
               'generation': generation, 'accepted': True})
    assert wait_op_done(address, f'review-{tag}')['status'] == 200
    http_call(address, f'/ops/activate-{tag}',
              {'kind': 'activate', 'station': station, 'artifact': artifact,
               'expected': expected})
    view = wait_op_done(address, f'activate-{tag}')
    assert view['status'] == 200, view
    return view['result']


class BrokerProcessBudgetTests(unittest.TestCase):
    """Max-size batches against a real broker process.

    Verifies the 8 s decision budget and the 24 MiB peak-RSS allowance
    while receiving, checking and downloading an 8388608-point batch, and
    that fragments confirmed before a force-kill survive the restart.
    """

    def test_max_size_run_budgets_and_force_kill_recovery(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        path = Path(temp.name) / 'cal.sqlite'

        broker = BrokerProcess(path).start()
        self.addCleanup(broker.stop)
        snapshot = install_station_over_ops(broker.address, 'bench', 'cal-a',
                                            [3, 1, 4])

        # Confirm one fragment, then force-kill the broker mid-recording.
        code, _ = http_call(broker.address, '/runs/early',
                            {'station': 'bench', 'count': 4, 'limit': 5})
        self.assertEqual(code, 201)
        early = pack([11, 12, 13, 14])
        self.assertEqual(
            raw_call(broker.address, 'POST', '/runs/early/primary/0',
                     early)[0], 201)
        broker.kill()

        # A cold-started broker on the same path serves the confirmed bytes.
        broker.start()
        code, data = raw_call(broker.address, 'GET', '/runs/early/primary/0')
        self.assertEqual((code, data), (200, early))
        code, view = http_call(broker.address, '/runs/early')
        self.assertEqual((code, view['state']), (200, 'recording'))
        self.assertEqual(view['calibration'], snapshot)

        # Idle baseline after warm-up traffic.
        time.sleep(0.2)
        baseline = broker.rss_kib()

        count = 8_388_608
        code, view = http_call(broker.address, '/runs/big',
                               {'station': 'bench', 'count': count, 'limit': 2})
        self.assertEqual(code, 201, view)

        # 16 MiB per probe in 1 MiB shards; witness deviates by 1 everywhere
        # so the checker takes the slow comparison path on every shard.
        primary = struct.pack('<h', 100) * count
        witness = struct.pack('<h', 101) * count
        shard = 1024 * 1024
        pieces = [(probe, offset)
                  for probe in ('primary', 'witness')
                  for offset in range(0, count * 2, shard)]
        pieces.reverse()  # out-of-order, interleaved probes

        with RssSampler(broker) as rss:
            for probe, offset in pieces:
                data = primary if probe == 'primary' else witness
                code, _ = raw_call(broker.address, 'POST',
                                   f'/runs/big/{probe}/{offset // 2}',
                                   data[offset:offset + shard], timeout=30)
                self.assertEqual(code, 201, (probe, offset))

            # The final decision must be queryable within 8 seconds of the
            # completing fragment.
            start = time.monotonic()
            decided = wait_decided(broker.address, 'big', timeout=8)
            self.assertLess(time.monotonic() - start, 8)
            self.assertEqual(decided['state'], 'released')

            # Delivery streams every primary byte in sample order.
            conn = http.client.HTTPConnection(broker.address, timeout=60)
            conn.request('GET', '/runs/big/delivery')
            response = conn.getresponse()
            self.assertEqual(response.status, 200)
            self.assertEqual(response.getheader('Content-Length'),
                             str(count * 2))
            received = bytearray()
            while True:
                chunk = response.read(1024 * 1024)
                if not chunk:
                    break
                received.extend(chunk)
            conn.close()
            self.assertEqual(bytes(received), primary)

        self.assertLessEqual(rss.peak_kib - baseline, 24 * 1024,
                             f'peak RSS grew {rss.peak_kib - baseline} KiB')


class AcceptanceNarrativeTests(unittest.TestCase):
    """The full cutover scenario with two real broker processes."""

    def test_cutover_pause_restart_qc_and_delivery(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        path = Path(temp.name) / 'cal.sqlite'
        broker_a = BrokerProcess(path).start()
        broker_b = BrokerProcess(path).start()
        self.addCleanup(broker_a.stop)
        self.addCleanup(broker_b.stop)
        addr_a, addr_b = broker_a.address, broker_b.address

        # bench runs calibration v1; batch-one opens before the cutover.
        snap_v1 = install_station_over_ops(addr_a, 'bench', 'cal-v1', [1, 2, 3])
        code, batch1 = http_call(addr_a, '/runs/batch-one',
                                 {'station': 'bench', 'count': 8, 'limit': 5})
        self.assertEqual(code, 201)
        self.assertEqual(batch1['calibration'], snap_v1)

        # Cutover: bench now runs v2; batch-two opens after the cutover.
        snap_v2 = install_station_over_ops(
            addr_b, 'bench', 'cal-v2', [4, 5, 6], tag='2', expected='cal-v1')
        self.assertEqual(http_call(addr_a, '/active/bench')[1], snap_v2)
        code, batch2 = http_call(addr_b, '/runs/batch-two',
                                 {'station': 'bench', 'count': 8, 'limit': 5})
        self.assertEqual(code, 201)
        self.assertEqual(batch2['calibration'], snap_v2)
        # The cutover does not retroactively change batch-one's calibration.
        self.assertEqual(http_call(addr_b, '/runs/batch-one')[1]['calibration'],
                         snap_v1)

        # batch-one: out-of-order shards with different boundaries per
        # probe; the shard holding the later out-of-limit sample (index 7)
        # is confirmed first.  Deviations: index 3 -> 27, index 7 -> 63.
        primary = [0, 1, 2, 3, 4, 5, 6, 7]
        witness = [0, 1, 2, 30, 4, 5, 6, 70]
        self.assertEqual(
            raw_call(addr_a, 'POST', '/runs/batch-one/witness/6',
                     pack(witness[6:]))[0], 201)
        # Pause a primary shard on broker A mid-transfer...
        stalled = pack([1000, 1001, 1002, 1003])  # different bytes for [0,4)
        sock = post_partial(addr_a, '/runs/batch-one/primary/0', 8, stalled[:3])
        self.addCleanup(sock.close)
        time.sleep(0.2)
        # ...broker B confirms the same range first with the real bytes.
        self.assertEqual(
            raw_call(addr_b, 'POST', '/runs/batch-one/primary/0',
                     pack(primary[:4]))[0], 201)
        # Completing the stalled, different shard is a 409.
        sock.sendall(stalled[3:])
        status, _ = read_response(sock)
        self.assertEqual(status, 409)

        # Force-kill broker B; the early-confirmed bytes survive the
        # restart and remain queryable.
        broker_b.kill()
        broker_b.start()
        addr_b = broker_b.address
        code, data = raw_call(addr_b, 'GET', '/runs/batch-one/witness/6')
        self.assertEqual((code, data), (200, pack(witness[6:])))
        code, data = raw_call(addr_b, 'GET', '/runs/batch-one/primary/0')
        self.assertEqual((code, data), (200, pack(primary[:4])))

        # Finish batch-one across both brokers, out of order.
        self.assertEqual(
            raw_call(addr_b, 'POST', '/runs/batch-one/primary/4',
                     pack(primary[4:]))[0], 201)
        self.assertEqual(
            raw_call(addr_a, 'POST', '/runs/batch-one/witness/0',
                     pack(witness[:6]))[0], 201)

        # QC: held at the earliest out-of-limit index, archived under the
        # open-time calibration, delivery refused, shards still queryable.
        view = wait_decided(addr_a, 'batch-one')
        self.assertEqual(view['state'], 'held')
        self.assertEqual(view['first_bad'], 3)
        self.assertEqual(view['calibration'], snap_v1)
        self.assertEqual(
            raw_call(addr_a, 'GET', '/runs/batch-one/delivery')[0], 409)
        code, data = raw_call(addr_a, 'GET', '/runs/batch-one/witness/0')
        self.assertEqual((code, data), (200, pack(witness[:6])))

        # batch-two: readings within the limit on both probes -> released,
        # delivery returns every primary byte in sample order.
        ok_primary = [10, 11, 12, 13, 14, 15, 16, 17]
        ok_witness = [11, 10, 13, 12, 15, 14, 17, 16]
        self.assertEqual(
            raw_call(addr_b, 'POST', '/runs/batch-two/primary/4',
                     pack(ok_primary[4:]))[0], 201)
        self.assertEqual(
            raw_call(addr_b, 'POST', '/runs/batch-two/primary/0',
                     pack(ok_primary[:4]))[0], 201)
        self.assertEqual(
            raw_call(addr_a, 'POST', '/runs/batch-two/witness/0',
                     pack(ok_witness))[0], 201)
        view = wait_decided(addr_b, 'batch-two')
        self.assertEqual(view['state'], 'released')
        code, data = raw_call(addr_b, 'GET', '/runs/batch-two/delivery')
        self.assertEqual((code, data), (200, pack(ok_primary)))


if __name__ == '__main__':
    unittest.main()
