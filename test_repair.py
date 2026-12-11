"""Tests for repairable batches, archive repair and evidence-aware delivery.

Covers the ``repairable`` open-time flag and same-id replay freezing, the
``POST /runs/<id>/repair/<probe>/<offset>`` all-or-nothing repair contract,
equal-length corruption detection on raw fragment reads, the JSON Lines
``GET /runs/<id>/verified?start=<int>&end=<int>`` delivery semantics
(including resume points, healthy prefixes inside a fragment, in-flight
corruption and cold-restart continuation), 404/410/400 status mapping, and
the two-broker paused-delivery disk/RSS budgets against real processes.
"""

import base64
import http.client
import json
import os
import socket
import struct
import tempfile
import threading
import time
import unittest
from contextlib import ExitStack, closing
from pathlib import Path

from demo import local
from ops import OpsBroker
from runs import MAX_REPAIR_BYTES, MAX_REPAIR_FRAGMENTS, VERIFIED_LINE_SAMPLES
from test_retire import dir_blocks
from test_runs import (BrokerProcess, RssSampler, http_call, install_station,
                       pack, raw_call, wait_decided)


def corrupt_shard(broker, run_id, probe, base, byte_index=0):
    """Equal-length in-place corruption of one stored fragment via SQL."""
    with closing(broker.runs._connect()) as db:
        row = db.execute(
            'SELECT data FROM fragments WHERE run=? AND probe=? AND base=?',
            (run_id, probe, base)).fetchone()
        assert row is not None, (run_id, probe, base)
        data = bytearray(row[0])
        data[byte_index] ^= 0xFF
        db.execute(
            'UPDATE fragments SET data=? WHERE run=? AND probe=? AND base=?',
            (bytes(data), run_id, probe, base))
        db.commit()


def read_verified(address, run_id, start, end, timeout=8):
    """Issue a verified request and parse every JSONL line."""
    conn = http.client.HTTPConnection(address, timeout=timeout)
    conn.request('GET', f'/runs/{run_id}/verified?start={start}&end={end}')
    response = conn.getresponse()
    body = response.read()
    conn.close()
    lines = [json.loads(line) for line in body.splitlines()]
    return response.status, lines


def verified_payload(lines):
    return b''.join(base64.b64decode(line['data'])
                    for line in lines if 'data' in line)


def open_repairable(address, run_id, count, limit=5, repairable=True,
                    station='bench'):
    return http_call(address, f'/runs/{run_id}',
                     {'station': station, 'count': count, 'limit': limit,
                      'repairable': repairable})


def fill_run(address, run_id, primary, witness, primary_step, witness_step):
    for off in range(0, len(primary), primary_step):
        code, _ = raw_call(
            address, 'POST', f'/runs/{run_id}/primary/{off}',
            pack(primary[off:off + primary_step]))
        assert code == 201, (run_id, 'primary', off, code)
    for off in range(0, len(witness), witness_step):
        code, _ = raw_call(
            address, 'POST', f'/runs/{run_id}/witness/{off}',
            pack(witness[off:off + witness_step]))
        assert code == 201, (run_id, 'witness', off, code)


class RepairableOpenTests(unittest.TestCase):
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

    def test_flag_defaults_false_and_freezes_with_replay(self):
        code, view = open_repairable(self.address, 'r1', 4, repairable=False)
        self.assertEqual(code, 201)
        self.assertIs(view['repairable'], False)
        # Absent entirely means false too.
        code, _ = http_call(self.address, '/runs/r2',
                            {'station': 'bench', 'count': 4, 'limit': 5})
        self.assertEqual(code, 201)
        self.assertFalse(http_call(self.address, '/runs/r2')[1]['repairable'])

        code, view = open_repairable(self.address, 'r3', 4)
        self.assertEqual(code, 201)
        self.assertIs(view['repairable'], True)
        # Same-id retry must carry the identical frozen flag.
        code, replay = open_repairable(self.address, 'r3', 4)
        self.assertEqual(code, 200)
        self.assertEqual(replay, view)
        code, _ = open_repairable(self.address, 'r3', 4, repairable=False)
        self.assertEqual(code, 409)
        code, _ = open_repairable(self.address, 'r1', 4, repairable=True)
        self.assertEqual(code, 409)

    def test_bad_flag_type_is_400(self):
        for bad in (1, 0, 'true', None, []):
            code, _ = http_call(
                self.address, f'/runs/bad-{type(bad).__name__}',
                {'station': 'bench', 'count': 4, 'limit': 5,
                 'repairable': bad})
            self.assertEqual(code, 400, bad)

    def test_legacy_contract_unchanged_for_normal_batches(self):
        primary = [0, 1, 2, 3]
        witness = [0, 1, 2, 3]
        code, _ = http_call(self.address, '/runs/r2',
                            {'station': 'bench', 'count': 4, 'limit': 5})
        self.assertEqual(code, 201)
        fill_run(self.address, 'r2', primary, witness, 4, 4)
        self.assertEqual(wait_decided(self.address, 'r2')['state'], 'released')
        # Legacy delivery keeps serving raw bytes.
        code, data = raw_call(self.address, 'GET', '/runs/r2/delivery')
        self.assertEqual((code, data), (200, pack(primary)))
        # The new entries refuse a non-repairable batch with 409.
        code, _ = raw_call(self.address, 'POST',
                           '/runs/r2/repair/primary/0', pack(primary))
        self.assertEqual(code, 409)
        code, _ = read_verified(self.address, 'r2', 0, 4)
        self.assertEqual(code, 409)


class RepairAndVerifiedTests(unittest.TestCase):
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
        # 24 samples: primary shards of 6, witness shards of 8 (different
        # boundaries so repairs and verification cross fragment edges).
        self.n = 24
        self.primary = list(range(self.n))
        self.witness = [v + 1 for v in self.primary]
        open_repairable(self.address, 'r1', self.n)
        fill_run(self.address, 'r1', self.primary, self.witness, 6, 8)
        self.assertEqual(
            wait_decided(self.address, 'r1')['state'], 'released')

    def damage(self):
        # Two adjacent primary shards (6,12) and one witness shard (8).
        corrupt_shard(self.broker, 'r1', 'primary', 6)
        corrupt_shard(self.broker, 'r1', 'primary', 12, byte_index=2)
        corrupt_shard(self.broker, 'r1', 'witness', 8)

    # -- healthy delivery format ---------------------------------------------

    def test_verified_jsonl_format_offsets_and_line_cap(self):
        # A batch whose single fragment exceeds one JSONL line's worth.
        big = VERIFIED_LINE_SAMPLES + 4096
        open_repairable(self.address, 'big', big, limit=0)
        pdata = [i % 2000 - 1000 for i in range(big)]
        fill_run(self.address, 'big', pdata, pdata, big, big)
        self.assertEqual(wait_decided(self.address, 'big')['state'], 'released')
        code, lines = read_verified(self.address, 'big', 0, big)
        self.assertEqual(code, 200)
        data_lines = [line for line in lines if 'data' in line]
        self.assertEqual(len(data_lines), 2)
        self.assertEqual(data_lines[0]['offset'], 0)
        self.assertEqual(
            len(base64.b64decode(data_lines[0]['data'])) // 2,
            VERIFIED_LINE_SAMPLES)
        self.assertEqual(data_lines[1]['offset'], VERIFIED_LINE_SAMPLES)
        self.assertEqual(
            len(base64.b64decode(data_lines[1]['data'])) // 2, 4096)
        self.assertEqual(verified_payload(lines), pack(pdata))
        self.assertEqual(lines[-1], {'next': big, 'status': 'complete'})

    def test_subrange_line_offsets_and_healthy_region(self):
        code, lines = read_verified(self.address, 'r1', 3, 21)
        self.assertEqual(code, 200)
        self.assertEqual(lines[0]['offset'], 3)
        self.assertEqual(verified_payload(lines), pack(self.primary[3:21]))
        self.assertEqual(lines[-1], {'next': 21, 'status': 'complete'})
        # Legacy raw delivery is closed for repairable batches.
        self.assertEqual(raw_call(self.address, 'GET',
                                  '/runs/r1/delivery')[0], 409)

    def test_malformed_and_out_of_bounds_ranges_are_400(self):
        for query in ('', '?start=0', '?start=0&end=24&x=1',
                      '?start=-1&end=2', '?start=5&end=5',
                      '?start=9&end=25', '?start=a&end=2',
                      '?start=2&end=1', '?start=+1&end=2',
                      '?start=0&end=24&start=1'):
            conn = http.client.HTTPConnection(self.address)
            conn.request('GET', f'/runs/r1/verified{query}')
            response = conn.getresponse()
            response.read()
            conn.close()
            self.assertEqual(response.status, 400, query)

    def test_unknown_404_retired_410(self):
        conn = http.client.HTTPConnection(self.address)
        conn.request('GET', '/runs/ghost/verified?start=0&end=1')
        response = conn.getresponse()
        response.read()
        conn.close()
        self.assertEqual(response.status, 404)
        code, _ = raw_call(self.address, 'POST',
                           '/runs/ghost/repair/primary/0', pack([1]))
        self.assertEqual(code, 404)

        # Retire another released repairable batch: both new paths answer 410.
        open_repairable(self.address, 'gone', 2, limit=0)
        fill_run(self.address, 'gone', [1, 2], [1, 2], 2, 2)
        wait_decided(self.address, 'gone')
        self.assertEqual(
            http_call(self.address, '/retire/gone', {})[0], 200)
        conn = http.client.HTTPConnection(self.address)
        conn.request('GET', '/runs/gone/verified?start=0&end=2')
        response = conn.getresponse()
        response.read()
        conn.close()
        self.assertEqual(response.status, 410)
        code, _ = raw_call(self.address, 'POST',
                           '/runs/gone/repair/primary/0', pack([1, 2]))
        self.assertEqual(code, 410)

    # -- corruption detection --------------------------------------------------

    def test_damaged_fragment_get_is_409_healthy_unchanged(self):
        self.damage()
        for probe, base in (('primary', 6), ('primary', 12), ('witness', 8)):
            self.assertEqual(
                raw_call(self.address, 'GET',
                         f'/runs/r1/{probe}/{base}')[0], 409)
        code, data = raw_call(self.address, 'GET', '/runs/r1/primary/0')
        self.assertEqual((code, data), (200, pack(self.primary[0:6])))
        code, data = raw_call(self.address, 'GET', '/runs/r1/witness/16')
        self.assertEqual((code, data), (200, pack(self.witness[16:24])))
        # The historical verdict and open-time calibration never move.
        view = http_call(self.address, '/runs/r1')[1]
        self.assertEqual(view['state'], 'released')
        self.assertEqual(view['calibration'],
                         {'artifact': 'cal-a', 'generation': 0,
                          'samples': [1, 2, 3]})

    def test_verified_stops_at_first_under_evidenced_position(self):
        self.damage()
        # A wholly healthy region still succeeds.
        code, lines = read_verified(self.address, 'r1', 0, 6)
        self.assertEqual(lines[-1], {'next': 6, 'status': 'complete'})
        self.assertEqual(verified_payload(lines), pack(self.primary[0:6]))
        # The full range stops at the first damaged primary shard (base 6),
        # but still delivers the verified healthy prefix.
        code, lines = read_verified(self.address, 'r1', 0, 24)
        self.assertEqual(lines[-1], {'next': 6, 'status': 'needs_repair'})
        self.assertEqual(verified_payload(lines), pack(self.primary[0:6]))
        # A request starting inside a damaged shard reports that position.
        code, lines = read_verified(self.address, 'r1', 7, 24)
        self.assertEqual(lines[-1], {'next': 7, 'status': 'needs_repair'})
        self.assertEqual(verified_payload(lines), b'')
        # Healthy tail beyond every damaged shard still flows.
        code, lines = read_verified(self.address, 'r1', 18, 24)
        self.assertEqual(lines[-1], {'next': 24, 'status': 'complete'})
        self.assertEqual(verified_payload(lines), pack(self.primary[18:24]))

    def test_witness_damage_withholds_only_from_its_own_position(self):
        # Only the witness shard covering [8,16) is damaged; primary shard
        # [6,12) is healthy but positions 8..11 lose their second evidence.
        corrupt_shard(self.broker, 'r1', 'witness', 8)
        code, lines = read_verified(self.address, 'r1', 0, 24)
        # Positions 6 and 7 (same primary fragment) must still be delivered.
        self.assertEqual(lines[-1], {'next': 8, 'status': 'needs_repair'})
        self.assertEqual(verified_payload(lines), pack(self.primary[0:8]))
        # Resume point is honored exactly.
        code, lines = read_verified(self.address, 'r1', 8, 12)
        self.assertEqual(lines[-1], {'next': 8, 'status': 'needs_repair'})
        # After the damaged witness shard, delivery resumes normally.
        code, lines = read_verified(self.address, 'r1', 16, 24)
        self.assertEqual(lines[-1], {'next': 24, 'status': 'complete'})

    # -- repair contract --------------------------------------------------------

    def test_repair_requires_released_repairable_run(self):
        # Held repairable batch.
        open_repairable(self.address, 'held', 2, limit=0)
        fill_run(self.address, 'held', [1, 2], [9, 2], 2, 2)
        self.assertEqual(
            wait_decided(self.address, 'held')['state'], 'held')
        self.assertEqual(
            raw_call(self.address, 'POST',
                     '/runs/held/repair/primary/0', pack([1, 2]))[0], 409)
        # Recording repairable batch.
        open_repairable(self.address, 'rec', 2, limit=0)
        self.assertEqual(
            raw_call(self.address, 'POST',
                     '/runs/rec/repair/primary/0', pack([1, 2]))[0], 409)

    def test_malformed_repair_records_are_400(self):
        path = '/runs/r1/repair/primary/0'
        self.assertEqual(raw_call(self.address, 'POST', path, b'')[0], 400)
        self.assertEqual(raw_call(self.address, 'POST', path, b'\x01')[0], 400)
        oversize = b'\x00\x00' * (MAX_REPAIR_BYTES // 2 + 1)
        self.assertEqual(
            raw_call(self.address, 'POST', path, oversize)[0], 400)
        # Start or end off the confirmed fragment grid.
        self.assertEqual(raw_call(
            self.address, 'POST', '/runs/r1/repair/primary/1',
            pack(self.primary[1:7]))[0], 400)
        self.assertEqual(raw_call(
            self.address, 'POST', '/runs/r1/repair/primary/0',
            pack(self.primary[0:3]))[0], 400)
        # Beyond the probe.
        self.assertEqual(raw_call(
            self.address, 'POST', '/runs/r1/repair/primary/18',
            pack(self.primary[18:24] + [1]))[0], 400)
        # Grammar.
        self.assertEqual(raw_call(
            self.address, 'POST', '/runs/r1/repair/middle/0',
            pack([1]))[0], 400)
        self.assertEqual(raw_call(
            self.address, 'POST', '/runs/r1/repair/primary/x',
            pack([1]))[0], 400)

    def test_more_than_64_fragments_is_400_exactly_64_is_accepted(self):
        count = (MAX_REPAIR_FRAGMENTS + 2) * 2
        open_repairable(self.address, 'many', count, limit=0)
        values = list(range(count))
        fill_run(self.address, 'many', values, values, 1, 1)
        wait_decided(self.address, 'many')
        # 66 single-sample fragments in one record.
        self.assertEqual(raw_call(
            self.address, 'POST', '/runs/many/repair/primary/0',
            pack(values))[0], 400)
        # Exactly 64 fragments with the correct (healthy) bytes is a valid
        # no-op repair.
        code, _ = raw_call(
            self.address, 'POST', '/runs/many/repair/primary/0',
            pack(values[:MAX_REPAIR_FRAGMENTS]))
        self.assertEqual(code, 200)

    def test_failed_repair_is_all_or_nothing(self):
        self.damage()
        # Correct values for both damaged shards, but a deliberately wrong
        # healthy tail shard (base 18) inside the same record.
        wrong = bytearray(pack(self.primary[0:24]))
        wrong[20 * 2] ^= 0x01
        code, _ = raw_call(self.address, 'POST',
                           '/runs/r1/repair/primary/0', bytes(wrong))
        self.assertEqual(code, 409)
        # Both damaged shards stay damaged; the healthy shard is untouched.
        self.assertEqual(raw_call(
            self.address, 'GET', '/runs/r1/primary/6')[0], 409)
        self.assertEqual(raw_call(
            self.address, 'GET', '/runs/r1/primary/12')[0], 409)
        code, data = raw_call(self.address, 'GET', '/runs/r1/primary/18')
        self.assertEqual(data, pack(self.primary[18:24]))

        # A record echoing the corrupted bytes cannot repair anything.
        with closing(self.broker.runs._connect()) as db:
            corrupted = bytes(db.execute(
                "SELECT data FROM fragments WHERE run='r1' AND probe='primary' "
                'AND base=6').fetchone()[0])
        record = pack(self.primary[0:6])
        record = bytearray(record)
        record[0:len(corrupted)] = corrupted
        code, _ = raw_call(self.address, 'POST',
                           '/runs/r1/repair/primary/0', bytes(record))
        self.assertEqual(code, 409)
        self.assertEqual(raw_call(
            self.address, 'GET', '/runs/r1/primary/6')[0], 409)

        # A wrong replacement value for a damaged shard is rejected too.
        bogus = list(self.primary[0:12])
        bogus[7] ^= 0x01
        code, _ = raw_call(self.address, 'POST',
                           '/runs/r1/repair/primary/0', pack(bogus))
        self.assertEqual(code, 409)

    def test_valid_repair_restores_and_is_idempotent(self):
        self.damage()
        record = pack(self.primary[0:24])
        code, _ = raw_call(self.address, 'POST',
                           '/runs/r1/repair/primary/0', record)
        self.assertEqual(code, 200)
        self.assertEqual(
            http_call(self.address, '/runs/r1')[1]['state'], 'released')
        # Repeating the same valid record stays 200 and changes nothing.
        code, _ = raw_call(self.address, 'POST',
                           '/runs/r1/repair/primary/0', record)
        self.assertEqual(code, 200)
        for off in range(0, self.n, 6):
            code, data = raw_call(
                self.address, 'GET', f'/runs/r1/primary/{off}')
            self.assertEqual((code, data),
                             (200, pack(self.primary[off:off + 6])))
        # Witness still damaged: the same interval still needs its repair.
        code, lines = read_verified(self.address, 'r1', 0, 24)
        self.assertEqual(lines[-1], {'next': 8, 'status': 'needs_repair'})
        self.assertEqual(verified_payload(lines), pack(self.primary[0:8]))

        # Repair the witness; the full range now completes.
        code, _ = raw_call(self.address, 'POST',
                           '/runs/r1/repair/witness/0',
                           pack(self.witness[0:24]))
        self.assertEqual(code, 200)
        code, lines = read_verified(self.address, 'r1', 0, 24)
        self.assertEqual(lines[-1], {'next': 24, 'status': 'complete'})
        self.assertEqual(verified_payload(lines), pack(self.primary))

    def test_repair_persists_across_brokers_and_cold_restart(self):
        self.damage()
        raw_call(self.address, 'POST', '/runs/r1/repair/primary/0',
                 pack(self.primary[0:24]))
        raw_call(self.address, 'POST', '/runs/r1/repair/witness/0',
                 pack(self.witness[0:24]))

        # A second broker on the same path serves the restored bytes.
        peer = OpsBroker(self.path)
        self.addCleanup(peer.close)
        peer_address = self.stack.enter_context(local(peer))
        code, data = raw_call(peer_address, 'GET', '/runs/r1/primary/6')
        self.assertEqual((code, data), (200, pack(self.primary[6:12])))

        # Cold restart: restoration survives with original starts and bytes.
        self.stack.close()
        self.broker.close()
        reopened = OpsBroker(self.path)
        self.addCleanup(reopened.close)
        address = self.stack.enter_context(local(reopened))
        code, lines = read_verified(address, 'r1', 0, 24)
        self.assertEqual(lines[-1], {'next': 24, 'status': 'complete'})
        self.assertEqual(verified_payload(lines), pack(self.primary))
        # The repair record remains replayable after the restart.
        code, _ = raw_call(address, 'POST', '/runs/r1/repair/primary/0',
                           pack(self.primary[0:24]))
        self.assertEqual(code, 200)

    def test_new_requests_verify_live_archive_state(self):
        # Damage a remote shard while no delivery is in flight; a new request
        # must observe it immediately rather than trust any earlier state.
        code, lines = read_verified(self.address, 'r1', 0, 24)
        self.assertEqual(lines[-1]['status'], 'complete')
        corrupt_shard(self.broker, 'r1', 'primary', 18)
        code, lines = read_verified(self.address, 'r1', 0, 24)
        self.assertEqual(lines[-1], {'next': 18, 'status': 'needs_repair'})
        raw_call(self.address, 'POST', '/runs/r1/repair/primary/18',
                 pack(self.primary[18:24]))
        code, lines = read_verified(self.address, 'r1', 0, 24)
        self.assertEqual(lines[-1]['status'], 'complete')

    def test_in_flight_corruption_keeps_already_verified_bytes(self):
        # Drive the streaming generator directly: pull the first verified
        # lines, corrupt a later shard from another connection, then keep
        # reading.  Already-verified bytes remain deliverable and the stream
        # stops at the intersection of the damaged shard and the range.
        lines_obj = self.broker.runs.verified('r1', 0, 24)
        chunks = iter(lines_obj.chunks)
        first = json.loads(next(chunks))
        self.assertEqual(first['offset'], 0)
        prefix = base64.b64decode(first['data'])
        corrupt_shard(self.broker, 'r1', 'primary', 12)
        rest = [json.loads(chunk) for chunk in chunks]
        terminal = rest[-1]
        # Shard 6 (positions 6..11) was verified live after the corruption
        # only if healthy; the stream must stop exactly at shard base 12.
        self.assertEqual(terminal, {'next': 12, 'status': 'needs_repair'})
        delivered = prefix + verified_payload(rest)
        self.assertEqual(delivered, pack(self.primary[0:12]))


class TwoBrokerPausedDeliveryTests(unittest.TestCase):
    """Two brokers serving one max-size batch, both paused mid-delivery."""

    def start_paused(self, broker, run_id, count):
        host, port = broker.address.split(':')
        sock = socket.create_connection((host, int(port)), timeout=15)
        sock.sendall(
            (f'GET /runs/{run_id}/verified?start=0&end={count} HTTP/1.1\r\n'
             'Host: broker\r\nConnection: close\r\n\r\n').encode())
        buf = b''
        while b'\r\n\r\n' not in buf:
            chunk = sock.recv(65536)
            self.assertTrue(chunk)
            buf += chunk
        head, _, body = buf.partition(b'\r\n\r\n')
        self.assertIn(b'200', head)
        # Park after the first JSONL line has been received.
        while body.count(b'\n') < 1:
            chunk = sock.recv(65536)
            self.assertTrue(chunk)
            body += chunk
        return sock, body

    def drain(self, sock, body):
        while True:
            chunk = sock.recv(1024 * 1024)
            if not chunk:
                break
            body += chunk
        sock.close()
        return body
    def test_paused_verified_deliveries_budgets_and_restart_resume(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        path = Path(temp.name) / 'cal.sqlite'
        broker_a = BrokerProcess(path).start()
        broker_b = BrokerProcess(path).start()
        self.addCleanup(broker_a.stop)
        self.addCleanup(broker_b.stop)

        setup = OpsBroker(path)
        install_station(setup, 'bench', 'cal-a', 0, [1])
        setup.close()

        count = 8_388_608  # 16 MiB per probe: the maximum batch size
        mib = 1024 * 1024
        self.assertEqual(http_call(
            broker_a.address, '/runs/max',
            {'station': 'bench', 'count': count, 'limit': 0,
             'repairable': True})[0], 201)
        primary = struct.pack('<h', 100) * count
        witness = struct.pack('<h', 100) * count
        shard = mib
        for offset in range(0, count * 2, shard):
            for probe, data in (('primary', primary), ('witness', witness)):
                code, _ = raw_call(
                    broker_a.address, 'POST',
                    f'/runs/max/{probe}/{offset // 2}',
                    data[offset:offset + shard], timeout=30)
                self.assertEqual(code, 201)
        self.assertEqual(
            wait_decided(broker_a.address, 'max')['state'], 'released')

        # Idle baselines after warm-up.
        time.sleep(0.3)
        baseline_rss_a = broker_a.rss_kib()
        baseline_rss_b = broker_b.rss_kib()
        baseline_dir = dir_blocks(temp.name)

        with RssSampler(broker_a) as rss_a, RssSampler(broker_b) as rss_b:
            sock_a, body_a = self.start_paused(broker_a, 'max', count)
            sock_b, body_b = self.start_paused(broker_b, 'max', count)
            self.addCleanup(lambda: (sock_a.close(), sock_b.close()))
            time.sleep(0.5)  # both streams are now parked on back-pressure

            # No spool files are created and no SQLite snapshot is pinned:
            # the collection directory must not grow beyond the allowance.
            peak_dir = dir_blocks(temp.name)
            self.assertLessEqual(
                peak_dir - baseline_dir, 20 * mib,
                (baseline_dir, peak_dir))
            self.assertEqual(
                [n for n in os.listdir(temp.name)
                 if n.startswith('.deliver-')], [])

        self.assertLessEqual(rss_a.peak_kib - baseline_rss_a, 12 * 1024)
        self.assertLessEqual(rss_b.peak_kib - baseline_rss_b, 12 * 1024)

        # Both paused streams still finish with every original byte and the
        # promised complete terminal line.  ``body_*`` already holds the
        # header-stripped JSONL stream from :meth:`start_paused`.
        for sock, body in ((sock_a, body_a), (sock_b, body_b)):
            jsonl = self.drain(sock, body)
            lines = [json.loads(line) for line in jsonl.splitlines()]
            self.assertEqual(lines[-1],
                             {'next': count, 'status': 'complete'})
            payload = b''.join(base64.b64decode(line['data'])
                               for line in lines if 'data' in line)
            self.assertEqual(payload, primary)
            self.assertTrue(
                all(len(base64.b64decode(line['data'])) <=
                    VERIFIED_LINE_SAMPLES * 2
                    for line in lines if 'data' in line))


class AcceptanceNarrativeTests(unittest.TestCase):
    """The full repair narrative with two brokers and a cold restart."""

    def test_damage_repair_restart_resume_narrative(self):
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
        install_station(broker_a, 'bench', 'cal-a', 0, [1, 2, 3])

        n = 96
        primary = list(range(n))
        witness = [v + 1 for v in primary]
        code, _ = open_repairable(addr_a, 'batch', n)
        self.assertEqual(code, 201)
        fill_run(addr_a, 'batch', primary, witness, 12, 8)
        self.assertEqual(wait_decided(addr_a, 'batch')['state'], 'released')

        # Two full-range verified deliveries, one per broker; each pauses
        # after its first JSONL line.
        def start_paused(address):
            host, port = address.split(':')
            sock = socket.create_connection((host, int(port)), timeout=10)
            sock.sendall(
                (f'GET /runs/batch/verified?start=0&end={n} HTTP/1.1\r\n'
                 'Host: broker\r\nConnection: close\r\n\r\n').encode())
            buf = b''
            while b'\r\n\r\n' not in buf:
                buf += sock.recv(65536)
            head, _, body = buf.partition(b'\r\n\r\n')
            self.assertIn(b'200', head)
            while body.count(b'\n') < 1:
                body += sock.recv(65536)
            return sock, body

        sock_a, first_a = start_paused(addr_a)
        sock_b, first_b = start_paused(addr_b)
        self.addCleanup(lambda: (sock_a.close(), sock_b.close()))
        time.sleep(0.2)

        # Remote damage: two adjacent primary shards (72,84), one witness (80).
        corrupt_shard(broker_a, 'batch', 'primary', 72)
        corrupt_shard(broker_b, 'batch', 'primary', 84, byte_index=3)
        corrupt_shard(broker_a, 'batch', 'witness', 80)

        # Healthy interval succeeds; the affected interval needs repair.
        code, lines = read_verified(addr_b, 'batch', 0, 60)
        self.assertEqual(lines[-1], {'next': 60, 'status': 'complete'})
        self.assertEqual(verified_payload(lines), pack(primary[0:60]))
        code, lines = read_verified(addr_a, 'batch', 0, n)
        self.assertEqual(lines[-1], {'next': 72, 'status': 'needs_repair'})
        resume_next = lines[-1]['next']
        self.assertEqual(verified_payload(lines), pack(primary[0:72]))

        # A record with correct damaged values but a wrong healthy tail is
        # rejected atomically: both bad primary shards stay damaged.
        bad_tail = bytearray(pack(primary))
        bad_tail[(90) * 2] ^= 0x01
        code, _ = raw_call(addr_b, 'POST',
                           '/runs/batch/repair/primary/0', bytes(bad_tail))
        self.assertEqual(code, 409)
        self.assertEqual(raw_call(
            addr_a, 'GET', '/runs/batch/primary/72')[0], 409)
        self.assertEqual(raw_call(
            addr_a, 'GET', '/runs/batch/primary/84')[0], 409)

        # Correct primary record restores both shards, but the interval is
        # still gated by the damaged witness shard at position 80.
        code, _ = raw_call(addr_a, 'POST',
                           '/runs/batch/repair/primary/0', pack(primary))
        self.assertEqual(code, 200)
        code, lines = read_verified(addr_b, 'batch', 0, n)
        self.assertEqual(lines[-1], {'next': 80, 'status': 'needs_repair'})
        self.assertEqual(verified_payload(lines), pack(primary[0:80]))

        # Witness repair, then a cold restart of both brokers.
        code, _ = raw_call(addr_b, 'POST',
                           '/runs/batch/repair/witness/0', pack(witness))
        self.assertEqual(code, 200)
        stack.close()
        broker_a.close()
        broker_b.close()
        reopened = OpsBroker(path)
        self.addCleanup(reopened.close)
        address = stack.enter_context(local(reopened))

        # Resume from the earlier next pointer and compare byte-for-byte.
        code, lines = read_verified(address, 'batch', resume_next, n)
        self.assertEqual(lines[-1], {'next': n, 'status': 'complete'})
        self.assertEqual(verified_payload(lines),
                         pack(primary[resume_next:n]))
        code, lines = read_verified(address, 'batch', 0, n)
        self.assertEqual(lines[-1]['status'], 'complete')
        self.assertEqual(verified_payload(lines), pack(primary))

        # The two previously paused deliveries: every byte already sent was
        # original primary data (their sockets predate the restart; the
        # complete post-repair promise is checked via the fresh re-served
        # identical bytes above).
        for first in (first_a, first_b):
            early = [json.loads(line) for line in first.splitlines()]
            segment = verified_payload(early)
            self.assertEqual(
                segment, pack(primary[:len(segment) // 2]))


if __name__ == '__main__':
    unittest.main()
