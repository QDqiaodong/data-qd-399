"""HTTP endpoints for the calibration broker and independent review workers."""

import argparse
import json
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.error import HTTPError, URLError
from urllib.parse import parse_qs
from urllib.request import Request, urlopen

from releases import Conflict, REVIEWERS
from ops import OpsBroker
from handoff import HANDOFF_BODY_LIMIT, RECEIVE_BODY_LIMIT
from runs import MAX_FRAGMENT_BYTES, MAX_REPAIR_BYTES, Lines, Raw
from runs import Gone as RunGone


def request(address, path, payload=None):
    body = json.dumps(payload).encode() if payload is not None else None
    with urlopen(Request(f'http://{address}{path}', data=body), timeout=4) as response:
        return json.load(response)


class Worker:
    def __init__(self, broker, role):
        self.broker = broker
        self.role = role

    def assess(self, name):
        item = request(self.broker, '/artifact/' + name)
        samples = item['samples']
        if self.role == 'range':
            accepted = all(-100 <= n <= 100 for n in samples)
        else:
            accepted = all(left < right for left, right in zip(samples, samples[1:]))
        return request(self.broker, '/review/' + name, {
            'reviewer': self.role, 'generation': item['generation'], 'accepted': accepted})


class Handler(BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def do_GET(self):
        self.respond()

    def do_POST(self):
        self.respond()

    def respond(self):
        try:
            routed = self.route()
            if isinstance(routed, Raw):
                return self.respond_raw(routed)
            if isinstance(routed, Lines):
                return self.respond_lines(routed)
            if isinstance(routed, tuple):
                result, code = routed
            else:
                result, code = routed, 200
        except KeyError:
            result, code = {'error': 'artifact or endpoint not found'}, 404
        except RunGone as error:
            result, code = {'error': str(error)}, 410
        except Conflict as error:
            result, code = {'error': str(error)}, 409
        except (ValueError, RecursionError) as error:
            result, code = {'error': str(error)}, 400
        except HTTPError as error:
            with error:
                result = json.load(error)
            code = error.code
        except (URLError, TimeoutError):
            result, code = {'error': 'review broker unavailable'}, 503
        raw = json.dumps(result).encode()
        self.send_response(code)
        self.send_header('Content-Type', 'application/json')
        self.send_header('Content-Length', str(len(raw)))
        self.end_headers()
        self.wfile.write(raw)

    def respond_lines(self, lines):
        # The body length is only known while it is produced; close the
        # connection after the last line instead of promising a length.
        self.send_response(lines.code)
        self.send_header('Content-Type', lines.content_type)
        self.send_header('Connection', 'close')
        self.close_connection = True
        self.end_headers()
        chunks = lines.chunks
        if isinstance(chunks, (bytes, bytearray, memoryview)):
            chunks = (chunks,)
        try:
            for chunk in chunks:
                self._write_all(chunk)
        except (BrokenPipeError, ConnectionResetError):
            pass

    def respond_raw(self, raw):
        self.send_response(raw.code)
        self.send_header('Content-Type', 'application/octet-stream')
        self.send_header('Content-Length', str(raw.length))
        self.end_headers()
        chunks = raw.chunks
        if isinstance(chunks, (bytes, bytearray, memoryview)):
            chunks = (chunks,)
        try:
            for chunk in chunks:
                self._write_all(chunk)
        except (BrokenPipeError, ConnectionResetError):
            pass

    def _write_all(self, data):
        # wfile is unbuffered (wbufsize=0), so a single write() may send only
        # part of a large chunk; loop until everything is on the wire.
        view = memoryview(data)
        while len(view):
            sent = self.wfile.write(view)
            if sent is None:
                sent = len(view)
            view = view[sent:]

    def body(self):
        size = int(self.headers.get('Content-Length', '0'))
        if not 1 <= size <= 4096:
            raise ValueError('invalid request size')
        obj = json.loads(self.rfile.read(size))
        if not isinstance(obj, dict):
            raise ValueError('expected request object')
        return obj

    def object_body_allow_empty(self):
        """Like :meth:`body` but an empty body is treated as ``{}``."""
        try:
            size = int(self.headers.get('Content-Length', '0'))
        except (TypeError, ValueError):
            raise ValueError('invalid request size')
        if size < 0 or size > 4096:
            raise ValueError('invalid request size')
        raw = self.rfile.read(size) if size > 0 else b''
        try:
            obj = json.loads(raw.decode('utf-8')) if raw else {}
        except (UnicodeDecodeError, json.JSONDecodeError):
            raise ValueError('invalid JSON request body')
        if not isinstance(obj, dict):
            raise ValueError('expected request object')
        return obj

    def _empty_object_required(self):
        """Relocation requests must carry exactly the empty object ``{}``."""
        try:
            size = int(self.headers.get('Content-Length', '0'))
        except (TypeError, ValueError):
            raise ValueError('invalid request size')
        if size < 0 or size > 4096:
            raise ValueError('invalid request size')
        raw = self.rfile.read(size) if size > 0 else b''
        try:
            obj = json.loads(raw.decode('utf-8')) if raw else {}
        except (UnicodeDecodeError, json.JSONDecodeError):
            raise ValueError('invalid JSON request body')
        if not isinstance(obj, dict) or obj:
            raise ValueError('expected an empty request object')

    def json_object_body(self, limit):
        """Read and parse a JSON object body bounded by ``limit`` bytes."""
        try:
            size = int(self.headers.get('Content-Length', '0'))
        except (TypeError, ValueError):
            raise ValueError('invalid request size')
        if size < 0:
            raise ValueError('invalid request size')
        raw = self.rfile.read(size) if size > 0 else b''
        if len(raw) > limit:
            raise ValueError('request body exceeds the size limit')
        try:
            obj = json.loads(raw.decode('utf-8')) if raw else {}
        except (UnicodeDecodeError, json.JSONDecodeError):
            raise ValueError('invalid JSON request body')
        if not isinstance(obj, dict):
            raise ValueError('expected request object')
        return obj

    def raw_body(self, limit):
        """Read a raw fragment body: non-empty, even-sized, at most ``limit``.

        The body only counts once it has been received in full; a truncated
        transfer confirms nothing.  Both ``Content-Length`` and chunked
        transfer coding are accepted.  Slightly oversize bodies are drained
        before the error response so the client sees a clean 400 instead of
        a reset connection.
        """
        if 'chunked' in self.headers.get('Transfer-Encoding', '').lower():
            return self._chunked_body(limit)
        try:
            size = int(self.headers.get('Content-Length', '0'))
        except (TypeError, ValueError):
            raise ValueError('invalid request size')
        if size == 0 or size > limit or size % 2:
            if 0 < size <= 4 * 1024 * 1024:
                self._drain(size)
            raise ValueError(
                'fragment body must be a non-empty even number of bytes '
                f'up to {limit}')
        raw = self.rfile.read(size)
        if len(raw) != size:
            raise ValueError('truncated request body')
        return raw

    def _drain(self, size):
        remaining = size
        while remaining > 0:
            chunk = self.rfile.read(min(remaining, 65536))
            if not chunk:
                break
            remaining -= len(chunk)

    def _chunked_body(self, limit):
        parts = []
        total = 0
        while True:
            line = self.rfile.readline(65536)
            try:
                size = int(line.split(b';', 1)[0].strip(), 16)
            except ValueError:
                raise ValueError('invalid chunk header')
            if size == 0:
                # Consume optional trailers up to the terminating empty line.
                while True:
                    trailer = self.rfile.readline(65536)
                    if trailer in (b'\r\n', b'\n', b''):
                        break
                break
            data = self.rfile.read(size)
            if len(data) != size:
                raise ValueError('truncated request body')
            self.rfile.read(2)  # CRLF after each chunk
            total += size
            if total <= limit:
                parts.append(data)
            if total > 4 * 1024 * 1024:
                break  # far over the limit; stop without draining further
        if total == 0 or total > limit or total % 2:
            raise ValueError(
                'fragment body must be a non-empty even number of bytes '
                f'up to {limit}')
        return b''.join(parts)

    def _verified_range(self):
        """Parse ``?start=<int>&end=<int>`` for verified delivery."""
        raw_query = (self.path.split('?', 1)[1]
                     if '?' in self.path else '')
        pieces = raw_query.split('&') if raw_query else []
        keys = [piece.split('=', 1)[0] for piece in pieces]
        if sorted(keys) != ['end', 'start']:
            raise ValueError(
                'verified delivery needs integer ?start=<int>&end=<int>')
        query = parse_qs(raw_query)
        try:
            start_text, end_text = query['start'][0], query['end'][0]
            if (not start_text.isdigit() or not end_text.isdigit()):
                raise ValueError
            start, end = int(start_text), int(end_text)
        except (ValueError, KeyError, IndexError):
            raise ValueError(
                'verified delivery needs integer ?start=<int>&end=<int>')
        return start, end

    def route(self):
        if self.command == 'GET' and self.path.split('?', 1)[0] == '/health':
            return {'ready': True}
        backend = self.server.backend
        path = self.path.split('?', 1)[0].split('#', 1)[0]
        _, _, path = path.partition('/')
        resource, _, name = path.partition('/')
        if isinstance(backend, Worker):
            if resource == 'assess' and self.command == 'POST':
                if not name or not name.isascii() or not name.replace('-', '').replace('_', '').isalnum():
                    raise ValueError('invalid artifact identifier')
                return backend.assess(name)
        else:
            if resource == 'ops':
                if self.command == 'POST':
                    return backend.submit_op(name, self.body()), 202
                if self.command == 'GET':
                    return backend.get_op(name)
            if resource == 'active' and self.command == 'GET':
                return backend.active(name)
            if resource == 'handoff':
                if self.command == 'POST':
                    body = self.json_object_body(HANDOFF_BODY_LIMIT)
                    return backend.create_handoff(name, body)
                if self.command == 'GET':
                    return backend.get_handoff(name)
            if resource == 'receive':
                if self.command == 'POST':
                    body = self.json_object_body(RECEIVE_BODY_LIMIT)
                    return backend.receive_package(name, body)
                if self.command == 'GET':
                    return backend.get_receive(name)
            if resource == 'relocate':
                parts = name.split('/')
                if len(parts) == 1:
                    if self.command == 'POST':
                        self._empty_object_required()
                        return backend.prepare_relocation(parts[0]), 202
                    if self.command == 'GET':
                        return backend.get_relocation(parts[0])
                elif len(parts) == 2 and parts[1] == 'commit':
                    if self.command == 'POST':
                        self._empty_object_required()
                        return backend.commit_relocation(parts[0]), 202
                raise KeyError(name)
            if resource == 'retention':
                if self.command == 'POST':
                    return backend.set_retention(name, self.body())
                raise KeyError(name)
            if resource == 'retire':
                if self.command == 'POST':
                    return backend.retire_run(
                        name, self.object_body_allow_empty())
                raise KeyError(name)
            if resource == 'runs':
                parts = name.split('/')
                if len(parts) == 1:
                    if self.command == 'POST':
                        return backend.open_run(parts[0], self.body())
                    if self.command == 'GET':
                        return backend.get_run(parts[0])
                elif len(parts) == 2 and parts[1] == 'delivery':
                    if self.command == 'GET':
                        return backend.deliver_run(parts[0])
                elif len(parts) == 2 and parts[1] == 'verified':
                    if self.command == 'GET':
                        start, end = self._verified_range()
                        return backend.verified_run(parts[0], start, end)
                elif len(parts) == 3:
                    run_id, probe, offset = parts
                    if self.command == 'POST':
                        return backend.post_fragment(
                            run_id, probe, offset, self.raw_body(MAX_FRAGMENT_BYTES))
                    if self.command == 'GET':
                        return backend.get_fragment(run_id, probe, offset)
                elif len(parts) == 4 and parts[1] == 'repair':
                    if self.command == 'POST':
                        return backend.repair_run(
                            parts[0], parts[2], parts[3],
                            self.raw_body(MAX_REPAIR_BYTES))
                raise KeyError(name)
            if resource == 'artifact' and self.command == 'GET':
                return backend.inspect(name)
            if resource == 'artifact' and self.command == 'POST':
                return backend.admit(name, self.body().get('samples'))
            if resource == 'policy' and self.command == 'POST':
                body = self.body()
                return backend.change(body.get('generation'), body.get('required'))
            if resource == 'review' and self.command == 'POST':
                body = self.body()
                return backend.review(name, body.get('reviewer'), body.get('generation'), body.get('accepted'))
        raise KeyError(path)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('role', choices=('broker', *REVIEWERS))
    parser.add_argument('target')
    parser.add_argument('--bind', default='127.0.0.1')
    parser.add_argument('--port', type=int, default=8080)
    parser.add_argument('--calibration-standby', default=None,
                        help='standby calibration library for an online relocation')
    args = parser.parse_args()
    if args.role == 'broker':
        backend = OpsBroker(args.target, args.calibration_standby)
    else:
        backend = Worker(args.target, args.role)
    with ThreadingHTTPServer((args.bind, args.port), Handler) as server:
        server.backend = backend
        server.serve_forever()


if __name__ == '__main__':
    main()
