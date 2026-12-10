"""HTTP endpoints for the calibration broker and independent review workers."""

import argparse
import json
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen

from releases import Conflict, REVIEWERS, Releases
from ops import OpsBroker
from handoff import HANDOFF_BODY_LIMIT, RECEIVE_BODY_LIMIT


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
            if isinstance(routed, tuple):
                result, code = routed
            else:
                result, code = routed, 200
        except KeyError:
            result, code = {'error': 'artifact or endpoint not found'}, 404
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

    def body(self):
        size = int(self.headers.get('Content-Length', '0'))
        if not 1 <= size <= 4096:
            raise ValueError('invalid request size')
        obj = json.loads(self.rfile.read(size))
        if not isinstance(obj, dict):
            raise ValueError('expected request object')
        return obj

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
    args = parser.parse_args()
    backend = OpsBroker(args.target) if args.role == 'broker' else Worker(args.target, args.role)
    with ThreadingHTTPServer((args.bind, args.port), Handler) as server:
        server.backend = backend
        server.serve_forever()


if __name__ == '__main__':
    main()
