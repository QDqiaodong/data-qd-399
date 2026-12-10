import sys
import tempfile
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, contextmanager
from http.server import ThreadingHTTPServer
from pathlib import Path
from threading import Barrier, Thread
from urllib.error import HTTPError, URLError

from releases import Releases
from service import Handler, Worker, request


def ready(address):
    deadline = time.monotonic() + 8
    while True:
        try:
            request(address, '/health')
            return
        except (URLError, TimeoutError):
            if time.monotonic() >= deadline:
                raise
            time.sleep(.05)


def rejected(call):
    try:
        call()
    except HTTPError as problem:
        with problem:
            assert problem.code == 409
    else:
        raise AssertionError('expected review conflict')


def scenario(broker, range_worker, sequence_worker):
    for address in (broker, range_worker, sequence_worker):
        ready(address)

    def submit(name, samples=None):
        return request(broker, '/artifact/' + name, {'samples': [-3, 0, 4] if samples is None else samples})

    held = submit('held')
    rendezvous = Barrier(5, timeout=6)

    def producer(index):
        first = submit(f'item-{index}-0')
        rendezvous.wait()
        return [first] + [submit(f'item-{index}-{n}') for n in range(1, 6)]

    with ThreadPoolExecutor(max_workers=4) as pool:
        workers = [pool.submit(producer, index) for index in range(4)]
        rendezvous.wait()
        assert request(broker, '/policy', {'generation': 0, 'required': ['range', 'sequence']})['generation'] == 1
        receipts = {f'item-{index}-{n}': receipt for index, worker in enumerate(workers)
                    for n, receipt in enumerate(worker.result(timeout=10))}

    assert submit('held') == held and held['required'] == ['range']
    assert request(range_worker, '/assess/held', {})['stage'] == 'released'
    rejected(lambda: request(sequence_worker, '/assess/held', {}))
    receipts['final'] = submit('final')
    assert receipts['final']['required'] == ['range', 'sequence']
    for name, receipt in receipts.items():
        required = ['range'] if receipt['generation'] == 0 else ['range', 'sequence']
        assert receipt['required'] == required
        checked = request(range_worker, '/assess/' + name, {})
        if len(required) == 2:
            assert checked['stage'] == 'pending'
            checked = request(sequence_worker, '/assess/' + name, {})
        assert checked['stage'] == 'released' and set(checked['reviews']) == set(required)
    submit('incorrect', [4, 1, 3])
    assert request(range_worker, '/assess/incorrect', {})['stage'] == 'pending'
    assert request(sequence_worker, '/assess/incorrect', {})['stage'] == 'rejected'
    assert request(broker, '/artifact/incorrect')['reviews'] == {'range': True, 'sequence': False}
    print(f'{len(receipts) + 1} accepted artifacts released under frozen rules; one descending calibration rejected')


@contextmanager
def local(backend):
    with ThreadingHTTPServer(('127.0.0.1', 0), Handler) as server:
        server.backend = backend
        thread = Thread(target=server.serve_forever, kwargs={'poll_interval': .02})
        thread.start()
        try:
            yield f'127.0.0.1:{server.server_port}'
        finally:
            server.shutdown()
            thread.join()


def main(addresses=()):
    if len(addresses) == 3:
        scenario(*addresses)
    elif not addresses:
        with tempfile.TemporaryDirectory() as temp, ExitStack() as stack:
            broker = stack.enter_context(local(Releases(Path(temp) / 'release.sqlite')))
            workers = [stack.enter_context(local(Worker(broker, role))) for role in ('range', 'sequence')]
            scenario(broker, *workers)
    else:
        raise SystemExit('usage: demo.py [BROKER RANGE_WORKER SEQUENCE_WORKER]')


if __name__ == '__main__':
    main(sys.argv[1:])
