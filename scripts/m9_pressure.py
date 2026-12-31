"""Measure admission with a stopped receiver, then verify the queued prefix."""
import json
import os
import pathlib
import subprocess
import tempfile
import time
from urllib.error import HTTPError, URLError
from urllib.request import Request

from m9_smoke import BINS, EXAMPLES, OPENER, ROOT, UID, port


def run(root):
    host = port()
    endpoint = f'tcp://127.0.0.1:{port()}'
    env = {k: v for k, v in os.environ.items() if not k.startswith('MARKET_')}
    env.update(MARKET__EVENTS__ZEROMQ__BIND=endpoint,
               MARKET__EVENTS__ZEROMQ__CONNECT=endpoint,
               MARKET__EVENTS__ZEROMQ__MAX_QUEUE_MESSAGES='8',
               MARKET__SERVER__PORT=str(host),
               MARKET__STORAGE__DATA_DIR=str(root/'data'),
               MARKET__DATASETS__TRADES__RETENTION__ENABLED='false')

    def request(path, data=None, expected=200):
        body = json.dumps(data).encode() if data else None
        req = Request(f'http://127.0.0.1:{host}'+path, body,
                      headers={'Content-Type': 'application/json'})
        try:
            response = OPENER.open(req, timeout=15)
        except HTTPError as exc:
            response = exc
        with response:
            result = json.load(response)
            assert response.status == expected, (response.status, result)
            return result

    server = subprocess.Popen([BINS/'market-data-server'], env=env, cwd=ROOT, stdout=subprocess.DEVNULL)
    try:
        for _ in range(300):
            if server.poll() is not None:
                raise RuntimeError('server failed')
            try:
                request('/health/ready')
                break
            except URLError:
                time.sleep(.05)
        request('/api/v1/instruments', dict(uuid=UID, price_scale=2, quantity_scale=0), 201)
        trade = json.loads((EXAMPLES/'trades.json').read_text())['trades'][0]

        def batch(a, b):
            return dict(instrument_id=UID, trades=[dict(trade, trade_id=str(i)) for i in range(a, b)])

        request('/api/v1/trades', batch(0, 9), 413)
        start = time.monotonic()
        request('/api/v1/trades', batch(0, 8))
        request('/api/v1/trades', batch(8, 9), 429)
        time.sleep(.3)
        output = root/'stdout'
        with output.open('wb') as stream:
            console = subprocess.Popen([BINS/'market-event-console'], env=env, stdout=stream)
            try:
                def wait_lines(n):
                    for _ in range(500):
                        lines = output.read_bytes().splitlines(keepends=True)
                        if len(lines) == n and lines[-1].endswith(b'\n'):
                            return [json.loads(line) for line in lines]
                        time.sleep(.01)
                    raise TimeoutError('console drain')
                wait_lines(8)
                drained = time.monotonic()-start
                request('/api/v1/trades', batch(8, 9))
                events = wait_lines(9)
                assert [e['data']['trade_id'] for e in events] == list(map(str, range(9)))
                assert all(e['event'] == 'trade.accepted' for e in events)
                print(json.dumps(dict(queue_limit=8, accepted=9, rejected_429=1,
                                      rejected_413=1, observed=len(events), first_drain_s=drained)))
            finally:
                console.terminate()
                console.wait(timeout=10)
    finally:
        server.terminate()
        server.wait(timeout=60)


if __name__ == '__main__':
    from m11_fixture import database
    with database(), tempfile.TemporaryDirectory() as directory:
        run(pathlib.Path(directory))
