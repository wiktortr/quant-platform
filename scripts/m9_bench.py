"""Loopback benchmark. Keep the receiver running, drain between batches."""
import http.client
import json
import os
import pathlib
import resource
import subprocess
import tempfile
import threading
import time

from m9_smoke import BINS, ROOT, port

INTERVALS = ['1m', '1h', '4h', '5m', '15m', '30m', '12h', '1d', '1w']


def case(directory, instruments, batch, late, k):
    host = port()
    endpoint = f'tcp://127.0.0.1:{port()}'
    env = {key: v for key, v in os.environ.items() if not key.startswith('MARKET_')}
    env.update(MARKET__EVENTS__ZEROMQ__BIND=endpoint,
               MARKET__EVENTS__ZEROMQ__CONNECT=endpoint,
               MARKET__EVENTS__ZEROMQ__MAX_QUEUE_BYTES='268435456',
               MARKET__SERVER__PORT=str(host),
               MARKET__STORAGE__DATA_DIR=str(directory/'data'),
               MARKET__STORAGE__MEMORY_BUDGET_MB='2048',
               MARKET__STORAGE__SHUTDOWN_TIMEOUT='10m',
               MARKET__DATASETS__TRADES__RETENTION__ENABLED='false',
               MARKET__DATASETS__TRADES__COMPRESSION__ENABLED='false',
               MARKET__DATASETS__TRADES__BUFFER__MAX_SIZE_MB='1',
               MARKET__DATASETS__CANDLES__COMPRESSION_DELAY='0s',
               MARKET__DATASETS__TRADES__BUFFER__FLUSH_INTERVAL='1h')
    http = http_client(host)
    received = 0

    def drain():
        nonlocal received
        for line in console.stdout:
            if line.endswith(b'\n'):
                received += 1

    def request(path, body=None):
        http.request('POST' if body else 'GET', path, body, {'Content-Type': 'application/json'})
        resp = http.getresponse()
        data = resp.read()
        if resp.status >= 300:
            raise RuntimeError(data[:500])

    usage = resource.getrusage(resource.RUSAGE_CHILDREN)
    server = subprocess.Popen([BINS/'market-data-server'], env=env, cwd=ROOT, stdout=subprocess.DEVNULL)
    try:
        console = subprocess.Popen([BINS/'market-event-console'], env=env, stdout=subprocess.PIPE)
        try:
            reader = threading.Thread(target=drain, daemon=True)
            reader.start()
            for _ in range(300):
                if server.poll() is not None:
                    raise RuntimeError('startup')
                try:
                    request('/health/ready')
                    break
                except ConnectionRefusedError:
                    http.close()
                    time.sleep(.05)
            ids = [f'019b2a1c-7f10-7000-8000-{i:012x}' for i in range(instruments)]
            for uid in ids:
                meta = dict(uuid=uid, price_scale=2, quantity_scale=0)
                if k:
                    meta['candles'] = dict(mode='derived', intervals=INTERVALS[:k], allowed_lateness='1h')
                request('/api/v1/instruments', json.dumps(meta))
            a = time.time_ns() // 60000000000 * 60000000000
            samples = []
            batches = max(instruments, (8192 + batch - 1)//batch)
            elapsed = 0
            for j in range(batches):
                rows = [dict(exchange_ts=str(a + (n-50 if late and n % 100 == 99 else n)),
                             receive_ts=str(a+10000000000), trade_id=str(n),
                             price=str(10000+n % 97), quantity='1', side='buy')
                        for n in range(j*batch, (j+1)*batch)]
                body = json.dumps(dict(instrument_id=ids[j % instruments], trades=rows))
                start = time.monotonic()
                request('/api/v1/trades', body)
                samples.append((time.monotonic()-start)*1e6)
                expected = (j+1)*batch*(k+1)
                if batch > 1 or j+1 == batches:
                    while received < expected and time.monotonic()-start < 60:
                        time.sleep(.001)
                    assert received == expected, (received, expected)
                elapsed += time.monotonic()-start
            samples.sort()
        finally:
            console.terminate()
            console.wait(timeout=10)
            reader.join(5)
    finally:
        http.close()
        server.terminate()
        server.wait(timeout=610)
    assert server.returncode == 0, server.returncode
    after = resource.getrusage(resource.RUSAGE_CHILDREN)
    files = [p for p in directory.rglob('*') if p.is_file()]
    print(json.dumps(dict(interface='REST', instruments=instruments, batch=batch, late=late,
                          intervals=k, trades=batch*batches, messages=received, samples=batches,
                          trades_s=batch*batches*1e6/sum(samples), drained_s=batch*batches/elapsed,
                          cpu_s=after.ru_utime+after.ru_stime-usage.ru_utime-usage.ru_stime,
                          child_peak_rss=after.ru_maxrss, files=len(files),
                          bytes=sum(p.stat().st_size for p in files),
                          **{f'p{p}_us': samples[(batches-1)*p//100] for p in (50,95,99)})), flush=True)


def http_client(host):
    return http.client.HTTPConnection('127.0.0.1', host, timeout=60)


if __name__ == '__main__':
    import sys
    for count in (1, 100):
        for size in (8192, 1000, 1):
            for delayed in (False, True):
                for intervals in (0, 1, 3, 9):
                    key = (count, size, delayed, intervals)
                    if len(sys.argv) > 1 and any(
                        tuple(row[x] for x in ('instruments', 'batch', 'late', 'intervals')) == key
                        for row in map(json.loads, pathlib.Path(sys.argv[1]).read_text().splitlines())
                    ):
                        continue
                    with tempfile.TemporaryDirectory() as tmp:
                        case(pathlib.Path(tmp), *key)
