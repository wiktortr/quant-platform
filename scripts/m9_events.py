"""Measure request-to-console delay, socket counts, reader pressure and clock closure."""
import json
import os
import pathlib
import subprocess
import tempfile
import threading
import time
from urllib.error import HTTPError, URLError
from urllib.request import Request

from m9_smoke import BINS, OPENER, ROOT, UID, port


def stop(child):
    child.terminate()
    _, status, usage = os.wait4(child.pid, 0)
    child.returncode = os.waitstatus_to_exitcode(status)
    return dict(cpu_s=usage.ru_utime + usage.ru_stime, peak_rss=usage.ru_maxrss,
                exit=child.returncode)


def case(root, delay):
    host = port()
    endpoint = f'tcp://127.0.0.1:{port()}'
    env = {k: v for k, v in os.environ.items() if not k.startswith('MARKET_')}
    env.update(MARKET__EVENTS__ZEROMQ__BIND=endpoint,
               MARKET__EVENTS__ZEROMQ__CONNECT=endpoint,
               MARKET__EVENTS__ZEROMQ__MAX_QUEUE_MESSAGES='256',
               MARKET__EVENTS__ZEROMQ__SEND_HWM='8',
               MARKET__EVENTS__ZEROMQ__RECEIVE_HWM='8',
               MARKET__EVENTS__ZEROMQ__SEND_TIMEOUT='10ms',
               MARKET__SERVER__PORT=str(host),
               MARKET__STORAGE__DATA_DIR=str(root/'data'),
               MARKET__DATASETS__TRADES__BUFFER__FLUSH_INTERVAL='1h',
               MARKET__DATASETS__TRADES__RETENTION__ENABLED='false')
    base = f'http://127.0.0.1:{host}'

    def request(path, data=None):
        body = json.dumps(data).encode() if data else None
        req = Request(base + path, body, headers={'Content-Type': 'application/json'})
        with OPENER.open(req, timeout=15) as response:
            return json.load(response)

    seen = []

    def drain():
        for line in console.stdout:
            seen.append((time.monotonic(), json.loads(line)))
            if delay:
                time.sleep(delay)

    server = subprocess.Popen([BINS/'market-data-server'], env=env, cwd=ROOT, stdout=subprocess.DEVNULL)
    try:
        console = subprocess.Popen([BINS/'market-event-console'], env=env, stdout=subprocess.PIPE)
        try:
            reader = threading.Thread(target=drain, daemon=True)
            reader.start()
            for _ in range(300):
                try:
                    request('/health/ready')
                    break
                except URLError:
                    time.sleep(.05)
            meta = dict(uuid=UID, price_scale=2, quantity_scale=0,
                        candles=dict(mode='derived', intervals=['1m'], allowed_lateness='1h'))
            request('/api/v1/instruments', meta)
            minute = 60_000_000_000
            start = time.time_ns() // minute * minute
            starts = []
            rejected = 0
            begin = time.monotonic()
            n = 4096
            for j in range(0, n, 16):
                rows = [dict(trade_id=str(i), exchange_ts=str(start+i), receive_ts=str(start+i),
                             price='100', quantity='1', side='buy') for i in range(j, j+16)]
                while True:
                    before = time.monotonic()
                    try:
                        request('/api/v1/trades', dict(instrument_id=UID, trades=rows))
                        starts.extend([before]*32)
                        break
                    except HTTPError as exc:
                        if exc.code != 429 or time.monotonic()-begin > 60:
                            raise
                        rejected += 1
                        time.sleep(.005)
            admission = time.monotonic()-begin
            while len(seen) < 2*n and time.monotonic()-begin < 60:
                time.sleep(.01)
            assert len(seen) == 2*n
            duration = seen[-1][0]-begin
            for i, (_, event) in enumerate(seen):
                if i % 2:
                    assert event['event'] == 'candle.aggregated' and event['data']['volume'] == str(i//2+1)
                else:
                    assert event['event'] == 'trade.accepted' and event['data']['trade_id'] == str(i//2)
            lag = sorted((t-s)*1e3 for (t, _), s in zip(seen, starts))
            with OPENER.open(base+'/metrics', timeout=10) as response:
                metrics = {k: int(v) for k, v in (line.split() for line in response.read().decode().splitlines()
                                                   if line.startswith('mdse_events_'))}
            for kind in ['trade.accepted', 'candle.aggregated']:
                for stage in ['accepted', 'sent']:
                    assert metrics[f'mdse_events_{stage}_total{{event="{kind}"}}'] == n
            result = dict(reader_sleep_s=delay, trades_s=n/admission, messages_s=len(seen)/duration,
                          bytes_s=metrics['mdse_events_sent_bytes_total']/duration, observed=len(seen),
                          backpressure=rejected, metrics=metrics,
                          **{f'p{p}_ms': lag[(len(lag)-1)*p//100] for p in (50, 95, 99)})
            # End the previous minute plus an integer lateness about three seconds from now.
            now = time.time_ns()
            end = now // minute * minute
            uid = UID[:-1]+'d'
            meta['uuid'] = uid
            meta['candles']['allowed_lateness'] = f'{(now-end)//10**9+4}s'
            request('/api/v1/instruments', meta)
            request('/api/v1/trades', dict(instrument_id=uid, trades=[
                dict(rows[0], exchange_ts=str(end-1), receive_ts=str(now))]))
            until = time.monotonic()+12
            while len(seen) < 2*n+3 and time.monotonic() < until:
                time.sleep(.01)
            assert [v['data']['state'] for _, v in seen[2*n+1:]] == ['open', 'closed']
            stats = request(f'/api/v1/storage/candles/{uid}/stats?interval=1m&source=derived')
            result['clock_lag_ns'] = int(stats['close_lag_ns'])
        finally:
            result_console = stop(console)
            reader.join(5)
    finally:
        result_server = stop(server)
    assert result_server['exit'] == 0
    print(json.dumps(dict(result, console=result_console, server=result_server)), flush=True)


if __name__ == '__main__':
    for pause in (0, .0007):
        with tempfile.TemporaryDirectory() as tmp:
            case(pathlib.Path(tmp), pause)
