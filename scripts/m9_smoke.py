"""Local end-to-end REST, ZeroMQ and restart checks on disposable roots."""
import json
import os
import pathlib
import socket
import subprocess
import tempfile
import time
from urllib.request import Request, build_opener, ProxyHandler
from urllib.error import HTTPError, URLError

ROOT = pathlib.Path(__file__).resolve().parents[1]
BINS = pathlib.Path(os.environ.get('M11_BIN_DIR', ROOT / 'target/release'))
EXAMPLES = ROOT / 'docs/candles-v3/examples'
UID = '019b2a1c-7f10-7000-8000-123456789abc'
OPENER = build_opener(ProxyHandler({}))


def port():
    with socket.socket() as sock:
        sock.bind(('127.0.0.1', 0))
        return sock.getsockname()[1]


def run(directory):
    host = port()
    endpoint = f'tcp://127.0.0.1:{port()}'
    env = {k: v for k, v in os.environ.items() if not k.startswith('MARKET_')}
    env.update(MARKET__EVENTS__ZEROMQ__BIND=endpoint,
               MARKET__EVENTS__ZEROMQ__CONNECT=endpoint,
               MARKET__SERVER__PORT=str(host),
               MARKET__STORAGE__DATA_DIR=str(directory/'data'),
               MARKET__DATASETS__TRADES__RETENTION__ENABLED='false',
               MARKET__DATASETS__CANDLES__COMPRESSION_DELAY='0s',
               MARKET__DATASETS__TRADES__BUFFER__FLUSH_INTERVAL='1h')
    base = f'http://127.0.0.1:{host}'
    def call(path, body=None, method=None, status=200, tag=None):
        headers = {'Content-Type': 'application/json'}
        if tag is not None:
            headers['If-Match'] = f'"{tag}"'
        payload = json.dumps(body).encode() if body is not None else None
        req = Request(base + path, data=payload, method=method, headers=headers)
        try:
            resp = OPENER.open(req, timeout=30)
        except HTTPError as exc:
            resp = exc
        with resp:
            data = json.loads(resp.read(8388608))
            assert resp.status == status, (path, resp.status, data)
            return data
    def start():
        process = subprocess.Popen([BINS/'market-data-server'], env=env, cwd=ROOT, stdout=subprocess.DEVNULL)
        try:
            for _ in range(300):
                assert process.poll() is None, 'server failed'
                try:
                    call('/health/ready')
                    return process
                except URLError:
                    time.sleep(.05)
            raise TimeoutError('server start')
        except BaseException:
            process.terminate()
            process.wait(timeout=10)
            raise
    config = {'mode': 'hybrid', 'intervals': ['1m', '1h', '4h'], 'allowed_lateness': '5s'}
    instrument = f'/api/v1/instruments/{UID}'
    path = f'/api/v1/candles/{UID}'
    start_ts = 1797465600000000000
    end_ts = start_ts+60000000000
    query = path + f'?interval=1m&from={start_ts}&to={end_ts}'
    logfile = directory/'events.jsonl'
    with logfile.open('wb') as out:
        console = subprocess.Popen([BINS/'market-event-console'], env=env, stdout=out)
        try:
            server = start()
            try:
                call('/api/v1/instruments', dict(uuid=UID, price_scale=2, quantity_scale=0), status=201)
                call(instrument+'/candles', config, 'PUT', 428)
                assert call(instrument+'/candles', config, 'PUT', tag=0)['revision']==1
                call(instrument+'/candles', config, 'PUT', 412, 0)
                assert call(instrument)['candles']['mode']=='hybrid'
                trades=json.loads((EXAMPLES/'trades.json').read_text())
                call('/api/v1/trades',trades)
                assert call(query)['items'][0]['volume']=='10'
                projection=call(f'/api/v1/trades/{UID}?from={start_ts}&to={end_ts}&columns=trade_type,sequence_id')
                assert projection['trades'][0]=={'trade_type':'fill','sequence_id':'100'}
                direct=json.loads((EXAMPLES/'direct.json').read_text())
                assert call('/api/v1/candles',direct)['inserted']==1
                assert call('/api/v1/candles',direct)['unchanged']==1
                assert call(query)['items'][0]['volume']=='50'
                call(query+'&strict=true',status=409)
                rev=call(f'/api/v1/storage/trades/{UID}/stats')['input_revision']
                call(f'/api/v1/storage/trades/{UID}/coverage',{'from':str(start_ts),'to':str(end_ts),'input_revision':rev,'status':'complete','evidence_id':'fixture'},'PUT')
                assert call(query+'&strict=true')['items'][0]['volume']=='10'
                direct['candles'][0].update(revision=2, volume='51', correction_reason='provider revision')
                assert call('/api/v1/candles',direct)['updated']==1
                assert call('/api/v1/candles',direct)['unchanged']==1
                late=dict(trades['trades'][0],trade_id='late',exchange_ts=str(start_ts+55000000000),
                          quantity='2',price='9800',side='buy',trade_type='fill',sequence_id='110')
                call('/api/v1/trades',dict(instrument_id=UID,trades=[late]))
                proof={'from':str(start_ts),'to':str(end_ts),'input_revision':rev,'status':'complete','evidence_id':'second'}
                coverage=f'/api/v1/storage/trades/{UID}/coverage'
                call(coverage,proof,'PUT',409)
                assert call(query)['items'][0]['volume']=='51'
                proof['input_revision']=call(f'/api/v1/storage/trades/{UID}/stats')['input_revision']
                call(coverage,proof,'PUT')
                assert call(query+'&strict=true')['items'][0]['volume']=='12'
                job=call(path+'/rebuild',{'interval':'1m','from':str(start_ts),'to':str(end_ts),'dry_run':False},status=202)
                for _ in range(100):
                    info=call('/api/v1/candles/jobs/'+job['job_id'])
                    if info['status']=='completed':
                        break
                    time.sleep(.01)
                assert info['status']=='completed',info
                call('/api/v1/storage/flush',{})
                stats=call(f'/api/v1/storage/candles/{UID}/stats?interval=1m&source=derived')
                assert stats['windows']==2,stats
                for _ in range(200):
                    events=[json.loads(line) for line in logfile.read_bytes().splitlines(keepends=True) if line.endswith(b'\n')]
                    if len(events)>=30:
                        break
                    time.sleep(.02)
                assert sum(x['event']=='trade.accepted' for x in events)==6,events
                assert sum(x['event']=='candle.received' for x in events)==4
                assert sum(x['event']=='candle.aggregated' for x in events)==20
                assert all(x['instrument_id']==UID and x['schema_version']==1 for x in events)
                assert [x['data']['outcome'] for x in events if x['event']=='candle.received']==[
                    'inserted','unchanged','updated','unchanged']
                with OPENER.open(base+'/metrics',timeout=5) as response:
                    metrics=response.read(65536).decode()
                for kind,n in [('trade.accepted',6),('candle.received',4),('candle.aggregated',20)]:
                    assert f'mdse_events_sent_total{{event="{kind}"}} {n}\n' in metrics,metrics
            finally:
                server.terminate()
                assert server.wait(timeout=60)==0
            server=start()
            try:
                assert call(query)['items'][0]['volume']=='12'
                assert call(query+'&source=direct')['items'][0]['volume']=='51'
                replay=call(f'/api/v1/trades/{UID}?from={start_ts}&to={end_ts}&columns=trade_type,sequence_id')
                assert replay['trades'][:-1]==projection['trades']
                assert replay['trades'][-1]['sequence_id']=='110'
            finally:
                server.terminate()
                assert server.wait(timeout=60)==0
            print('REST and ZeroMQ smoke passed',len(events),'events')
        finally:
            console.terminate()
            console.wait(timeout=10)


if __name__ == '__main__':
    from m11_fixture import database
    with database(), tempfile.TemporaryDirectory() as temp:
        run(pathlib.Path(temp))
