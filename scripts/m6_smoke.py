#!/usr/bin/env python3
"""Disposable real CLI/HTTP/SIGTERM smoke test; optionally validate OpenAPI responses."""
import argparse
import json
import os
from pathlib import Path
import secrets
import signal
import socket
import subprocess
import sys
import tempfile
import time
from urllib.request import Request, urlopen
from urllib.error import HTTPError, URLError

ROOT = Path(__file__).resolve().parent.parent

def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--binary', type=Path, default=ROOT / 'target/debug/market-data-server')
    parser.add_argument('--schema-python-path', type=Path)
    args = parser.parse_args()
    document = json.loads((ROOT / 'docs/openapi.json').read_text())
    validator = None
    if args.schema_python_path:
        sys.path.insert(0, str(args.schema_python_path))
        from openapi_spec_validator import validate_spec
        from jsonschema import Draft202012Validator
        from referencing import Registry, Resource
        validate_spec(document)
        resource = Resource.from_contents({'$schema': 'https://json-schema.org/draft/2020-12/schema', 'components': document['components']})
        registry = Registry().with_resource('urn:mdse', resource)
        validator = lambda name, value: Draft202012Validator({'$ref': f'urn:mdse#/components/schemas/{name}'}, registry=registry).validate(value)
    with tempfile.TemporaryDirectory(prefix='mdse-m6-') as directory:
        temporary = Path(directory)
        with socket.socket() as reservation:
            reservation.bind(('127.0.0.1', 0))
            port = reservation.getsockname()[1]
        text = f'''[server]
port={port}
max_request_bytes=65536
max_response_bytes=131072
max_batch_rows=100
max_query_rows=100
default_query_rows=10
max_inspection_items=10
max_concurrent_requests=4
max_concurrent_queries=2
[storage]
data_dir={json.dumps(str(temporary / 'data'))}
memory_budget_mb=48
maintenance_memory_reserve_mb=12
max_active_buffers=2
[datasets.trades.buffer]
max_size_mb=1
max_rows=10
[datasets.trades.segment]
block_rows=2
[datasets.trades.compression]
enabled=false
[datasets.trades.retention]
enabled=false
'''
        config = temporary / 'config.toml'
        config.write_text(text)
        token = secrets.token_urlsafe(24)
        environment = {k: v for k, v in os.environ.items() if not k.startswith('MARKET_')}
        environment['MARKET_API_TOKEN'] = token
        process = subprocess.Popen([str(args.binary.resolve()), '--config', str(config)], cwd=ROOT, env=environment, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
        checks = 0
        def request(path, schema, body=None, status=200, auth=True):
            nonlocal checks
            headers = {'Connection': 'close'}
            if auth:
                headers['Authorization'] = f'Bearer {token}'
            if body is not None:
                headers['Content-Type'] = 'application/json'
            payload = json.dumps(body).encode() if body is not None else None
            message = Request(f'http://127.0.0.1:{port}{path}', data=payload, headers=headers)
            try:
                response = urlopen(message, timeout=5)
            except HTTPError as error:
                response = error
            with response:
                assert response.status == status, (path, response.status)
                data = response.read(131073)
                assert len(data) <= 131072
                value = json.loads(data) if schema != 'text' else data.decode()
                if validator and schema not in ('text', 'document'):
                    validator(schema, value)
                checks += 1
                return value
        try:
            deadline = time.monotonic() + 10
            while True:
                try:
                    request('/health/ready', 'Health', auth=False)
                    break
                except (URLError, ConnectionError):
                    assert process.poll() is None, 'server failed to start'
                    assert time.monotonic() < deadline, 'startup deadline exceeded'
                    time.sleep(.02)
            request('/health/live', 'Health', auth=False)
            registration = {'uuid': '019b2a1c-7f10-7000-8000-123456789abc', 'price_scale': 8, 'quantity_scale': 6}
            uuid = registration['uuid']
            request('/api/v1/instruments', 'RegisterInstrument', registration, 201)
            request('/api/v1/instruments', 'RegisterInstrument', registration)
            request('/api/v1/instruments', 'InstrumentPage')
            request(f'/api/v1/instruments/{uuid}', 'RegisterInstrument')
            rows = [{'exchange_ts': str(ts), 'receive_ts': '9223372036854775807', 'price': '-9223372036854775808', 'quantity': '1', 'side': 'unknown', 'trade_id': f'ą-{ts}\n'} for ts in (2, 1)]
            request('/api/v1/trades', 'WriteResult', {'instrument_id': uuid, 'trades': rows})
            page = request(f'/api/v1/trades/{uuid}?from=0&to=3&columns=exchange_ts,price&limit=1', 'TradePage')
            assert page['trades'][0] == {'exchange_ts': '1', 'price': '-9223372036854775808'}
            cursor = page['next_cursor']
            request(f'/api/v1/trades/{uuid}?from=0&to=3&columns=exchange_ts,price&limit=1&cursor={cursor}', 'TradePage')
            for path, schema in [('/api/v1/storage/datasets', 'Datasets'), ('/api/v1/storage/stats', 'Stats'), (f'/api/v1/storage/trades/{uuid}/stats', 'Stats'), (f'/api/v1/storage/trades/{uuid}/partitions', 'PartitionPage'), (f'/api/v1/storage/trades/{uuid}/segments', 'SegmentPage'), (f'/api/v1/storage/trades/{uuid}/partitions/1970-01-01T00-00-00Z/segments', 'SegmentPage'), (f'/api/v1/storage/trades/{uuid}/partitions/1970-01-01T00-00-00Z/segments/000001', 'Segment')]:
                request(path, schema)
            request('/api/v1/storage/flush', 'FlushResult', {})
            request(f'/api/v1/trades/{uuid}?from=0&to=3&columns=exchange_ts,price&limit=1&cursor={cursor}', 'Error', status=409)
            request('/api/v1/storage/stats', 'Error', status=401, auth=False)
            request(f'/api/v1/trades/{uuid}?from=3&to=0', 'Error', status=400)
            request('/api/v1/storage/stats', 'Error', body={}, status=405)
            assert 'mdse_accepted_trades_total 2' in request('/metrics', 'text')
            assert request('/openapi.json', 'document') == document
            process.send_signal(signal.SIGTERM)
            stdout, stderr = process.communicate(timeout=10)
            assert process.returncode == 0, 'graceful shutdown failed'
            output = (stdout + stderr).decode()
            assert token not in output and directory not in output
            print(f'M6 smoke: PASS ({checks} HTTP responses, i64 projection, auth, cursor, SIGTERM and clean exit; OpenAPI/schema validation {"PASS" if validator else "not requested"}).')
        finally:
            if process.poll() is None:
                process.kill()
                process.communicate(timeout=5)

if __name__ == '__main__':
    main()
