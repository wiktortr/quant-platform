#!/usr/bin/env python3
"""Verify the built M8 image with a unique, disposable Compose project/volume."""
import argparse
from contextlib import contextmanager
import datetime
import json
import os
from pathlib import Path
import secrets
import subprocess
import time
import tempfile
import unittest
from urllib.error import HTTPError
from urllib.request import Request, ProxyHandler, build_opener

ROOT = Path(__file__).resolve().parent.parent
SERVICE = 'market-data-server'
COMPOSE = ROOT / 'infrastructure/compose/compose.yaml'

@contextmanager
def report_output(report, output):
    """Publish success only after verification and cleanup both complete."""
    try:
        yield
    except BaseException:
        report['status'] = 'failed'
        raise
    else:
        report['status'] = 'ok'
    finally:
        output.parent.mkdir(parents=True, exist_ok=True)
        output.write_text(json.dumps(report, indent=2) + '\n')


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--image', default='mdse:local')
    parser.add_argument('--output', type=Path, default=ROOT / 'target/deployment/m8-smoke.json')
    args = parser.parse_args()
    token = secrets.token_urlsafe(32)
    environment = {k: v for k, v in os.environ.items() if not k.startswith(('MARKET_', 'MDSE_', 'COMPOSE_'))}
    environment.update(MARKET_API_TOKEN=token, MDSE_IMAGE=args.image, MDSE_HTTP_PORT='0',
                       SYNC_PASSWORD=secrets.token_hex(24), LIVE_PASSWORD=secrets.token_hex(24),
                       MDSE_CONSOLE_IMAGE=os.environ.get('MDSE_CONSOLE_IMAGE', 'market-event-console:local'))
    project = f'mdse-m8-{os.getpid()}-{secrets.token_hex(4)}'
    command = ['docker', 'compose', '-f', str(COMPOSE), '-p', project]
    checks = []
    report = {'generated_at_utc': datetime.datetime.now(datetime.timezone.utc).isoformat(),
              'status': 'failed', 'image': args.image, 'checks': checks,
              'scope': 'disposable Compose project; normal SIGTERM/replacement, not power-loss testing'}

    def run(*arguments, compose=False, timeout=180, check=True):
        invocation = (command if compose else ['docker']) + list(arguments)
        result = subprocess.run(invocation, cwd=ROOT, env=environment, text=True, capture_output=True, timeout=timeout)
        if check and result.returncode:
            # Never include environment/config dumps or credentials in failures.
            raise RuntimeError(f'Docker command failed ({arguments[0]}, exit {result.returncode}): '
                               + result.stderr[-4000:].replace(token, '<redacted>'))
        return result.stdout.strip()

    def inspect(container, expression):
        return run('inspect', '--format', expression, container)

    def start():
        run('up', '-d', '--no-build', '--wait', '--wait-timeout', '90', SERVICE, 'market-event-console', compose=True)
        container = run('ps', '-q', SERVICE, compose=True)
        assert container and '\n' not in container, 'expected exactly one server'
        address = run('port', SERVICE, '8080', compose=True)
        assert address.startswith('127.0.0.1:'), 'port must be localhost only'
        return container, 'http://' + address

    opener = build_opener(ProxyHandler({}))
    base = ''
    def request(path, body=None, status=200, auth=True):
        headers = {'Connection': 'close'}
        if auth:
            headers['Authorization'] = f'Bearer {token}'
        payload = None if body is None else json.dumps(body).encode()
        if payload is not None:
            headers['Content-Type'] = 'application/json'
        try:
            response = opener.open(Request(base + path, data=payload, headers=headers), timeout=10)
        except HTTPError as error:
            response = error
        with response:
            assert response.status == status, (path, response.status, status)
            data = response.read(131073)
            assert len(data) <= 131072, 'response exceeded smoke bound'
            value = json.loads(data)
        checks.append(f'{path.split("?")[0]} -> {status}')
        return value

    with report_output(report, args.output):
        try:
            report['docker_version'] = run('version', '--format', '{{.Server.Version}}')
            report['compose_version'] = run('version', '--short', compose=True)
            report['git_commit'] = subprocess.check_output(['git', 'rev-parse', 'HEAD'], cwd=ROOT, text=True).strip()
            first, base = start()
            assert inspect(first, '{{.Config.User}}') == '10001:10001'
            assert run('exec', first, 'id', '-u') == '10001'
            assert inspect(first, '{{.HostConfig.ReadonlyRootfs}}') == 'true'
            assert json.loads(inspect(first, '{{json .HostConfig.CapDrop}}')) == ['ALL']
            assert 'no-new-privileges:true' in json.loads(inspect(first, '{{json .HostConfig.SecurityOpt}}'))
            assert inspect(first, '{{.State.Health.Status}}') == 'healthy'
            # Direct executable entrypoint must own PID 1 so SIGTERM reaches the server.
            assert run('exec', first, 'cat', '/proc/1/comm') == 'market-data-ser'
            mounts = json.loads(inspect(first, '{{json .Mounts}}'))
            volume = next(m['Name'] for m in mounts if m['Destination'] == '/var/lib/mdse')
            assert volume.startswith(project + '_')
            assert not next(m['RW'] for m in mounts if m['Destination'] == '/etc/mdse/production.toml')
            report['image_id'] = inspect(first, '{{.Image}}')
            report['architecture'] = run('image', 'inspect', '--format', '{{.Os}}/{{.Architecture}}', args.image)
            checks.append('non-root PID1, read-only root/config, dropped capabilities, health, local port, isolated persistent volume')
            request('/health/live', auth=False)
            request('/health/ready', auth=False)
            request('/api/v1/storage/stats', status=401, auth=False)
            metadata = {'uuid': '019b2a1c-7f10-7000-8000-123456789abc', 'price_scale': 8, 'quantity_scale': 6}
            instrument = metadata['uuid']
            request('/api/v1/instruments', dict(metadata,candles={'mode':'hybrid','intervals':['1m','1h','4h']}), status=201)
            now = time.time_ns()
            rows = [{'exchange_ts': str(now + delta), 'receive_ts': '9223372036854775807',
                     'price': '-9223372036854775808', 'quantity': '1', 'side': 'unknown',
                     'trade_id': f'container-ą-{delta}'} for delta in [3, 1, 2]]
            result = request('/api/v1/trades', {'instrument_id': instrument, 'trades': rows[:2]})
            assert result['accepted'] == 2
            request('/api/v1/storage/flush', {})
            request('/api/v1/trades', {'instrument_id': instrument, 'trades': rows[2:]})
            path = f'/api/v1/trades/{instrument}?from={now}&to={now + 10}&limit=10'
            assert request(path)['trades'] == sorted(rows, key=lambda row: int(row['exchange_ts']))
            request('/api/v1/storage/stats')
            assert request('/openapi.json') == json.loads((ROOT / 'docs/openapi.json').read_text())
            deadline=time.monotonic()+10
            while True:
                lines=run('logs','--no-log-prefix','--no-color','--tail','100','market-event-console',compose=True).splitlines()
                events=[json.loads(line) for line in lines if line.startswith('{')]
                if len(events)>=12:
                    break
                assert time.monotonic()<deadline, 'event output missing'
                time.sleep(.1)
            assert sum(v['event']=='trade.accepted' for v in events)==3
            assert sum(v['event']=='candle.aggregated' and v['data']['state']=='open' for v in events)==9
            checks.append('ZeroMQ console received 3 trades and 9 open candles')
            run('stop', SERVICE, compose=True)
            state = json.loads(inspect(first, '{{json .State}}'))
            assert state['ExitCode'] == 0 and not state['OOMKilled'], state
            checks.append('SIGTERM normal shutdown exits zero without OOM')
            # Forced creation of a new container, preserving the project's named volume.
            run('up', '-d', '--no-build', '--force-recreate', '--wait', '--wait-timeout', '90', SERVICE, 'market-event-console', compose=True)
            second = run('ps', '-q', SERVICE, compose=True)
            assert second != first, 'container was not replaced'
            base = 'http://' + run('port', SERVICE, '8080', compose=True)
            detail = request(f'/api/v1/instruments/{instrument}')
            assert detail.pop('candles')['mode']=='hybrid' and detail==metadata
            assert request(path)['trades'] == sorted(rows, key=lambda row: int(row['exchange_ts']))
            mounts = json.loads(inspect(second, '{{json .Mounts}}'))
            assert next(m['Name'] for m in mounts if m['Destination'] == '/var/lib/mdse') == volume
            checks.append('replacement keeps metadata, flushed rows and shutdown-flushed tail exactly once')
            run('stop', SERVICE, compose=True)
            assert inspect(second, '{{.State.ExitCode}}') == '0'
        finally:
            # Only resources in this newly generated project are removed; never user volumes.
            try:
                logs = run('logs', '--no-color', '--tail', '100', compose=True, check=False)
                assert token not in logs, 'credential leaked to logs'
            finally:
                run('down', '--volumes', '--remove-orphans', compose=True)
                report['cleanup'] = 'unique project containers, network and volume removed'
    print(f'M8 Docker smoke PASS ({len(checks)} checks); report: {args.output}')

class ReportTests(unittest.TestCase):
    def test_success_is_published_after_verification_and_cleanup(self):
        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory) / 'nested/report.json'
            report = {'status': 'failed', 'checks': []}
            with report_output(report, output):
                try:
                    report['checks'].append('verified')
                    self.assertFalse(output.exists())
                finally:
                    report['cleanup'] = 'completed'
                    self.assertFalse(output.exists())
            value = json.loads(output.read_text())
            self.assertEqual(value['status'], 'ok')
            self.assertEqual(value['checks'], ['verified'])
            self.assertEqual(value['cleanup'], 'completed')

    def test_verification_or_cleanup_failure_is_saved_and_propagated(self):
        for stage in ['verification', 'cleanup']:
            with self.subTest(stage=stage), tempfile.TemporaryDirectory() as directory:
                output = Path(directory) / 'report.json'
                # Guard against stale optimistic status, including cleanup failures.
                report = {'status': 'ok'}
                with self.assertRaisesRegex(RuntimeError, stage):
                    with report_output(report, output):
                        try:
                            if stage == 'verification':
                                raise RuntimeError(stage)
                        finally:
                            if stage == 'cleanup':
                                raise RuntimeError(stage)
                self.assertEqual(json.loads(output.read_text())['status'], 'failed')


if __name__ == '__main__':
    main()
