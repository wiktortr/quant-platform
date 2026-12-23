#!/usr/bin/env python3
"""Run one release workload with OS counters and bounded 10 Hz resource samples."""
import argparse
import datetime
import json
import os
from pathlib import Path
import platform
import plistlib
import re
import signal
import subprocess
import tempfile
import threading
import time

ROOT = Path(__file__).resolve().parent.parent

def command(args):
    try:
        p = subprocess.run(args, cwd=ROOT, capture_output=True, text=True)
    except OSError:
        return None
    return p.stdout.strip() if p.returncode == 0 else None

def environment():
    data = {'os': platform.platform(), 'architecture': platform.machine(), 'logical_cpus_python': os.cpu_count(),
            'rustc': command(['rustc', '--version']), 'cargo': command(['cargo', '--version']),
            'git_commit': command(['git', 'rev-parse', 'HEAD']), 'engine_diff_stat': command(['git', 'diff', '--stat', '--', 'crates/market-storage/src']),
            'filesystem_root': 'fresh temporary directory; generated data only',
            'cpu_isolation': 'none; shared host; no CPU affinity, power-state or background-load control'}
    if platform.system() == 'Darwin':
        data['cpu'] = command(['sysctl', '-n', 'machdep.cpu.brand_string'])
        data['memory_bytes'] = command(['sysctl', '-n', 'hw.memsize'])
        data['physical_cpus'] = command(['sysctl', '-n', 'hw.physicalcpu'])
        result = subprocess.run(['/usr/sbin/diskutil', 'info', '-plist', '/System/Volumes/Data'], capture_output=True)
        if result.returncode == 0:
            disk = plistlib.loads(result.stdout)
            data['storage'] = {key: disk.get(key) for key in ['FilesystemType', 'FilesystemName', 'MediaName', 'SolidState', 'BusProtocol', 'TotalSize']}
        else:
            data['storage'] = {'availability': 'diskutil information unavailable'}
    else:
        data['cpu'] = command(['lscpu'])
        if Path('/proc/meminfo').exists():
            data['memory'] = Path('/proc/meminfo').read_text().splitlines()[0]
        data['filesystem'] = command(['stat', '-f', '-c', '%T', tempfile.gettempdir()])
    return data

def tree_sizes(root):
    total = temporary = 0
    for directory, subdirs, files in os.walk(root, followlinks=False):
        subdirs[:] = [name for name in subdirs if not Path(directory, name).is_symlink()]
        temp = any(part.endswith('.tmp') for part in Path(directory).relative_to(root).parts)
        for name in files:
            path = Path(directory, name)
            try:
                if path.is_symlink():
                    continue
                size = path.stat().st_size
                total += size
                if temp or name.endswith('.tmp'):
                    temporary += size
            except FileNotFoundError:
                pass  # Sampling races normal generation publication/cleanup.
    return total, temporary

def time_counters(stderr):
    counters = {}
    for key in ['real', 'user', 'sys']:
        found = re.search(r'^\s*' + key + r'\s+([0-9.]+)\s*$', stderr, re.MULTILINE)
        if found:
            counters[key + '_seconds'] = float(found[1])
    if platform.system() == 'Darwin':
        labels = {'maximum resident set size': 'peak_rss_bytes', 'page reclaims': 'minor_page_faults',
                  'page faults': 'major_page_faults', 'block input operations': 'block_input_operations',
                  'block output operations': 'block_output_operations', 'voluntary context switches': 'voluntary_context_switches',
                  'involuntary context switches': 'involuntary_context_switches'}
        for label, key in labels.items():
            found = re.search(r'^\s*(\d+)\s+' + label + r'\s*$', stderr, re.MULTILINE)
            if found:
                counters[key] = int(found[1])
    else:
        labels = {'User time (seconds)': 'user_seconds', 'System time (seconds)': 'sys_seconds',
                  'Maximum resident set size (kbytes)': 'peak_rss_kib', 'Major (requiring I/O) page faults': 'major_page_faults',
                  'Minor (reclaiming a frame) page faults': 'minor_page_faults', 'File system inputs': 'block_input_operations',
                  'File system outputs': 'block_output_operations'}
        for label, key in labels.items():
            found = re.search(re.escape(label) + r':\s*([0-9.]+)', stderr)
            if found:
                counters[key] = float(found[1]) if '.' in found[1] else int(found[1])
        if 'peak_rss_kib' in counters:
            counters['peak_rss_bytes'] = counters.pop('peak_rss_kib') * 1024
    counters['physical_io_bytes'] = None
    counters['io_note'] = 'OS-reported block operation counters only; cached/mapped I/O is not physical bytes. Zero counters do not prove zero I/O.'
    return counters

def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--config', type=Path, required=True)
    parser.add_argument('--output', type=Path, required=True)
    parser.add_argument('--label', default='working-tree')
    parser.add_argument('--profile', action='store_true', help='macOS sample; exclude profiled results from comparisons')
    parser.add_argument('--profile-phase', choices=['ingest','seal','raw_queries','compression','compressed_queries'], default='raw_queries')
    parser.add_argument('--profile-delay-seconds', type=float, default=0)
    parser.add_argument('--timeout-seconds', type=int, default=600)
    args = parser.parse_args()
    if not 1 <= args.timeout_seconds <= 3600:
        parser.error('timeout must be 1..3600 seconds')
    binary = ROOT / 'target/release/market-bench'
    if not binary.exists():
        parser.error('build first: cargo build -p market-bench --release')
    output = args.output.resolve()
    output.parent.mkdir(parents=True, exist_ok=True)
    metadata = environment()
    config = args.config.resolve()
    metadata['scenario_toml'] = config.read_text()
    metadata['generated_at_utc'] = datetime.datetime.now(datetime.timezone.utc).isoformat()
    metadata['label'] = args.label
    metadata['profiled'] = args.profile
    metadata['profile_phase'] = args.profile_phase if args.profile else None
    metadata['profile_delay_seconds'] = args.profile_delay_seconds if args.profile else None
    with tempfile.TemporaryDirectory(prefix='mdse-benchmark-') as directory:
        root = Path(directory) / 'data'
        flags = ['-l', '-p'] if platform.system() == 'Darwin' else ['-v']
        process = subprocess.Popen(['/usr/bin/time', *flags, str(binary), '--config', str(config), '--root', str(root)],
                                   cwd=ROOT, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, start_new_session=True)
        stderr = []
        observed = {'pid': None, 'phase': 'startup'}
        profiler = []
        def log():
            for line in process.stderr:
                stderr.append(line)
                if line.startswith('MDSE_PID '):
                    observed['pid'] = int(line.split()[1])
                if line.startswith('MDSE_PHASE '):
                    observed['phase'] = line.split()[1]
                    if args.profile and observed['phase'] == args.profile_phase and not profiler and platform.system() == 'Darwin':
                        time.sleep(max(0, min(args.profile_delay_seconds,10)))
                        profile = output.with_suffix('.sample.txt')
                        profiler.append(subprocess.Popen(['/usr/bin/sample', str(observed['pid']), '1', '1', '-file', str(profile)], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL))
        reader = threading.Thread(target=log)
        reader.start()
        samples = []
        peak_tree = peak_temp = peak_fds = 0
        fd_supported = False
        start = time.monotonic()
        timed_out = False
        while process.poll() is None:
            if time.monotonic() - start > args.timeout_seconds:
                timed_out = True
                os.killpg(process.pid, signal.SIGTERM)
                break
            total, temporary = tree_sizes(root)
            peak_tree = max(peak_tree, total)
            peak_temp = max(peak_temp, temporary)
            fd_count = None
            pid = observed['pid']
            if pid:
                if Path(f'/proc/{pid}/fd').exists():
                    try:
                        fd_count = len(os.listdir(f'/proc/{pid}/fd'))
                    except FileNotFoundError:
                        pass
                elif platform.system() == 'Darwin':
                    listing = command(['/usr/sbin/lsof', '-nP', '-a', '-p', str(pid), '-F', 'f'])
                    if listing is not None:
                        fd_count = sum(bool(re.fullmatch(r'f\d+[rwu]?', line)) for line in listing.splitlines())
                if fd_count is not None:
                    fd_supported = True
                    peak_fds = max(peak_fds, fd_count)
            if len(samples) < 10_000:
                samples.append({'seconds': time.monotonic() - start, 'phase': observed['phase'], 'tree_bytes': total, 'temporary_bytes': temporary, 'fds': fd_count})
            time.sleep(.1)
        stdout = process.stdout.read(1_048_577)
        process.wait(timeout=10)
        reader.join(timeout=10)
        for profile in profiler:
            profile.wait(timeout=10)
        raw_stderr = ''.join(stderr)
        output.with_suffix('.stderr.txt').write_text(raw_stderr)
        try:
            workload = json.loads(stdout) if len(stdout) <= 1_048_576 else None
        except json.JSONDecodeError:
            workload = None
        result = {'schema_version': 1, 'metadata': metadata, 'exit_code': process.returncode, 'timed_out': timed_out,
                  'os_resources': time_counters(raw_stderr), 'samples': samples, 'workload': workload,
                  'sampled_peaks': {'tree_file_lengths_bytes': peak_tree, 'temporary_file_lengths_bytes': peak_temp,
                                    'open_fds': peak_fds if fd_supported else None,
                                    'note': '10 Hz requested sampling, slower with OS tools; lower bounds that can miss transients; tree includes metadata/retired/temporary files; FD count excludes mmap text entries'}}
        output.write_text(json.dumps(result, indent=2) + '\n')
        if process.returncode != 0 or timed_out or workload is None:
            raise SystemExit(f'benchmark failed; inspect {output} and stderr artifact')
        print(f'PASS: {output}')

if __name__ == '__main__':
    main()
