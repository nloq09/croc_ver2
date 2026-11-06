"""Private-relay benchmark with bounded subprocesses and SHA-256 verification.

python scripts/multi_benchmark.py --binary bin/croc.exe --counts 1,2,5,10,20 --sizes 8,800,small --output benchmark.json
No third-party modules. Rates use the CLI's explicit B/s, MB/s or MiB/s units.
"""
import argparse
import csv
import ctypes
import hashlib
import json
import os
from pathlib import Path
import platform
import re
import secrets
import socket
import subprocess
import tempfile
import time


def rate_bytes(value):
    if value in ('', '0'):
        return 0
    match = re.fullmatch(r'([0-9]+)(GiB/s|MiB/s|KiB/s|GB/s|MB/s|kB/s|B/s|[gGmMkK])?', value)
    units = {'GiB/s': 1 << 30, 'MiB/s': 1 << 20, 'KiB/s': 1 << 10,
             'GB/s': 10**9, 'MB/s': 10**6, 'kB/s': 1000, 'B/s': 1, None: 1,
             'g': 1 << 30, 'G': 1 << 30, 'm': 1 << 20, 'M': 1 << 20, 'k': 1024, 'K': 1024}
    if not match:
        raise ValueError('invalid rate units')
    rate = int(match[1]) * units[match[2]]
    if not 0 < rate <= 1 << 40:
        raise ValueError('rate must be 0 or 1 B/s .. 1 TiB/s')
    return rate


def resources(process):
    if os.name == 'nt':
        from ctypes import wintypes

        class Memory(ctypes.Structure):
            _fields_ = [('cb', wintypes.DWORD), ('faults', wintypes.DWORD),
                        *[(name, ctypes.c_size_t) for name in ('peak_ws', 'ws', 'peak_paged', 'paged',
                                                               'peak_nonpaged', 'nonpaged', 'pagefile', 'peak_pagefile')]]

        kernel = ctypes.WinDLL('kernel32', use_last_error=True)
        kernel.OpenProcess.argtypes = [wintypes.DWORD, wintypes.BOOL, wintypes.DWORD]
        kernel.OpenProcess.restype = wintypes.HANDLE
        kernel.CloseHandle.argtypes = [wintypes.HANDLE]
        kernel.GetProcessTimes.argtypes = [wintypes.HANDLE, *([ctypes.POINTER(wintypes.FILETIME)] * 4)]
        kernel.GetProcessHandleCount.argtypes = [wintypes.HANDLE, ctypes.POINTER(wintypes.DWORD)]
        memory_query = ctypes.WinDLL('psapi').GetProcessMemoryInfo
        memory_query.argtypes = [wintypes.HANDLE, ctypes.POINTER(Memory), wintypes.DWORD]
        handle = kernel.OpenProcess(0x0400 | 0x0010, False, process.pid)
        if not handle:
            return None
        try:
            memory = Memory(cb=ctypes.sizeof(Memory))
            times = [wintypes.FILETIME() for _ in range(4)]
            handles = wintypes.DWORD()
            if not memory_query(handle, ctypes.byref(memory), memory.cb):
                return None
            if not kernel.GetProcessTimes(handle, *map(ctypes.byref, times)):
                return None
            kernel.GetProcessHandleCount(handle, ctypes.byref(handles))
            cpu = sum((t.dwHighDateTime << 32) | t.dwLowDateTime for t in times[2:]) / 1e7
            return dict(rss_bytes=memory.ws, cpu_seconds=cpu, handles=handles.value)
        finally:
            kernel.CloseHandle(handle)
    directory = Path(f'/proc/{process.pid}')
    try:
        stat = (directory / 'stat').read_text().split(') ', 1)[1].split()
        rss = int(stat[21]) * os.sysconf('SC_PAGE_SIZE')
        cpu = (int(stat[11]) + int(stat[12])) / os.sysconf('SC_CLK_TCK')
        return dict(rss_bytes=rss, cpu_seconds=cpu, handles=len(list((directory / 'fd').iterdir())))
    except (OSError, IndexError, ValueError):
        return None


def metrics(path):
    return [dict(re.findall(r'(\w+)=([^\s]+)', line)) for line in path.read_text(errors='replace').splitlines(keepends=True)
            if line.startswith('multi_metrics ') and line.endswith('\n')]


def fixture(root, size):
    source = root / 'source'
    source.mkdir()
    if size == 'small':
        for i in range(128):
            (source / f'{i:04}.bin').write_bytes(hashlib.shake_256(f'croc-bench-small-{i}'.encode()).digest(16384))
    else:
        block = hashlib.shake_256(b'croc-benchmark-v1').digest(1 << 20)
        with (source / 'payload.bin').open('wb') as output:
            for _ in range(int(size)):
                output.write(block)
    files = sorted(source.iterdir())
    expected = {}
    for p in files:
        with p.open('rb') as f:
            expected[p.name] = hashlib.file_digest(f, 'sha256').hexdigest()
    return files, expected


def run_case(binary, count, size, args):
    with tempfile.TemporaryDirectory(prefix='croc-benchmark-') as tmp:
        root = Path(tmp)
        files, expected = fixture(root, size)
        total = sum(p.stat().st_size for p in files)
        held = [socket.socket(), socket.socket()]
        for sock in held:
            sock.bind(('127.0.0.1', 0))
        ports = [s.getsockname()[1] for s in held]
        for sock in held:
            sock.close()
        address = f'127.0.0.1:{ports[0]}'
        multi = count > 1 or args.multi_single
        code = ('m1-' + secrets.token_hex(32) if multi else '1234-benchmark-single')
        logs, processes = [], []
        started, finished = {}, {}
        peaks, cpu = {}, {}

        def start(name, argv, secret=None):
            log = open(root / (name + '.log'), 'wb')
            logs.append(log)
            env = os.environ.copy()
            for key in ('CROC_SECRET', 'CROC_STORE_TOKEN', 'LOGGER'):
                env.pop(key, None)
            env['CROC_NO_UPDATE_CHECK'] = '1'
            if secret:
                env['CROC_SECRET'] = secret
            p = subprocess.Popen([binary, *argv], cwd=root, env=env, stdin=subprocess.DEVNULL, stdout=log, stderr=log)
            p.bench_name = name
            started[name] = time.monotonic()
            processes.append(p)
            return p

        def sample():
            for p in processes:
                name = p.bench_name
                stat = resources(p)
                if stat:
                    old = peaks.setdefault(name, dict(rss_bytes=0, handles=0))
                    for key in old:
                        old[key] = max(old[key], stat[key])
                    cpu[name] = stat['cpu_seconds']
                if p.poll() is not None:
                    finished.setdefault(name, time.monotonic())

        deadline = time.monotonic() + args.timeout

        def wait_for(predicate, description):
            while not predicate():
                sample()
                sender_log = root / 'sender.log'
                if sender_log.exists():
                    current_metrics = metrics(sender_log)
                    if current_metrics and int(current_metrics[-1]['failed']) > 0:
                        raise AssertionError('sender reported a failed receiver; check controlled relay admission limits')
                for p in processes:
                    if p.poll() not in (None, 0):
                        tail = (root / (p.bench_name + '.log')).read_text(errors='replace')[-3000:]
                        tail = re.sub(r'\b[0-9a-fA-F]{64}\b', '[opaque]', tail.replace(code, '[invitation]'))
                        raise AssertionError(f'{p.bench_name} failed: {tail}')
                if time.monotonic() >= deadline:
                    raise AssertionError('timeout: ' + description)
                time.sleep(.05)
            sample()

        try:
            if args.relay:
                address = args.relay
            else:
                # All endpoints share one loopback IP. Keep admission bounded,
                # but size the controlled fixture above its 20 pairs of peers.
                start('relay', ['relay', '--host', '127.0.0.1', '--ports', ','.join(map(str, ports)),
                                '--source-join-limit', '256', '--max-pending-handshakes', '128',
                                '--max-pending-handshakes-per-source', '128'])

            def ready():
                try:
                    with socket.create_connection(('127.0.0.1', ports[0]), timeout=.1):
                        return True
                except OSError:
                    return False
            if not args.relay:
                wait_for(ready, 'relay startup')
            common = ['--relay', address, '--yes', '--ignore-stdin', '--disable-clipboard', '--no-compress']
            flags = ['--multi', '--max-receivers', str(count), '--multi-until', str(count)] if multi else ['--no-local', '--transport', 'relay']
            if multi and args.scheduled:
                flags += ['--max-upload-rate', args.rate, '--receiver-inflight', str(args.inflight)]
                if args.resume:
                    flags.append('--multi-resume')
            throttle = ['--throttleUpload', args.per_receiver_rate] if args.per_receiver_rate else []
            sender = start('sender', [*common, *throttle, 'send', *flags, *map(str, files)], code)
            if multi:
                wait_for(lambda: 'Multi session ready' in (root / 'sender.log').read_text(errors='replace'), 'parent startup')
            receivers = []
            for i in range(count):
                dest = root / f'receiver-{i}'
                dest.mkdir()
                receivers.append(start(f'receiver-{i}', [*common, '--out', str(dest)], code))
            wait_for(lambda: all(p.poll() is not None for p in receivers) and sender.poll() is not None, 'verified completions')
            assert sender.returncode == 0 and all(p.returncode == 0 for p in receivers)
            for i in range(count):
                for filename, digest in expected.items():
                    with (root / f'receiver-{i}' / filename).open('rb') as f:
                        assert hashlib.file_digest(f, 'sha256').hexdigest() == digest
            seconds = finished['sender'] - started['sender']
            samples = metrics(root / 'sender.log')
            final = samples[-1] if samples else {}
            row = dict(label=args.label, mode='multi' if multi else 'native-one-to-one', receivers=count, fixture=size, bytes_per_receiver=total,
                       elapsed_seconds=seconds, aggregate_payload_MiB_per_second=(total * count / (1 << 20)) / seconds,
                       receiver_completion_seconds=[finished[p.bench_name] - started[p.bench_name] for p in receivers],
                       sender_peak_rss_bytes=peaks.get('sender', {}).get('rss_bytes'),
                       sampled_peak_sum_rss_bytes=sum(p.get('rss_bytes', 0) for p in peaks.values()),
                       sender_cpu_seconds=cpu.get('sender'), total_sampled_cpu_seconds=sum(cpu.values()),
                       sender_peak_handles=peaks.get('sender', {}).get('handles'),
                       peak_sender_goroutines=max((int(m['goroutines']) for m in samples), default=None),
                       peak_active_receivers=max((int(m['active']) for m in samples), default=None),
                       peak_sender_heap_bytes=max((int(m['heap_bytes']) for m in samples), default=None),
                       peak_queue_chunks=max((int(m['queue_chunks']) for m in samples), default=None),
                       peak_inflight_chunks=max((int(m['inflight_chunks']) for m in samples), default=None),
                       upload_payload_bytes=int(final['payload_bytes']) if final else None,
                       data_frame_bytes=int(final['data_frame_bytes']) if final else None,
                       final_metrics=final, checksums=expected, sha256_verified=True)
            if final:
                assert row['upload_payload_bytes'] >= total * count, 'payload accounting mismatch (native bundles may add archive overhead)'
                assert int(final['queue_chunks']) == int(final['inflight_chunks']) == 0, 'scheduler did not drain'
                assert row['peak_queue_chunks'] <= 8 * count, 'unbounded scheduler queue'
                assert row['peak_inflight_chunks'] <= args.inflight * count, 'in-flight receiver limit exceeded'
                rate = rate_bytes(args.rate) if args.scheduled else 0
                row['rate_limit_Bps'] = rate
                row['burst_bytes'] = 65536
                row['budget_bound_verified'] = None
                if rate:
                    assert row['upload_payload_bytes'] <= 65536 + rate * seconds + 1, 'global budget exceeded'
                    row['budget_bound_verified'] = True
            return row
        finally:
            for p in reversed(processes):
                if p.poll() is None:
                    p.terminate()
                    try:
                        p.wait(timeout=5)
                    except subprocess.TimeoutExpired:
                        p.kill()
                        p.wait(timeout=5)
            for log in logs:
                log.close()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--binary', required=True)
    parser.add_argument('--counts', default='1,2,5,10,20')
    parser.add_argument('--sizes', default='8,800,small', help='MiB sizes and/or small (128 x 16 KiB)')
    parser.add_argument('--scheduled', action='store_true')
    parser.add_argument('--multi-single', action='store_true', help='exercise multi scheduler also for count=1 (default is native single baseline)')
    parser.add_argument('--resume', action='store_true')
    parser.add_argument('--relay', help='explicit controlled external relay; default starts a private loopback relay')
    parser.add_argument('--rate', default='0')
    parser.add_argument('--per-receiver-rate', default='')
    parser.add_argument('--inflight', type=int, default=2)
    parser.add_argument('--label', default='candidate')
    parser.add_argument('--timeout', type=float, default=180)
    parser.add_argument('--output', required=True)
    args = parser.parse_args()
    counts = [int(x) for x in args.counts.split(',')]
    sizes = args.sizes.split(',')
    if any(n < 1 or n > 20 for n in counts) or any(s != 'small' and (not s.isdecimal() or not 1 <= int(s) <= 800) for s in sizes):
        parser.error('counts must be 1..20; fixture sizes 1..800 MiB or small')
    try:
        rate_bytes(args.rate)
    except ValueError as err:
        parser.error(str(err))
    if not 1 <= args.inflight <= 8 or args.timeout <= 0:
        parser.error('inflight must be 1..8; timeout must be positive')
    binary = str(Path(args.binary).resolve())
    output = Path(args.output)
    output.parent.mkdir(parents=True, exist_ok=True)
    report = dict(environment=dict(os=platform.platform(), python=platform.python_version(), logical_cpus=os.cpu_count(),
                                   binary_sha256=hashlib.sha256(Path(binary).read_bytes()).hexdigest(),
                                   sample_interval_seconds=.05, transport='private loopback relay, one data port, compression disabled',
                                   relay_limits='source joins 256/min, pending handshakes 128 total/per-source (controlled loopback only)',
                                   cpu_note='sampled live process CPU; last <50ms may be absent',
                                   memory_note='RSS sampled each 50ms; sum of individual peaks is an upper envelope, not simultaneous RSS',
                                   wire_note='data frames include application framing/encryption; TCP/IP and retransmissions N/A',
                                   baseline_goroutines_note='N/A before phase04 instrumentation',
                                   args=vars(args)), results=[])
    for size in sizes:
        for count in counts:
            row = run_case(binary, count, size, args)
            report['results'].append(row)
            output.write_text(json.dumps(report, indent=2) + '\n')
            print(f"PASS label={args.label} receivers={count} fixture={size} elapsed={row['elapsed_seconds']:.3f}s aggregate={row['aggregate_payload_MiB_per_second']:.3f}MiB/s SHA256=verified", flush=True)
    columns = ['label', 'receivers', 'fixture', 'bytes_per_receiver', 'elapsed_seconds', 'aggregate_payload_MiB_per_second',
               'sender_peak_rss_bytes', 'sender_cpu_seconds', 'total_sampled_cpu_seconds', 'sender_peak_handles',
               'peak_sender_goroutines', 'peak_active_receivers', 'peak_sender_heap_bytes', 'peak_queue_chunks', 'peak_inflight_chunks',
               'upload_payload_bytes', 'data_frame_bytes', 'sha256_verified']
    columns += ['rate_limit_Bps', 'burst_bytes', 'budget_bound_verified']
    with output.with_suffix('.csv').open('w', newline='') as f:
        writer = csv.DictWriter(f, fieldnames=columns, extrasaction='ignore')
        writer.writeheader()
        writer.writerows(report['results'])


if __name__ == '__main__':
    main()
