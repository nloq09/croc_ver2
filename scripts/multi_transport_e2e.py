"""Real private-TLS-DERP + croc relay, five mixed receivers and verified recovery.

Build scripts/transport-fixture, full croc and a croc_no_tailcat receiver first.
No public endpoints or third-party Python modules. All processes have deadlines.
"""
import argparse
import hashlib
import json
import os
import platform
from pathlib import Path
import re
import secrets
import socket
import subprocess
import tempfile
import threading
import time

from multi_benchmark import metrics, resources, rate_bytes


def run(args, root):
    processes, logs = [], []
    started, finished, peaks, cpu = {}, {}, {}, {}
    code = 'm1-' + secrets.token_hex(32)
    relay_password = secrets.token_hex(16)
    sampling_stop = threading.Event()
    source = None

    def start(name, binary, argv, invitation=False, extra_env=None):
        env = os.environ.copy()
        for key in ('CROC_SECRET', 'CROC_STORE_TOKEN', 'LOGGER', 'TS_DEBUG_ALWAYS_USE_DERP'):
            env.pop(key, None)
        env['CROC_NO_UPDATE_CHECK'] = '1'
        env['CROC_PASS'] = relay_password
        if extra_env:
            env.update(extra_env)
        if invitation:
            env['CROC_SECRET'] = code
        log = open(root / (name + '.log'), 'wb')
        logs.append(log)
        p = subprocess.Popen([str(Path(binary).resolve()), *argv], cwd=root, env=env,
                             stdin=subprocess.DEVNULL, stdout=log, stderr=log)
        p.fixture_name = name
        started[name] = time.monotonic()
        processes.append(p)
        return p

    def safe_log(p):
        text = (root / (p.fixture_name + '.log')).read_text(errors='replace')
        text = text[-3500:]
        return re.sub(r'\b[0-9a-fA-F]{64}\b', '[opaque]', text.replace(code, '[invitation]'))

    def sample():
        while not sampling_stop.wait(.05):
            for p in list(processes):
                stat = resources(p)
                if stat:
                    old = peaks.setdefault(p.fixture_name, {'rss_bytes': 0, 'handles': 0})
                    for key in old:
                        old[key] = max(old[key], stat[key])
                    cpu[p.fixture_name] = stat['cpu_seconds']
                if p.poll() is not None:
                    finished.setdefault(p.fixture_name, time.monotonic())

    sampler = threading.Thread(target=sample, daemon=True)
    sampler.start()
    deadline = time.monotonic() + args.timeout

    def until(predicate, description, timeout=None):
        limit = min(deadline, time.monotonic() + timeout) if timeout else deadline
        while time.monotonic() < limit:
            result = predicate()
            if result:
                return result
            if source and source.poll() is not None:
                raise AssertionError('sender stopped while waiting for ' + description + ':\n' + safe_log(source))
            time.sleep(.04)
        raise AssertionError('timeout: ' + description + '\n' + (safe_log(source) if source else ''))

    def rows():
        path = root / 'sender.log'
        if not path.exists():
            return []
        return [dict(re.findall(r'(\w+)=([^\s]+)', line)) for line in path.read_text(errors='replace').splitlines()
                if line.startswith('receiver=')]

    def identities():
        return list(dict.fromkeys(r['receiver'] for r in rows() if int(r.get('attempt', 0)) > 0))

    def progress(ident, attempt, fraction=0):
        for r in reversed(rows()):
            if r['receiver'] == ident and int(r.get('attempt', 0)) == attempt:
                if (int(r['sent']) + int(r['recovered'])) >= fraction * int(r['total']):
                    return r
        return None

    def wait_ok(p):
        remaining = max(1, deadline - time.monotonic())
        if p.wait(timeout=remaining):
            raise AssertionError(p.fixture_name + ' failed:\n' + safe_log(p))
        finished.setdefault(p.fixture_name, time.monotonic())

    try:
        held = [socket.socket(), socket.socket()]
        for sock in held:
            sock.bind(('127.0.0.1', 0))
        ports = [s.getsockname()[1] for s in held]
        for sock in held:
            sock.close()
        address = f'127.0.0.1:{ports[0]}'
        relay = start('relay', args.binary, ['relay', '--host', '127.0.0.1', '--ports', ','.join(map(str, ports)),
                                           '--source-join-limit', '256', '--max-pending-handshakes', '128',
                                           '--max-pending-handshakes-per-source', '128'])

        def relay_ready():
            try:
                with socket.create_connection(('127.0.0.1', ports[0]), timeout=.2):
                    return True
            except OSError:
                return False
        until(relay_ready, 'private relay readiness')
        region = root / 'region.json'
        if args.transport != 'relay':
            bootstrap = start('tls-derp', args.fixture, ['--output', str(region), '--lifetime', f'{min(int(args.timeout) + 20, 600)}s'])
            until(lambda: region.exists() and region.stat().st_size > 0, 'pinned TLS DERP fixture')
        payload = root / 'payload.bin'
        block = hashlib.shake_256(b'croc-benchmark-v1').digest(1 << 20)
        with payload.open('wb') as f:
            for _ in range(args.mib):
                f.write(block)
        with payload.open('rb') as f:
            expected = hashlib.file_digest(f, 'sha256').hexdigest()
        common = ['--relay', address, '--yes', '--ignore-stdin', '--disable-clipboard', '--no-compress']
        route_flags = ['--transport', args.transport]
        if args.transport != 'relay':
            route_flags += ['--tailcat-region', str(region)]
        source = start('sender', args.binary, [*common, '--throttleUpload', args.per_receiver_rate,
                       'send', '--multi', '--multi-resume', '--max-receivers', '5', '--multi-until', '5',
                       '--multi-duration', '5m', '--max-upload-rate', args.rate, *route_flags, str(payload)], invitation=True)
        until(lambda: 'Multi session ready' in (root / 'sender.log').read_text(errors='replace'), 'parent readiness')
        receivers, ids = {}, {}

        def receive(name, binary):
            dest = root / name
            dest.mkdir(exist_ok=True)
            if name == 'A' and args.drop_helper:
                return start('A', args.drop_helper, ['-test.run=^TestMultiHybridDropProcessHelper$', '-test.v'], invitation=True,
                             extra_env={'CROC_MULTI_DROP_HELPER': '1', 'CROC_MULTI_RECEIVE_DIR': str(dest),
                                        'CROC_MULTI_DROP_AFTER': str((args.mib << 20) // 2), 'CROC_MULTI_RELAY': address})
            return start(name + ('-restart' if name in receivers else ''), binary,
                         [*common, '--out', str(dest)], invitation=True)

        plan = [('A', args.binary), ('D', args.binary), ('B', args.relay_only), ('C', args.binary)]
        for i, (name, binary) in enumerate(plan):
            receivers[name] = receive(name, binary)
            until(lambda: len(identities()) == i + 1, name + ' authenticated')
            ids[name] = identities()[i]
            if args.transport != 'relay' and name == 'D':
                for direct in ('A', 'D'):
                    until(lambda: any(r['receiver'] == ids[direct] and r.get('transport') == 'tailcat-direct' for r in rows()), 'actual Tailcat direct ' + direct, timeout=15)
                # Existing direct paths retain their authenticated UDP peers.
                # C joins AFTER bootstrap goes offline, exercising a real setup
                # failure and authenticated croc-relay fallback, without private
                # Tailscale debug flags or OS-wide firewall changes.
                bootstrap.terminate()
                bootstrap.wait(timeout=5)
        until(lambda: progress(ids['A'], 1, .20), 'initial progress before late join')
        receivers['E'] = receive('E', args.relay_only)
        until(lambda: len(identities()) == 5, 'late receiver E joined during transfer')
        ids['E'] = identities()[-1]
        if args.transport != 'relay':
            until(lambda: any(r['receiver'] == ids['A'] and r.get('transport') == 'tailcat-direct' for r in rows()), 'actual Tailcat direct path A', timeout=15)
        if args.drop:
            if not args.drop_helper:
                before = until(lambda: progress(ids['A'], 1, .45), 'A reaches 45%')
                assert .4 <= int(before['sent']) / int(before['total']) <= .7, 'cut outside 40..70%'
                receivers['A'].kill()
                receivers['A'].wait(timeout=5)
                until(lambda: any(r['receiver'] == ids['A'] and r['state'] == 'disconnected' for r in rows()), 'A disconnect cleanup')
                receivers['A'] = receive('A', args.relay_only)
            recovered = until(lambda: progress(ids['A'], 2, .01), 'A recovered as same identity over relay')
            assert recovered.get('transport') == 'croc-relay' and int(recovered['recovered']) > 0
        for p in receivers.values():
            wait_ok(p)
        wait_ok(source)
        final_rows = rows()
        if args.transport == 'auto':
            assert any(r['receiver'] == ids['C'] and r.get('transport') == 'croc-relay' for r in final_rows), 'offline bootstrap did not fall back to authenticated relay'
        result = {}
        for name, ident in ids.items():
            final = next(r for r in reversed(final_rows) if r['receiver'] == ident and r['state'] == 'completed')
            assert int(final['verified']) == args.mib << 20
            assert int(final['attempt']) == (2 if name == 'A' and args.drop else 1), 'healthy receiver restarted'
            with (root / name / 'payload.bin').open('rb') as f:
                assert hashlib.file_digest(f, 'sha256').hexdigest() == expected
            result[name] = {k: final[k] for k in ('attempt', 'sent', 'recovered', 'verified', 'total')}
            # Phase04 has no route telemetry; relay is explicitly requested and
            # is its only multi data transport, rather than an inferred path.
            result[name]['transport'] = final.get('transport', 'croc-relay' if args.transport == 'relay' else 'unknown')
        samples = metrics(root / 'sender.log')
        final = samples[-1]
        assert int(final['queue_chunks']) == int(final['inflight_chunks']) == 0
        seconds = finished['sender'] - started['sender']
        budget = rate_bytes(args.rate)
        assert not budget or int(final['payload_bytes']) <= 65536 + budget * seconds + 1
        report = dict(platform=platform.platform(), transport=args.transport, drop_restart=args.drop and not bool(args.drop_helper), automatic_data_drop=bool(args.drop_helper), receivers=5, MiB_per_receiver=args.mib,
                      wall_seconds=seconds, aggregate_useful_MiB_per_second=5 * args.mib / seconds,
                      sender_peak_rss_bytes=peaks.get('sender', {}).get('rss_bytes'),
                      sender_sampled_cpu_seconds=cpu.get('sender'), peak_sender_goroutines=max(int(m['goroutines']) for m in samples),
                      peak_sender_heap_bytes=max(int(m['heap_bytes']) for m in samples), final_metrics=final,
                      endpoints=result, sha256=expected, verified_receivers=5,
                      conditions=('five local receiver processes; compression disabled; CPU/RSS sampled 50ms; ' +
                                  ('all explicit croc relay' if args.transport == 'relay' else
                                   'A/D direct before private TLS DERP shutdown; C falls back after bootstrap unavailable; B/E relay-only')),
                      binary_sha256=hashlib.sha256(Path(args.binary).read_bytes()).hexdigest(), args=vars(args))
        Path(args.output).parent.mkdir(parents=True, exist_ok=True)
        Path(args.output).write_text(json.dumps(report, indent=2) + '\n')
        print('PASS: five real receivers, late join, SHA256 match; independent transport and bounded upload')
        if args.drop:
            print('PASS: A direct path lost, stable identity resumed via relay; B/C/D/E stayed on attempt 1')
        for name, row in result.items():
            print(name, ' '.join(f'{k}={v}' for k, v in row.items()))
        print('SHA256', expected)
        print(f'wall={seconds:.3f}s aggregate={5 * args.mib / seconds:.3f}MiB/s')
    except Exception:
        if source:
            print('SANITIZED sender tail:\n' + safe_log(source), flush=True)
        for p in processes:
            if p.fixture_name in ('A', 'C', 'tls-derp'):
                print('SANITIZED ' + p.fixture_name + ' tail:\n' + safe_log(p), flush=True)
        raise
    finally:
        for p in reversed(processes):
            if p.poll() is None:
                p.terminate()
                try:
                    p.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    p.kill()
                    p.wait(timeout=5)
        sampling_stop.set()
        sampler.join(timeout=2)
        assert not sampler.is_alive(), 'resource sampler leaked'
        for log in logs:
            log.close()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--binary', required=True)
    parser.add_argument('--relay-only', required=True)
    parser.add_argument('--fixture', required=True)
    parser.add_argument('--transport', choices=['auto', 'relay'], default='auto')
    parser.add_argument('--mib', type=int, default=16)
    parser.add_argument('--rate', default='8MiB/s')
    parser.add_argument('--per-receiver-rate', default='4m')
    parser.add_argument('--drop', action='store_true')
    parser.add_argument('--drop-helper', help='compiled croc test binary for automatic native data-plane interruption')
    parser.add_argument('--timeout', type=float, default=180)
    parser.add_argument('--output', required=True)
    args = parser.parse_args()
    if args.drop_helper:
        args.drop = True
        args.drop_helper = str(Path(args.drop_helper).resolve())
    if not 1 <= args.mib <= 800 or not 0 < args.timeout <= 540:
        parser.error('fixture 1..800 MiB; timeout 0..540 seconds')
    for key in ('binary', 'relay_only', 'fixture', 'output'):
        setattr(args, key, str(Path(getattr(args, key)).resolve()))
    with tempfile.TemporaryDirectory(prefix='croc-transport-') as tmp:
        run(args, Path(tmp))


if __name__ == '__main__':
    main()
