"""Real private-relay processes: consecutive churn, crash/resume, source loss.

No secrets in argv/reports. Each case has a wall deadline and owns its children.
"""
import argparse
import hashlib
import json
import os
from pathlib import Path
import platform
import secrets
import socket
import subprocess
import tempfile
import time


def run_case(binary, payload, mode, timeout, previous=None):
    code, password = 'm3-' + secrets.token_hex(32), secrets.token_hex(32)
    started = time.monotonic()
    deadline = started + timeout
    children, logs, killed = [], [], set()
    with tempfile.TemporaryDirectory(prefix='croc-mesh-resilience-') as temp:
        root = Path(temp)

        def start(name, argv, executable=None):
            env = os.environ.copy()
            for key in ('CROC_SECRET', 'CROC_PASS', 'CROC_RELAY', 'CROC_RELAY6', 'LOGGER'):
                env.pop(key, None)
            env.update(CROC_SECRET=code, CROC_PASS=password, CROC_NO_UPDATE_CHECK='1')
            log = (root / (name + '.log')).open('wb')
            logs.append(log)
            child = subprocess.Popen([executable or binary, *argv], cwd=root, env=env,
                                     stdin=subprocess.DEVNULL, stdout=log, stderr=log)
            children.append(child)
            return child

        def text(name):
            return (root / (name + '.log')).read_text(errors='replace')

        def stats(name):
            rows = [json.loads(line[len('mesh_transfer '):])['stats']
                    for line in text(name).splitlines() if line.startswith('mesh_transfer ')]
            return rows[-1] if rows else {}

        def wait_for(predicate, label, expected_failure=None):
            while time.monotonic() < deadline:
                if predicate():
                    return
                for child in children:
                    if child not in killed and child is not expected_failure and child.poll() not in (None, 0):
                        raise AssertionError(label + ': unexpected child failure; private logs suppressed')
                time.sleep(.025)
            raise AssertionError('deadline: ' + label)

        def crash(child):
            if child.poll() is not None:
                raise AssertionError('fault target already exited')
            killed.add(child)
            child.kill()  # real abrupt exit: no Leave or checkpoint-close hook
            child.wait(timeout=5)

        def verified(name):
            return 'Mesh file verified and published' in text(name)

        def check_file(directory):
            actual = root / directory / 'payload.bin'
            with actual.open('rb') as file:
                got = hashlib.file_digest(file, 'sha256').hexdigest()
            if got != expected:
                raise AssertionError('assembled SHA256 mismatch')
            if list((root / directory).glob('.croc-mesh-part-*')):
                raise AssertionError('partial survived successful publish')
            if list((root / directory / '.croc-mesh-resume').glob('*.checkpoint')):
                raise AssertionError('checkpoint survived successful publish')

        try:
            sockets = [socket.socket(), socket.socket()]
            for sock in sockets:
                sock.bind(('127.0.0.1', 0))
            ports = [sock.getsockname()[1] for sock in sockets]
            for sock in sockets:
                sock.close()
            address = f'127.0.0.1:{ports[0]}'
            start('relay', ['relay', '--host', '127.0.0.1', '--ports', ','.join(map(str, ports)),
                            '--source-join-limit', '256', '--max-pending-handshakes', '128',
                            '--max-pending-handshakes-per-source', '128'])

            def relay_ready():
                try:
                    with socket.create_connection(('127.0.0.1', ports[0]), timeout=.2):
                        return True
                except OSError:
                    return False

            wait_for(relay_ready, 'private relay')
            source = root / 'payload.bin'
            source.write_bytes(payload)
            expected = hashlib.sha256(payload).hexdigest()
            common = ['--relay', address, '--no-update-check', 'mesh-transfer']
            sender = [*common, '--listen', str(source), '--max-peers', '5', '--duration', '90s']
            rate = '256KiB/s' if mode == 'sender_restart' else '8MiB/s'
            a = start('A', [*sender, '--max-upload-rate', rate])
            wait_for(lambda: 'Mesh transfer ready:' in text('A'), 'source readiness')
            receiver = ['--continue-peers', '--duration', '75s']
            seed = ['--max-upload-rate', '512KiB/s']
            if mode == 'sender_restart':
                args = [*common, '--out', str(root / 'C'), '--duration', '75s']
                c = start('C1', args)
                wait_for(lambda: stats('C1').get('verified_chunks', 0) >= 10, 'partial before restart')
                crash(c)
                crash(a)
                code = 'm3-' + secrets.token_hex(32)
                start('A2', [*sender, '--max-upload-rate', '8MiB/s'])
                wait_for(lambda: 'Mesh transfer ready:' in text('A2'), 'fresh room')
                start('C2', args)
                wait_for(lambda: verified('C2'), 'automatic resume under new invitation')
                final = stats('C2')
                if not 0 < final['recovered_bytes'] < len(payload):
                    raise AssertionError('receiver did not reuse the previous room’s verified bytes')
                if final['recovered_bytes'] + final['bytes_from_sender'] != len(payload):
                    raise AssertionError('sender did not send exactly the missing verified payload')
                check_file('C')
                return dict(case=mode, sha256=expected, final=final)
            if mode == 'previous_phase03':
                old = start('old-peer', [*common, '--out', str(root / 'old-peer'), '--duration', '15s', '--seed'], previous)
                wait_for(lambda: old.poll() is not None, 'historical client rejected by group room', expected_failure=old)
                if old.returncode == 0 or 'Mesh transfer admitted' in text('old-peer') or (root / 'old-peer' / 'payload.bin').exists():
                    raise AssertionError('historical client unexpectedly entered a group room')
                return dict(case=mode, sha256=expected, old_client_rejected=True,
                            previous_binary_sha256=hashlib.sha256(Path(previous).read_bytes()).hexdigest())
            if mode != 'insufficient':
                b = start('B', [*common, '--out', str(root / 'B'), *receiver, *seed])
                wait_for(lambda: verified('B'), 'B verified seed')
                check_file('B')
            if mode == 'churn_resume':
                d = start('D', [*common, '--out', str(root / 'D'), *receiver, *seed])
                wait_for(lambda: verified('D'), 'D verified seed')
                check_file('D')
            c = start('C1', [*common, '--out', str(root / 'C'), *receiver, '--peer-grace', '10s'])
            if mode == 'churn_resume':
                wait_for(lambda: stats('C1').get('verified_chunks', 0) >= 20, 'C partial before abrupt crash')
                before = stats('C1')
                crash(c)
                partials = list((root / 'C').glob('.croc-mesh-part-*'))
                if len(partials) != 1:
                    raise AssertionError('crash did not preserve bounded resume state')
                # The fixture has no all-zero chunks. Change a byte in a chunk that was written.
                with partials[0].open('r+b') as file:
                    for offset in range(0, len(payload), 32768):
                        chunk = file.read(32768)
                        if chunk and chunk == payload[offset:offset + 32768]:
                            file.seek(offset)
                            file.write(bytes([chunk[0] ^ 1]))
                            break
                    else:
                        raise AssertionError('no intact chunk in partial file')
                c = start('C2', [*common, '--out', str(root / 'C'), *receiver, '--peer-grace', '10s'])
                wait_for(lambda: stats('C2').get('recovered_bytes', 0) > 0, 'rehash and fresh admission')
                wait_for(lambda: stats('C2').get('verified_chunks', 0) >= 40 and
                         stats('B').get('payload_bytes_sent', 0) > 0, 'B departure at40percent')
                at_b = stats('C2')['verified_chunks']
                crash(b)
                wait_for(lambda: stats('C2').get('verified_chunks', 0) >= 60 and
                         stats('D').get('payload_bytes_sent', 0) > 0, 'D departure at60percent')
                at_d = stats('C2')['verified_chunks']
                crash(d)
                wait_for(lambda: verified('C2'), 'C failover to sender')
                result = dict(before_crash=before, final=stats('C2'),
                              B_left_at_verified_chunks=at_b, D_left_at_verified_chunks=at_d,
                              corrupted_partial_revalidated=True)
                if result['final']['bytes_from_sender'] <= 0 or result['final']['bytes_from_peers'] <= 0:
                    raise AssertionError('did not exercise both peer data and sender failover')
                if result['final']['bytes_from_sender'] + result['final']['bytes_from_peers'] + result['final']['recovered_bytes'] != len(payload):
                    raise AssertionError('resume unique-byte accounting mismatch')
                check_file('C')
            elif mode == 'source_offline':
                wait_for(lambda: stats('C1').get('verified_chunks', 0) >= 8, 'live peer DATA before source loss')
                at_loss = stats('C1')['verified_chunks']
                crash(a)
                wait_for(lambda: verified('C1'), 'completion using existing authorized peer lease')
                result = dict(source_left_at_verified_chunks=at_loss, final=stats('C1'))
                if result['final']['bytes_from_sender'] != 0 or result['final']['bytes_from_peers'] != len(payload):
                    raise AssertionError('source-offline case did not complete entirely from peer')
                check_file('C')
            else:
                wait_for(lambda: 'Mesh transfer admitted' in text('C1'), 'C admitted before source loss')
                crash(a)
                wait_for(lambda: c.poll() is not None, 'bounded insufficient availability', expected_failure=c)
                if c.returncode == 0 or 'insufficient availability' not in text('C1'):
                    raise AssertionError('missing explicit insufficient availability failure')
                if (root / 'C' / 'payload.bin').exists():
                    raise AssertionError('unverified file published')
                result = dict(expected_error='insufficient availability', published=False)
            for name in ('B', 'D', 'C1', 'C2'):
                if (root / (name + '.log')).exists():
                    log = text(name)
                    if code in log or password in log or address in log:
                        raise AssertionError('receiver log privacy regression')
            return dict(case=mode, file_bytes=len(payload), chunks=100, sha256=expected,
                        wall_seconds=time.monotonic()-started, **result)
        finally:
            for child in reversed(children):
                if child.poll() is None:
                    child.terminate()
                    try:
                        child.wait(timeout=5)
                    except subprocess.TimeoutExpired:
                        child.kill()
                        child.wait(timeout=5)
            for log in logs:
                log.close()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--binary', required=True)
    parser.add_argument('--output', required=True)
    parser.add_argument('--timeout', type=float, default=85)
    parser.add_argument('--previous', help='actual phase03 binary for group compatibility rejection')
    parser.add_argument('--interop-only', action='store_true')
    args = parser.parse_args()
    if not 40 <= args.timeout <= 90:
        parser.error('timeout must be40..90seconds per case')
    binary = str(Path(args.binary).resolve())
    if args.interop_only and not args.previous:
        parser.error('--interop-only requires --previous')
    previous = str(Path(args.previous).resolve()) if args.previous else None
    payload = hashlib.shake_256(b'croc mesh phase04 resilience binary fixture').digest(100*32768-19)
    modes = [] if args.interop_only else ['churn_resume', 'source_offline', 'insufficient', 'sender_restart']
    if previous:
        modes.append('previous_phase03')
    results = [run_case(binary, payload, mode, args.timeout, previous) for mode in modes]
    report = dict(platform=platform.platform(), binary_sha256=hashlib.sha256(Path(binary).read_bytes()).hexdigest(),
                  metric='verified uncompressed file payload bytes; excludes wire overhead', cases=results)
    output = Path(args.output)
    output.parent.mkdir(parents=True, exist_ok=True)
    output.write_text(json.dumps(report, indent=2)+'\n')
    print('PASS:', ', '.join(modes))
    print('SHA256', results[0]['sha256'])
    if modes[0] == 'churn_resume':
        print('recovered_bytes', results[0]['final']['recovered_bytes'])


if __name__ == '__main__':
    main()
