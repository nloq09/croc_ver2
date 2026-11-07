"""Measure real A->B->C file payload and an independent no-seeding baseline.

Each case owns a private relay and three separate CLI processes. No public
services, no synthetic payload counters, and no plaintext/secret logs printed.
"""
import argparse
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


def run_case(binary, payload, seed, timeout):
    children, logs = [], []
    code, password = 'm3-' + secrets.token_hex(32), secrets.token_hex(32)
    started = time.monotonic()
    deadline = started + timeout
    with tempfile.TemporaryDirectory(prefix='croc-mesh-exchange-') as temp:
        root = Path(temp)

        def start(name, argv):
            env = os.environ.copy()
            for key in ('CROC_SECRET', 'CROC_PASS', 'CROC_RELAY', 'CROC_RELAY6', 'LOGGER'):
                env.pop(key, None)
            env.update(CROC_SECRET=code, CROC_PASS=password, CROC_NO_UPDATE_CHECK='1')
            log = (root / (name + '.log')).open('wb')
            logs.append(log)
            child = subprocess.Popen([binary, *argv], cwd=root, env=env, stdin=subprocess.DEVNULL,
                                     stdout=log, stderr=log)
            children.append(child)
            return child

        def text(name):
            return (root / (name + '.log')).read_text(errors='replace')

        def wait_for(predicate, label):
            while time.monotonic() < deadline:
                if predicate():
                    return
                if any(child.poll() not in (None, 0) for child in children):
                    raise AssertionError(label + ': child failed; secret logs suppressed')
                time.sleep(.04)
            raise AssertionError('deadline: ' + label)

        def stats(name):
            rows = []
            for line in text(name).splitlines():
                if line.startswith('mesh_transfer '):
                    rows.append(json.loads(line[len('mesh_transfer '):])['stats'])
            return rows[-1] if rows else None

        try:
            held = [socket.socket(), socket.socket()]
            for sock in held:
                sock.bind(('127.0.0.1', 0))
            ports = [sock.getsockname()[1] for sock in held]
            for sock in held:
                sock.close()
            address = f'127.0.0.1:{ports[0]}'
            start('relay', ['relay', '--host', '127.0.0.1', '--ports', ','.join(map(str, ports)),
                            '--source-join-limit', '256', '--max-pending-handshakes', '128',
                            '--max-pending-handshakes-per-source', '128'])

            def ready():
                try:
                    with socket.create_connection(('127.0.0.1', ports[0]), timeout=.2):
                        return True
                except OSError:
                    return False

            wait_for(ready, 'private relay')
            source = root / 'payload.bin'
            source.write_bytes(payload)
            expected = hashlib.sha256(payload).hexdigest()
            common = ['--relay', address, '--no-update-check', 'mesh-transfer']
            sender = start('A', [*common, '--listen', str(source), '--max-peers', '2', '--duration', '60s'])
            wait_for(lambda: 'Mesh transfer ready:' in text('A'), 'sender readiness')
            flags = ['--seed'] if seed else []
            receiver_b = start('B', [*common, '--out', str(root / 'B'), '--duration', '35s', *flags])
            wait_for(lambda: 'Mesh file verified and published' in text('B'), 'A to B verified file')
            receiver_c = start('C', [*common, '--out', str(root / 'C'), '--duration', '30s'])
            wait_for(lambda: 'Mesh file verified and published' in text('C'), 'C assembled verified file')
            if receiver_c.wait(timeout=5) != 0:
                raise AssertionError('C failed after publication')
            for name in ('B', 'C'):
                with (root / name / 'payload.bin').open('rb') as file:
                    if hashlib.file_digest(file, 'sha256').hexdigest() != expected:
                        raise AssertionError('wrong assembled SHA256')
                if any(path.name.startswith('.croc-mesh-part-') for path in (root / name).iterdir()):
                    raise AssertionError('staged file left after successful publication')
            b, c = stats('B'), stats('C')
            required_source = b['bytes_from_sender'] + c['bytes_from_sender']
            wait_for(lambda: stats('A') and stats('A')['payload_bytes_sent'] >= required_source,
                     'settled measured source writes')
            if seed:
                wait_for(lambda: stats('B')['payload_bytes_sent'] >= c['bytes_from_peers'], 'settled B to C writes')
            a, b = stats('A'), stats('B')
            if b['bytes_from_sender'] != len(payload) or c['bytes_from_sender'] + c['bytes_from_peers'] != len(payload):
                raise AssertionError('unique payload accounting mismatch')
            expected_chunks = (len(payload) + 32767) // 32768
            if b['verified_chunks'] != expected_chunks or c['verified_chunks'] != expected_chunks:
                raise AssertionError('verified chunk count mismatch')
            for name in ('B', 'C'):
                log = text(name)
                if code in log or password in log or address in log or re.search(r'\b[0-9a-f]{64}\b', log):
                    raise AssertionError('receiver status leaked private identifiers')
            if not seed and c['bytes_from_peers'] != 0:
                raise AssertionError('non-seeding baseline used peer payload')
            if not seed and a['payload_bytes_sent'] != 2 * len(payload):
                raise AssertionError('baseline source payload mismatch')
            if seed and (c['bytes_from_peers'] <= 0 or b['payload_bytes_sent'] < c['bytes_from_peers']):
                raise AssertionError('no measured live B to C payload')
            return dict(seed_enabled=seed, file_bytes=len(payload), chunks=expected_chunks,
                        sha256=expected, A=a, B=b, C=c, peer_bytes_received=c['bytes_from_peers'],
                        wall_seconds=time.monotonic() - started)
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
    parser.add_argument('--timeout', type=float, default=70)
    args = parser.parse_args()
    if not 30 <= args.timeout <= 90:
        parser.error('timeout must be 30..90 seconds per case')
    binary = str(Path(args.binary).resolve())
    payload = hashlib.shake_256(b'croc mesh phase03 binary fixture').digest(100 * 32768 - 13)
    mesh = run_case(binary, payload, True, args.timeout)
    baseline = run_case(binary, payload, False, args.timeout)
    saved = baseline['A']['payload_bytes_sent'] - mesh['A']['payload_bytes_sent']
    if saved <= 0:
        raise AssertionError('no measured sender payload savings in this scenario')
    report = dict(platform=platform.platform(), mesh=mesh, baseline=baseline,
                  peer_bytes_received=mesh['peer_bytes_received'], sender_bytes_saved=saved,
                  byte_metric='uncompressed file payload; excludes JSON/base64, AEAD and TCP overhead',
                  conditions='two receivers, B verified first then C joins; same fixture and private relay configuration',
                  binary_sha256=hashlib.sha256(Path(binary).read_bytes()).hexdigest())
    output = Path(args.output)
    output.parent.mkdir(parents=True, exist_ok=True)
    output.write_text(json.dumps(report, indent=2) + '\n')
    print('PASS: A to B, real B to C DATA, 100 verified chunks, assembled SHA256 matches')
    print('peer_bytes_received', report['peer_bytes_received'])
    print('sender_bytes_saved', saved)
    print('SHA256', mesh['sha256'])


if __name__ == '__main__':
    main()
