"""Real private relay + sender authority + three independent mesh control CLIs.

No file data plane in phase02. Secrets are environment-only; logs are checked
without printing invitations, peer identities, addresses or credentials.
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


def run(args):
    binary = str(Path(args.binary).resolve())
    code, password = 'm2-' + secrets.token_hex(32), secrets.token_hex(32)
    processes, logs = [], []
    start = time.monotonic()
    deadline = start + args.timeout
    with tempfile.TemporaryDirectory(prefix='croc-mesh-control-') as temp:
        root = Path(temp)

        def launch(name, argv, invitation=code, cwd=None):
            env = os.environ.copy()
            for key in ('CROC_SECRET', 'LOGGER', 'CROC_RELAY', 'CROC_RELAY6', 'CROC_PASS'):
                env.pop(key, None)
            env.update(CROC_NO_UPDATE_CHECK='1', CROC_PASS=password, CROC_SECRET=invitation)
            log = (root / (name + '.log')).open('wb')
            logs.append(log)
            process = subprocess.Popen([binary, *argv], cwd=cwd or root, env=env,
                                       stdin=subprocess.DEVNULL, stdout=log, stderr=log)
            processes.append(process)
            return process

        def text(name):
            return (root / (name + '.log')).read_text(errors='replace')

        def until(predicate, description):
            while time.monotonic() < deadline:
                if predicate():
                    return
                if any(p.poll() not in (None, 0) for p in processes):
                    raise AssertionError('child failed during ' + description + '; no secret logs printed')
                time.sleep(.05)
            raise AssertionError('deadline: ' + description)

        try:
            held = [socket.socket(), socket.socket()]
            for sock in held:
                sock.bind(('127.0.0.1', 0))
            ports = [sock.getsockname()[1] for sock in held]
            for sock in held:
                sock.close()
            relay = launch('relay', ['relay', '--host', '127.0.0.1', '--ports', ','.join(map(str, ports)),
                                    '--source-join-limit', '256', '--max-pending-handshakes', '128',
                                    '--max-pending-handshakes-per-source', '128'])
            address = f'127.0.0.1:{ports[0]}'

            def ready():
                try:
                    with socket.create_connection(('127.0.0.1', ports[0]), timeout=.2):
                        return True
                except OSError:
                    return False

            until(ready, 'private relay readiness')
            payload = hashlib.shake_256(b'croc-mesh-control-phase02').digest(65541)
            source = root / 'manifest-source.bin'
            source.write_bytes(payload)
            fixture_sha = hashlib.sha256(payload).hexdigest()
            common = ['--relay', address, '--no-update-check', 'mesh-control']
            authority = launch('authority', [*common, '--listen', str(source), '--duration', '25s', '--max-peers', '3'])
            until(lambda: 'Mesh control ready:' in text('authority'), 'sender authority readiness')
            nodes = []
            directories = []
            for index in range(3):
                directory = root / ('peer-' + str(index))
                directory.mkdir()
                directories.append(directory)
                flags = ['--duration', '12s', '--max-peers', '3', '--expect-peers', '2']
                if index == 0:
                    flags += ['--seed', '--stop-seed-after', '5s']
                nodes.append(launch('peer-' + str(index), [*common, *flags], cwd=directory))
                until(lambda i=index: 'Mesh control admitted' in text('peer-' + str(i)), 'participant admission')

            pattern = re.compile(r'mesh_control peers=(\d+) links=(\d+) pings=(\d+) metadata=(\d+) seed=(true|false) failures=(\d+)')

            def samples(index):
                return [dict(peers=int(m[0]), links=int(m[1]), pings=int(m[2]), metadata=int(m[3]), seed=m[4] == 'true', failures=int(m[5]))
                        for m in pattern.findall(text('peer-' + str(index)))]

            until(lambda: all(any(s['peers'] == s['links'] == 2 and s['pings'] >= 2 and s['metadata'] >= 2
                                 for s in samples(i)) for i in range(3)), 'three peers with confirmed pairwise metadata and heartbeat')
            until(lambda: 'Mesh seed permission revoked; membership retained' in text('peer-0') and
                  any(not s['seed'] and s['links'] == 2 and s['metadata'] >= 2 for s in samples(0)), 'seed revocation without losing membership')
            wrong = launch('wrong-secret', [*common, '--duration', '2s'], invitation='m2-' + secrets.token_hex(32))
            if wrong.wait(timeout=5) == 0 or 'Mesh control admitted' in text('wrong-secret'):
                raise AssertionError('wrong invitation admitted')
            # It is an expected rejection, so remove it from the generic child failure check.
            processes.remove(wrong)
            for node in nodes:
                if node.wait(timeout=max(1, deadline - time.monotonic())) != 0:
                    raise AssertionError('participant failed; no secret logs printed')
            if any(list(directory.iterdir()) for directory in directories):
                raise AssertionError('phase02 unexpectedly wrote receiver files')
            if source.read_bytes() != payload:
                raise AssertionError('manifest source changed')
            for index in range(3):
                log = text('peer-' + str(index))
                if code in log or password in log or address in log or re.search(r'\b[0-9a-f]{64}\b', log):
                    raise AssertionError('participant status leaked sensitive identifiers')
                if any(s['failures'] for s in samples(index)):
                    raise AssertionError('pair setup failed')
            report = dict(platform=platform.platform(), peers=3, confirmed_pair_links=3,
                          peer_samples=[samples(i) for i in range(3)], sender_authority=True,
                          wrong_invitation_rejected=True, seed_revoked_membership_retained=True,
                          file_bytes_exchanged_between_peers=0, receiver_files_created=0,
                          fixture_sha256=fixture_sha, fixture_hash_is_not_transfer_proof=True,
                          binary_sha256=hashlib.sha256(Path(binary).read_bytes()).hexdigest(),
                          wall_seconds=time.monotonic() - start)
            output = Path(args.output)
            output.parent.mkdir(parents=True, exist_ok=True)
            output.write_text(json.dumps(report, indent=2) + '\n')
            print('PASS: three real CLI peers, three distinct confirmed pair links, authenticated metadata/heartbeat')
            print('PASS: wrong invitation rejected; seed revoked with membership retained; zero receiver files')
            print('Fixture SHA256 (manifest only, no file transfer):', fixture_sha)
        finally:
            for process in reversed(processes):
                if process.poll() is None:
                    process.terminate()
                    try:
                        process.wait(timeout=5)
                    except subprocess.TimeoutExpired:
                        process.kill()
                        process.wait(timeout=5)
            for log in logs:
                log.close()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--binary', required=True)
    parser.add_argument('--output', required=True)
    parser.add_argument('--timeout', type=float, default=60)
    args = parser.parse_args()
    if not 30 <= args.timeout <= 180:
        parser.error('timeout must be 30..180 seconds')
    run(args)


if __name__ == '__main__':
    main()
