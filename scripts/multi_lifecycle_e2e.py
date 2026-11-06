"""Real lifecycle demo: stagger B/C/D, disconnect C, join E, verify B/D/E.

python scripts/multi_lifecycle_e2e.py --binary bin/croc-phase2.exe
All network traffic uses a private loopback relay; each wait has a deadline.
"""
import argparse
import hashlib
import os
from pathlib import Path
import re
import secrets
import socket
import subprocess
import tempfile
import time


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--binary', required=True)
    args = parser.parse_args()
    binary = str(Path(args.binary).resolve())
    with tempfile.TemporaryDirectory(prefix='croc-lifecycle-') as tmp:
        root = Path(tmp)
        ports = []
        for _ in range(2):
            with socket.socket() as sock:
                sock.bind(('127.0.0.1', 0))
                ports.append(sock.getsockname()[1])
        address = f'127.0.0.1:{ports[0]}'
        processes, logs = [], []
        code = 'm1-' + secrets.token_hex(32)

        def launch(name, arguments, invitation=None):
            env = os.environ.copy()
            for key in ('CROC_SECRET', 'LOGGER', 'CROC_STORE_TOKEN'):
                env.pop(key, None)
            env['CROC_NO_UPDATE_CHECK'] = '1'
            if invitation:
                env['CROC_SECRET'] = invitation
            log = open(root / f'{name}.log', 'wb')
            logs.append(log)
            process = subprocess.Popen([binary, *arguments], cwd=root, env=env,
                                       stdin=subprocess.DEVNULL, stdout=log, stderr=log)
            processes.append(process)
            return process

        def text():
            return (root / 'sender.log').read_text(errors='replace')

        def until(predicate, description, timeout=20):
            deadline = time.monotonic() + timeout
            while time.monotonic() < deadline:
                if predicate():
                    return
                time.sleep(.05)
            raise AssertionError(f'timed out: {description}')

        def joined():
            return list(dict.fromkeys(re.findall(r'receiver=(\w+) state=pending', text())))

        def receiver(name):
            dest = root / name
            dest.mkdir()
            return launch(name, [*common, '--out', str(dest)], code)

        common = ['--relay', address, '--yes', '--ignore-stdin', '--disable-clipboard']
        try:
            launch('relay', ['relay', '--host', '127.0.0.1', '--ports', ','.join(map(str, ports))])
            def ready():
                try:
                    with socket.create_connection(('127.0.0.1', ports[0]), timeout=.2):
                        return True
                except OSError:
                    return False
            until(ready, 'relay startup')
            source = root / 'source'
            source.mkdir()
            (source / 'binary.bin').write_bytes(bytes(range(256)) * 24576)
            for index in range(4):
                (source / f'small-{index}.txt').write_bytes(f'lifecycle {index}\n'.encode() * 101)
            paths = sorted(source.iterdir())
            expected = {p.name: hashlib.sha256(p.read_bytes()).hexdigest() for p in paths}
            sender = launch('sender', [*common, '--throttleUpload', '1m', 'send', '--multi',
                                      '--max-receivers', '3', '--multi-until', '3',
                                      '--multi-duration', '1m', *map(str, paths)], code)
            until(lambda: 'Multi session ready' in text(), 'sender ready')
            b = receiver('B')
            until(lambda: len(joined()) == 1, 'B joined')
            c = receiver('C')
            until(lambda: len(joined()) == 2, 'C joined')
            d = receiver('D')
            until(lambda: len(joined()) == 3, 'D joined')
            cid = joined()[1]
            until(lambda: re.search(f'receiver={cid} state=transferring .*sent=[1-9]', text()), 'C sending real payload')
            # Abrupt process termination exercises disconnect, not a synthetic error.
            c.kill()
            c.wait(timeout=5)
            until(lambda: f'receiver={cid} state=disconnected' in text(), 'C disconnected and slot reclaimed')
            assert d.poll() is None, 'D did not remain active after C disconnected'
            e = receiver('E')
            until(lambda: len(joined()) == 4, 'fourth receiver joined')
            assert d.poll() is None, 'fourth receiver did not join during D transfer'
            for name, process in [('B', b), ('D', d), ('E', e)]:
                assert process.wait(timeout=35) == 0, f'{name} failed'
                for filename, digest in expected.items():
                    assert hashlib.sha256((root / name / filename).read_bytes()).hexdigest() == digest
            assert sender.wait(timeout=10) == 0, 'sender completion policy failed'
            output = text()
            assert output.count('state=completed') == 3, 'wrong completion count'
            assert 'DATA RACE' not in output, 'race detector failure'
            # Default progress rows contain neither room tokens nor peer addresses.
            rows = [line for line in output.splitlines() if line.startswith('receiver=')]
            for row in rows:
                assert code not in row and address not in row
            for ident in joined():
                progress = next((row for row in rows if f'receiver={ident} state=transferring' in row), None)
                terminal = next(row for row in reversed(rows) if f'receiver={ident}' in row)
                if progress:
                    print(progress)
                print(terminal)
            print('PASS: staggered B/C/D, C disconnected, E joined during D; B/D/E SHA-256 match')
            for filename, digest in expected.items():
                print(f'SHA256 {filename} {digest}')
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


if __name__ == '__main__':
    main()
