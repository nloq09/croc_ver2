"""Build croc first; python scripts/single_relay_e2e.py --binary bin/croc.exe.

Real subprocess transfers through a private loopback relay, bounded by timeouts.
Logs and invitations stay in the temporary directory and are removed on exit.
"""
import argparse
import hashlib
import os
from pathlib import Path
import re
import socket
import subprocess
import tempfile
import time


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--binary', required=True)
    parser.add_argument('--relay-binary', help='optional unmodified stock croc relay')
    args = parser.parse_args()
    binary = str(Path(args.binary).resolve())
    relay_binary = str(Path(args.relay_binary).resolve()) if args.relay_binary else binary
    with tempfile.TemporaryDirectory(prefix='croc-single-') as tmp:
        root = Path(tmp)
        sockets = [socket.socket() for _ in range(2)]
        for sock in sockets:
            sock.bind(('127.0.0.1', 0))
        ports = [sock.getsockname()[1] for sock in sockets]
        for sock in sockets:
            sock.close()
        address = f'127.0.0.1:{ports[0]}'
        processes, logs = [], []

        def start(name, arguments, code=None):
            env = os.environ.copy()
            env.pop('CROC_SECRET', None)
            env.pop('LOGGER', None)
            env.pop('CROC_STORE_TOKEN', None)
            env['CROC_NO_UPDATE_CHECK'] = '1'
            if code:
                env['CROC_SECRET'] = code
            log = open(root / (name + '.log'), 'wb')
            logs.append(log)
            executable = relay_binary if name == 'relay' else binary
            process = subprocess.Popen([executable, *arguments], stdin=subprocess.DEVNULL,
                                       stdout=log, stderr=log, env=env, cwd=root)
            processes.append(process)
            process.croc_log_path = root / (name + '.log')
            return process

        def wait(process, name):
            result = process.wait(timeout=90)
            if result:
                tail = process.croc_log_path.read_text(errors='replace')[-5000:]
                tail = tail.replace(code, '[invitation]')
                tail = re.sub(r'\b[0-9a-fA-F]{64}\b', '[opaque]', tail)
                raise AssertionError(f'{name} exited {result}:\n{tail}')

        common = ['--relay', address, '--yes', '--ignore-stdin', '--disable-clipboard']
        try:
            start('relay', ['relay', '--host', '127.0.0.1', '--ports', ','.join(map(str, ports)), '--source-join-limit', '1024'])
            deadline = time.monotonic() + 10
            while True:
                try:
                    with socket.create_connection(('127.0.0.1', ports[0]), timeout=.2):
                        break
                except OSError:
                    if time.monotonic() > deadline:
                        raise TimeoutError('relay startup')
                    time.sleep(.05)
            source = root / 'source'
            source.mkdir()
            # Deterministic fixture so report hashes can be reproduced.
            (source / 'binary.bin').write_bytes(bytes(range(256)) * 16384)
            for index in range(12):
                (source / f'small-{index}.txt').write_bytes(f'file {index}\n'.encode() * 37)
            paths = sorted(source.iterdir())
            expected = {p.name: hashlib.sha256(p.read_bytes()).hexdigest() for p in paths}
            code = '1234-e2e-single'
            sender = start('sender', [*common, 'send', '--no-local', '--transport', 'relay', *map(str, paths)], code)
            deadline = time.monotonic() + 15
            while 'Sending' not in (root / 'sender.log').read_text(errors='replace'):
                if sender.poll() is not None or time.monotonic() > deadline:
                    raise AssertionError('sender did not become ready')
                time.sleep(.05)
            dest = root / 'output'
            dest.mkdir()
            receiver = start('receiver', [*common, '--out', str(dest)], code)
            wait(receiver, 'receiver')
            wait(sender, 'sender')
            for filename, digest in expected.items():
                actual = hashlib.sha256((dest / filename).read_bytes()).hexdigest()
                assert actual == digest, f'checksum mismatch: {filename}'
            print(f'PASS: one-to-one transfer, {len(paths)} files, all SHA-256 match')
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
