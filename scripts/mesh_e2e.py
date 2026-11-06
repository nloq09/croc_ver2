"""Mesh foundation: real sender -> two receivers over a private croc relay.

No peer discovery or receiver-to-receiver traffic. Stdlib only; bounded children,
private ephemeral invitations/passwords, SHA256 on every assembled destination.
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


def run(args, root):
    processes, logs, invitations = [], [], []
    password = secrets.token_hex(16)
    held = [socket.socket(), socket.socket()]
    for s in held:
        s.bind(('127.0.0.1', 0))
    ports = [s.getsockname()[1] for s in held]
    for s in held:
        s.close()
    address = f'127.0.0.1:{ports[0]}'
    common = ['--relay', address, '--yes', '--ignore-stdin', '--disable-clipboard']

    def start(name, binary, argv, code=None):
        env = os.environ.copy()
        for k in ('CROC_SECRET', 'CROC_STORE_TOKEN', 'LOGGER'):
            env.pop(k, None)
        env.update(CROC_PASS=password, CROC_NO_UPDATE_CHECK='1', CROC_CONFIG_DIR=str(root / (name + '-config')))
        if code:
            env['CROC_SECRET'] = code
        log = (root / (name + '.log')).open('wb')
        logs.append(log)
        p = subprocess.Popen([binary, *map(str, argv)], cwd=root, env=env,
                             stdin=subprocess.DEVNULL, stdout=log, stderr=log)
        p.mesh_log = root / (name + '.log')
        processes.append(p)
        return p

    def text(p):
        return p.mesh_log.read_text(errors='replace')

    def sanitized(p):
        s = text(p)[-5000:]
        for code in invitations:
            s = s.replace(code, '[invitation]')
        return re.sub(r'\b[0-9a-fA-F]{64}\b', '[opaque]', s)

    def until(predicate, description, seconds=15):
        end = time.monotonic() + seconds
        while time.monotonic() < end:
            if predicate():
                return
            time.sleep(.04)
        raise AssertionError('timeout: ' + description)

    def wait_ok(p):
        if p.wait(timeout=60):
            raise AssertionError('child failed:\n' + sanitized(p))

    try:
        relay = start('relay', args.binary, ['relay', '--host', '127.0.0.1', '--ports', ','.join(map(str, ports)), '--source-join-limit', '256'])
        def ready():
            try:
                with socket.create_connection(('127.0.0.1', ports[0]), timeout=.2):
                    return True
            except OSError:
                return False
        until(ready, 'private relay readiness')
        source = root / 'fixtures'
        (source / 'nested' / 'empty-dir').mkdir(parents=True)
        (source / 'payload.bin').write_bytes(hashlib.shake_256(b'croc-mesh-foundation-v1').digest((2 << 20) + 13))
        (source / 'nested' / 'tail.bin').write_bytes(hashlib.shake_256(b'croc-mesh-short-tail').digest(32768 + 5))
        (source / 'zero.bin').write_bytes(b'')
        (source / 'small.bin').write_bytes(bytes(range(256)) * 8 + b'\x00\xff\x80')
        files = sorted(p for p in source.rglob('*') if p.is_file())
        expected = {str(p.relative_to(root)).replace('\\', '/'): hashlib.sha256(p.read_bytes()).hexdigest() for p in files}
        chunks = sum((p.stat().st_size + 32767) // 32768 for p in files)
        cases = []
        modes = [('compressed', False, False), ('raw-existing-block', True, True)]
        region = root / 'region.json'
        if args.fixture:
            start('private-tls-derp', args.fixture, ['--output', region, '--lifetime', '3m'])
            until(lambda: region.exists() and region.stat().st_size > 0, 'private TLS DERP fixture')
            modes.extend([('hybrid-auto', False, False), ('tailcat-direct', False, False)])
        for label, no_compress, recover in modes:
            flags = [*common, *(['--no-compress'] if no_compress else [])]
            code = 'm1-' + secrets.token_hex(32)
            invitations.append(code)
            route = []
            if label in ('hybrid-auto', 'tailcat-direct'):
                # Auto may legitimately select relay when its five-second
                # deadline wins. Strict Tailcat proves the direct data path
                # separately, without changing production selection deadlines.
                mode = 'derp' if label == 'tailcat-direct' else 'auto'
                route = ['--transport', mode, '--tailcat-region', region]
            sender = start(label + '-source', args.binary,
                           [*flags, 'send', '--mesh', '--max-receivers', '2', '--multi-until', '2',
                            '--max-upload-rate', '2MiB/s', '--multi-duration', '1m', *route, source], code)
            until(lambda: 'Multi session ready' in text(sender), label + ' source ready')
            outputs, receivers = [], []
            for name in ('B', 'C'):
                dest = root / (label + '-' + name)
                dest.mkdir()
                if recover and name == 'B':
                    p = dest / 'fixtures' / 'payload.bin'
                    p.parent.mkdir()
                    original = (source / 'payload.bin').read_bytes()
                    p.write_bytes(original[:1 << 20] + b'\x00' * (len(original) - (1 << 20)))
                outputs.append(dest)
                receivers.append(start(label + '-' + name, args.binary, [*flags, '--out', dest], code))
            for receiver in receivers:
                wait_ok(receiver)
                assert f'Mesh manifest authenticated: files=4 chunks={chunks}' in text(receiver), 'authenticated mesh manifest missing'
                assert f'Mesh verified chunks={chunks}/{chunks}; whole-file SHA256 matched' in text(receiver), 'unverified completion'
            wait_ok(sender)
            assert len(re.findall(r' state=completed ', text(sender))) == 2, 'missing authenticated receipts'
            transports = re.findall(r' state=completed [^\n]*transport=([\w-]+)', text(sender))
            assert len(transports) == 2 and all(p in ('croc-relay', 'tailcat-direct', 'tailcat-derp') for p in transports)
            if label == 'tailcat-direct':
                assert transports == ['tailcat-direct', 'tailcat-direct'], 'native direct paths not used'
            if recover:
                assert 'recovered=1048576' in text(sender), 'existing block was not recovered'
            for dest in outputs:
                for name, digest in expected.items():
                    assert hashlib.sha256((dest / name).read_bytes()).hexdigest() == digest, name
                assert (dest / 'fixtures' / 'nested' / 'empty-dir').is_dir()
                assert not list((dest / '.croc-resume').glob('*.checkpoint')), 'completed recovery token retained'
            cases.append(dict(mode=label, verified_receivers=2, files_each=4, chunks_each=chunks, transports=transports))
            print(f'PASS: {label}, B/C authenticated manifest, {chunks} verified chunks each, all SHA256 match', flush=True)
        if args.previous:
            for label, sender_binary, receiver_binary in [
                ('default-new-to-phase05', args.binary, args.previous),
                ('default-phase05-to-new', args.previous, args.binary),
            ]:
                code = 'm1-' + secrets.token_hex(32)
                invitations.append(code)
                sender = start(label + '-source', sender_binary,
                               [*common, 'send', '--multi', '--multi-resume', '--multi-until', '1', source], code)
                until(lambda: 'Multi session ready' in text(sender), label + ' parent')
                dest = root / label
                dest.mkdir()
                receiver = start(label + '-receiver', receiver_binary, [*common, '--out', dest], code)
                wait_ok(receiver)
                wait_ok(sender)
                assert 'Mesh manifest authenticated' not in text(receiver), 'mesh silently enabled on ordinary multi'
                for name, digest in expected.items():
                    assert hashlib.sha256((dest / name).read_bytes()).hexdigest() == digest
                cases.append(dict(mode=label, verified_receivers=1, result='default multi SHA256 PASS'))
                print('PASS:', label, 'default multi SHA256; mesh remains opt-in', flush=True)
            code = 'm1-' + secrets.token_hex(32)
            invitations.append(code)
            sender = start('old-capability-source', args.binary,
                           [*common, 'send', '--mesh', '--multi-until', '1', '--multi-duration', '6s', source], code)
            until(lambda: 'Multi session ready' in text(sender), 'old-capability parent')
            dest = root / 'old-peer'
            dest.mkdir()
            receiver = start('old-peer', args.previous, [*common, '--out', dest], code)
            assert receiver.wait(timeout=15) != 0
            assert sender.wait(timeout=15) != 0
            assert 'mesh-v1' in text(sender) and 'upgrade' in text(sender), 'missing explicit capability error'
            assert not list(dest.rglob('*.bin')), 'old peer silently received mesh data'
            cases.append(dict(mode='actual-phase05-peer', result='clean mesh-v1 upgrade rejection'))
            print('PASS: actual pre-mesh receiver rejected with mesh-v1 upgrade error', flush=True)
        report = dict(platform=platform.platform(), cases=cases, sha256=expected,
                      conditions='private loopback croc relay; real CLI PAKE/AEAD; 32KiB mesh chunks; no receiver-to-receiver sharing',
                      binary_sha256=hashlib.sha256(Path(args.binary).read_bytes()).hexdigest())
        Path(args.output).parent.mkdir(parents=True, exist_ok=True)
        Path(args.output).write_text(json.dumps(report, indent=2) + '\n')
        for name, digest in expected.items():
            print('SHA256', name, digest)
    except Exception:
        for p in processes:
            print('SANITIZED child tail:\n' + sanitized(p), flush=True)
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
        for log in logs:
            log.close()


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--binary', required=True)
    parser.add_argument('--previous', help='actual frozen phase05 receiver, for capability rejection')
    parser.add_argument('--fixture', help='optional private TLS DERP fixture binary to verify mesh over native Tailcat direct')
    parser.add_argument('--output', required=True)
    args = parser.parse_args()
    for key in ('binary', 'output'):
        setattr(args, key, str(Path(getattr(args, key)).resolve()))
    if args.previous:
        args.previous = str(Path(args.previous).resolve())
    if args.fixture:
        args.fixture = str(Path(args.fixture).resolve())
    with tempfile.TemporaryDirectory(prefix='croc-mesh-') as tmp:
        run(args, Path(tmp))
