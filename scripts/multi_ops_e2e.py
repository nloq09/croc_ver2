"""Bounded, private-relay single compatibility and five-client relay restart.

--old must be an actual frozen pre-multi executable (not a feature-disabled build).
No public endpoints; no dependencies outside Python's standard library.
"""
import argparse
import hashlib
import json
import os
import platform
from pathlib import Path
import secrets
import re
import socket
import subprocess
import tempfile
import time


def run(args, root):
    processes, logs, cases = [], [], []
    password = secrets.token_hex(16)
    sockets = [socket.socket(), socket.socket()]
    for s in sockets:
        s.bind(('127.0.0.1', 0))
    ports = [s.getsockname()[1] for s in sockets]
    for s in sockets:
        s.close()
    address = f'127.0.0.1:{ports[0]}'
    common = ['--relay', address, '--relay6', '', '--yes', '--ignore-stdin', '--disable-clipboard']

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
        processes.append(p)
        return p

    def text(name):
        return (root / (name + '.log')).read_text(errors='replace')

    def until(predicate, description, seconds=15):
        end = time.monotonic() + seconds
        while time.monotonic() < end:
            if predicate():
                return
            time.sleep(.04)
        raise AssertionError('timeout: ' + description)

    def ready():
        try:
            with socket.create_connection(('127.0.0.1', ports[0]), timeout=.2):
                return True
        except OSError:
            return False

    def relay(name, binary):
        p = start(name, binary, ['relay', '--host', '127.0.0.1', '--ports', ','.join(map(str, ports))])
        until(ready, name + ' ready')
        return p

    try:
        service = relay('relay', args.binary)
        payload = root / 'compat.bin'
        payload.write_bytes(hashlib.shake_256(b'croc-phase05-compat').digest(1 << 20))
        digest = hashlib.sha256(payload.read_bytes()).hexdigest()
        for name, sender, receiver in [('old-old', args.old, args.old),
                                       ('new-old', args.binary, args.old),
                                       ('old-new', args.old, args.binary),
                                       ('new-new', args.binary, args.binary)]:
            code = '123456-' + secrets.token_hex(12)
            dest = root / name
            dest.mkdir()
            s = start(name + '-send', sender, [*common, 'send', '--no-local', '--transport', 'relay', payload], code)
            r = start(name + '-recv', receiver, [*common, '--out', dest], code)
            assert r.wait(timeout=25) == s.wait(timeout=25) == 0, name + ' failed'
            assert hashlib.sha256((dest / payload.name).read_bytes()).hexdigest() == digest
            cases.append(name + ': SHA256 PASS')
            print('PASS:', name, flush=True)
        if args.previous:
            dest = root / 'previous-multi'
            dest.mkdir()
            code = 'm1-' + secrets.token_hex(32)
            s = start('previous-send', args.binary, [*common, 'send', '--multi', '--multi-resume', '--multi-until', '1', payload], code)
            until(lambda: 'Multi session ready' in text('previous-send'), 'default relay parent')
            r = start('previous-recv', args.previous, [*common, '--out', dest], code)
            assert r.wait(timeout=25) == s.wait(timeout=25) == 0
            assert hashlib.sha256((dest / payload.name).read_bytes()).hexdigest() == digest
            cases.append('new default multi resume / phase04 receiver: SHA256 PASS')
            # Bootstrap is never reached: capability rejection precedes route
            # activation. The reserved loopback discard port is not a service.
            region = root / 'region.json'
            region.write_text(json.dumps({'RegionID': 1, 'Nodes': [{'Name': 'unused', 'RegionID': 1, 'HostName': '127.0.0.1', 'DERPPort': 9, 'STUNPort': -1}]}))
            code = 'm1-' + secrets.token_hex(32)
            s = start('hybrid-old-send', args.binary, [*common, 'send', '--multi', '--multi-resume', '--transport', 'auto',
                      '--tailcat-region', region, '--multi-duration', '8s', '--multi-until', '1', payload], code)
            until(lambda: 'Multi session ready' in text('hybrid-old-send'), 'hybrid parent')
            r = start('hybrid-old-recv', args.previous, [*common, '--out', dest], code)
            assert r.wait(timeout=15) != 0
            assert s.wait(timeout=15) != 0
            assert 'multi-hybrid-v1' in text('hybrid-old-send') and 'upgrade' in text('hybrid-old-send')
            cases.append('explicit new hybrid / phase04 receiver: clean capability/upgrade error')
            print('PASS: phase04 multi compatibility and explicit hybrid upgrade rejection', flush=True)
        service.terminate()
        service.wait(timeout=5)
        service = relay('old-relay', args.old)
        rejected = start('unsupported', args.binary,
                         [*common, 'send', '--multi', '--multi-until', '1', payload], 'm1-' + secrets.token_hex(32))
        assert rejected.wait(timeout=10) != 0
        assert 'upgrade' in text('unsupported').lower(), 'missing actionable old-relay rejection'
        cases.append('new multi / frozen pre-multi relay: clean upgrade error')
        service.terminate()
        service.wait(timeout=5)
        service = relay('restart-relay', args.binary)
        # At 256KiB/s this 8MiB fixture cannot finish before interruption.
        large = root / 'restart.bin'
        large.write_bytes(payload.read_bytes() * 8)
        code = 'm1-' + secrets.token_hex(32)
        s = start('restart-send', args.binary,
                  [*common, '--throttleUpload', '256k', 'send', '--multi', '--multi-resume',
                   '--max-receivers', '5', '--multi-until', '5', '--multi-duration', '1m', large], code)
        until(lambda: 'Multi session ready' in text('restart-send'), 'restart source ready')
        receivers = []
        for i in range(5):
            dest = root / ('restart-' + str(i))
            dest.mkdir()
            receivers.append(start('restart-recv-' + str(i), args.binary, [*common, '--out', dest], code))
        until(lambda: len(set(re.findall(r'receiver=(\w+) state=transferring', text('restart-send')))) == 5
              and re.search(r' sent=[1-9]\d*', text('restart-send')), 'five authenticated active transfers')
        service.kill()
        service.wait(timeout=5)
        assert s.wait(timeout=15) != 0, 'source falsely completed after relay stop'
        assert 'relay' in text('restart-send').lower() and 'disconnected' in text('restart-send').lower()
        service = relay('restarted-relay', args.binary)
        for r in receivers:
            assert r.wait(timeout=25) != 0, 'receiver falsely completed after relay restart'
        assert 'state=completed' not in text('restart-send')
        dest = root / 'stale'
        dest.mkdir()
        stale = start('stale', args.binary, [*common, '--out', dest], code)
        assert stale.wait(timeout=10) != 0, 'restart unexpectedly persisted old parent'
        assert not (dest / large.name).exists(), 'stale parent wrote data'
        cases.append('five active receivers / relay stop + restart: bounded errors, no false completion, stale parent rejected')
        print('PASS: relay stop/restart; all five receivers fail safely, stale invitation rejected', flush=True)
        report = dict(cases=cases, sha256=digest, old_binary_sha256=hashlib.sha256(Path(args.old).read_bytes()).hexdigest(),
                      conditions='native processes, explicit private loopback relay; no public endpoints', platform=platform.platform())
        Path(args.output).write_text(json.dumps(report, indent=2) + '\n')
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
    parser.add_argument('--old', required=True)
    parser.add_argument('--previous', help='actual frozen phase04 executable for default multi and hybrid capability tests')
    parser.add_argument('--output', required=True)
    args = parser.parse_args()
    for k in ('binary', 'old', 'output'):
        setattr(args, k, str(Path(getattr(args, k)).resolve()))
    if args.previous:
        args.previous = str(Path(args.previous).resolve())
    with tempfile.TemporaryDirectory(prefix='croc-ops-') as tmp:
        run(args, Path(tmp))
