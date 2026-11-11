"""Opt-in live check. The selected public relay must support group rooms."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import re
import secrets
import signal
import subprocess
import tempfile
import time


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--binary', required=True)
    parser.add_argument('--output', required=True)
    parser.add_argument('--mesh', action='store_true', help='three seeded receivers and 1MiB instead of two receivers and 32KiB')
    parser.add_argument('--relay-index', type=int, choices=range(4), help='pin a code to this protocol-ordered public relay index')
    args = parser.parse_args()
    binary = str(Path(args.binary).resolve())
    count, size = (3, 1 << 20) if args.mesh else (2, 32768)
    result = dict(case='public_mesh' if args.mesh else 'public_native', requested_bytes=size, receivers=count, explicit_relay_flag=False)
    with tempfile.TemporaryDirectory(prefix='croc-public-stock-') as directory:
        root = Path(directory); payload = root/'payload.bin'
        payload.write_bytes(secrets.token_bytes(size))
        children, logs, streams = {}, {}, []
        deadline = time.monotonic()+170

        def start(role, flags, code=''):
            env = {k: v for k, v in os.environ.items() if not k.upper().startswith(('CROC_', 'UMAMI_')) and k.upper() not in ('LOGGER', 'SITE_URL')}
            env.update(CROC_SECRET=code, CROC_NO_UPDATE_CHECK='1', CROC_CONFIG_DIR=str(root/(role+'-config')))
            logs[role] = root/(role+'.log'); stream = logs[role].open('wb'); streams.append(stream)
            children[role] = subprocess.Popen([binary, *flags], cwd=root, env=env, stdin=subprocess.DEVNULL, stdout=stream, stderr=stream, start_new_session=os.name != 'nt')

        def text(role):
            return logs[role].read_text(errors='replace')

        def wait(predicate):
            while not predicate():
                if time.monotonic() > deadline or any(p.poll() is not None for p in children.values()):
                    raise RuntimeError('public relay connection or session failed')
                time.sleep(.1)

        try:
            code = ''
            if args.relay_index is not None:
                for _ in range(256):
                    code = 'a1-'+secrets.token_hex(32)
                    if int.from_bytes(hashlib.sha256(code.encode()).digest()) % 4 == args.relay_index:
                        break
                else:
                    raise RuntimeError('could not generate a pinned invitation')
            start('sender', ['auto-transfer', '--listen', str(payload), '--receivers', str(count), '--duration', '150s', '--join-timeout', '60s', '--round-timeout', '120s', '--max-upload-rate', '128KiB/s'], code)
            wait(lambda: bool(re.search(r'Auto transfer ready: (a1-[0-9a-f]{64})', text('sender'))))
            code = re.search(r'Auto transfer ready: (a1-[0-9a-f]{64})', text('sender'))[1]
            result['relay'] = [f'{i}.getcroc.com:9009' for i in range(1, 5)][int.from_bytes(hashlib.sha256(code.encode()).digest()) % 4]
            began = time.monotonic()
            for i in range(count):
                flags = ['auto-transfer', '--out', str(root/f'r{i}'), '--duration', '150s', '--round-timeout', '120s']
                if args.mesh:
                    flags += ['--seed', '--max-upload-rate', '1MiB/s']
                start(f'r{i}', flags, code)
            wait(lambda: all((root/f'r{i}'/'payload.bin').exists() for i in range(count)))
            for child in children.values():
                if child.wait(timeout=15) != 0:
                    raise RuntimeError('public transfer did not exit successfully')
            sha = hashlib.sha256(payload.read_bytes()).hexdigest()
            verified = all(hashlib.sha256((root/f'r{i}'/'payload.bin').read_bytes()).hexdigest() == sha and 'Auto file verified' in text(f'r{i}') for i in range(count))
            rows = [json.loads(line[len('auto_transfer '):]) for line in text('sender').splitlines() if line.startswith('auto_transfer ')]
            expected = 'mesh' if args.mesh else 'native'
            if next((row['value']['mode'] for row in rows if row['event'] == 'selection'), None) != expected:
                raise RuntimeError('automatic transfer selected an unexpected mode')
            result.update(success=verified, sha256=sha, transfer_and_shutdown_seconds=time.monotonic()-began, events=rows)
        except Exception as err:
            result.update(success=False, reason=str(err))
            # Give authenticated FAILED/ABORT a chance to stop the group before
            # capturing results and force-cleaning our test-owned process trees.
            grace = time.monotonic()+6
            while any(p.poll() is None for p in children.values()) and time.monotonic() < grace:
                time.sleep(.1)
            result['exits']={role:child.poll() for role,child in children.items()}
            result['diagnostics']={role:re.sub(r'(?:a1|m1|m3|m4)-[0-9a-f]+','[invitation]',text(role)[-1600:]) for role in children}
        finally:
            for child in children.values():
                if child.poll() is None:
                    # Only this test's process tree; engine children can still
                    # hold the temporary payload after the wrapper exits.
                    if os.name == 'nt':
                        subprocess.run(['taskkill', '/PID', str(child.pid), '/T', '/F'], capture_output=True, timeout=15)
                    else:
                        os.killpg(child.pid, signal.SIGKILL)
                    child.wait(timeout=15)
            for stream in streams:
                stream.close()
    destination = Path(args.output); destination.parent.mkdir(parents=True, exist_ok=True)
    destination.write_text(json.dumps(result, indent=2)+'\n')
    print(json.dumps({key: value for key, value in result.items() if key not in ('events','diagnostics')}))
    if not result['success']:
        raise SystemExit(1)


if __name__ == '__main__':
    main()
