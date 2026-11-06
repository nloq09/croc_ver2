"""Private relay E2E: alternate B/C outages, restart C, verify independent resume.

python scripts/multi_resume_e2e.py --binary bin/croc-phase3.exe
No external services or dependencies; all waits/processes/proxy threads are bounded.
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
import threading
import time


def process_handle_count(process):
    if os.name != 'nt':
        return None
    import ctypes
    from ctypes import wintypes
    kernel = ctypes.WinDLL('kernel32', use_last_error=True)
    kernel.OpenProcess.argtypes = [wintypes.DWORD, wintypes.BOOL, wintypes.DWORD]
    kernel.OpenProcess.restype = wintypes.HANDLE
    kernel.GetProcessHandleCount.argtypes = [wintypes.HANDLE, ctypes.POINTER(wintypes.DWORD)]
    kernel.CloseHandle.argtypes = [wintypes.HANDLE]
    handle = kernel.OpenProcess(0x1000, False, process.pid)
    if not handle:
        raise OSError('cannot sample sender handles')
    try:
        count = wintypes.DWORD()
        if not kernel.GetProcessHandleCount(handle, ctypes.byref(count)):
            raise OSError('cannot read sender handles')
        return count.value
    finally:
        kernel.CloseHandle(handle)


def process_file_handle_count(process):
    """Count File objects (files/sockets), excluding Go's cached runtime Events."""
    if os.name != 'nt':
        directory = Path(f'/proc/{process.pid}/fd')
        return len(list(directory.iterdir())) if directory.exists() else None
    import ctypes
    from ctypes import wintypes
    import msvcrt

    class Header(ctypes.Structure):
        _fields_ = [('count', ctypes.c_size_t), ('reserved', ctypes.c_size_t)]

    class Entry(ctypes.Structure):
        _fields_ = [('value', wintypes.HANDLE), ('handles', ctypes.c_size_t),
                    ('pointers', ctypes.c_size_t), ('access', wintypes.ULONG),
                    ('type', wintypes.ULONG), ('attributes', wintypes.ULONG),
                    ('reserved', wintypes.ULONG)]

    kernel = ctypes.WinDLL('kernel32', use_last_error=True)
    kernel.OpenProcess.argtypes = [wintypes.DWORD, wintypes.BOOL, wintypes.DWORD]
    kernel.OpenProcess.restype = wintypes.HANDLE
    kernel.CloseHandle.argtypes = [wintypes.HANDLE]
    query = ctypes.WinDLL('ntdll').NtQueryInformationProcess
    query.argtypes = [wintypes.HANDLE, wintypes.ULONG, ctypes.c_void_p,
                      wintypes.ULONG, ctypes.POINTER(wintypes.ULONG)]
    query.restype = ctypes.c_long

    def snapshot(pid):
        handle = kernel.OpenProcess(0x0400 | 0x0040, False, pid)
        if not handle:
            raise OSError('cannot inspect owned child file handles')
        try:
            size = 65536
            while size <= 4 << 20:
                buffer = ctypes.create_string_buffer(size)
                needed = wintypes.ULONG()
                status = query(handle, 51, buffer, size, ctypes.byref(needed)) & 0xffffffff
                if status in (0xc0000004, 0xc0000023):
                    size = max(size * 2, needed.value)
                    continue
                if status:
                    raise OSError(f'owned-process handle snapshot failed ({status:x})')
                header = Header.from_buffer(buffer)
                if ctypes.sizeof(Header) + header.count * ctypes.sizeof(Entry) > size:
                    raise OSError('invalid owned-process handle snapshot')
                return [(entry.value, entry.type) for entry in
                        (Entry * header.count).from_buffer(buffer, ctypes.sizeof(Header))]
            raise OSError('owned-process handle snapshot too large')
        finally:
            kernel.CloseHandle(handle)

    # Resolve the OS's per-boot File type index using a known handle in THIS process.
    with open(os.devnull, 'rb') as probe:
        known = msvcrt.get_osfhandle(probe.fileno())
        file_type = next(kind for value, kind in snapshot(os.getpid()) if value == known)
    return sum(kind == file_type for _, kind in snapshot(process.pid))


class ControlProxy:
    def __init__(self, target):
        self.target = target
        self.listener = socket.socket()
        self.listener.bind(('127.0.0.1', 0))
        self.listener.listen(16)
        self.listener.settimeout(.2)
        self.address = f'127.0.0.1:{self.listener.getsockname()[1]}'
        self.lock = threading.Lock()
        self.active = set()
        self.workers = []
        self.stopped = threading.Event()
        self.thread = threading.Thread(target=self.accept, daemon=True)
        self.thread.start()

    @staticmethod
    def close_socket(sock):
        try:
            sock.shutdown(socket.SHUT_RDWR)
        except OSError:
            pass
        sock.close()

    def accept(self):
        while not self.stopped.is_set():
            try:
                client, _ = self.listener.accept()
            except socket.timeout:
                continue
            except OSError:
                return
            worker = threading.Thread(target=self.pipe, args=(client,), daemon=True)
            self.workers.append(worker)
            worker.start()

    def pipe(self, client):
        try:
            server = socket.create_connection(self.target, timeout=5)
            server.settimeout(None)
        except OSError:
            client.close()
            return
        pair = (client, server)
        with self.lock:
            self.active.add(pair)

        def copy(source, destination):
            try:
                while True:
                    data = source.recv(65536)
                    if not data:
                        break
                    destination.sendall(data)
            except OSError:
                pass
            finally:
                try:
                    destination.shutdown(socket.SHUT_WR)
                except OSError:
                    pass

        forward = threading.Thread(target=copy, args=(client, server), daemon=True)
        backward = threading.Thread(target=copy, args=(server, client), daemon=True)
        forward.start()
        backward.start()
        forward.join()
        backward.join()
        for sock in pair:
            self.close_socket(sock)
        with self.lock:
            self.active.discard(pair)

    def drop(self):
        with self.lock:
            pairs = list(self.active)
        for pair in pairs:
            for sock in pair:
                self.close_socket(sock)

    def close(self):
        self.stopped.set()
        self.listener.close()
        self.thread.join(timeout=2)
        self.drop()
        for worker in self.workers:
            worker.join(timeout=2)
            assert not worker.is_alive(), 'proxy connection/thread leaked'


def run(binary, root, rate=None, inflight=2):
    processes, handles, proxies = [], [], []
    code = 'm1-' + secrets.token_hex(32)
    sender = None

    def start(name, arguments, invitation=None, answer_once=False):
        env = os.environ.copy()
        for key in ('CROC_SECRET', 'CROC_STORE_TOKEN', 'LOGGER'):
            env.pop(key, None)
        env['CROC_NO_UPDATE_CHECK'] = '1'
        if invitation:
            env['CROC_SECRET'] = invitation
        output = open(root / f'{name}.log', 'wb')
        handles.append(output)
        process = subprocess.Popen([binary, *arguments], cwd=root, env=env,
                                   stdin=subprocess.PIPE if answer_once else subprocess.DEVNULL, stdout=output, stderr=output)
        if answer_once:
            process.stdin.write(b'\n')
            process.stdin.flush()
        process.croc_log = root / f'{name}.log'
        processes.append(process)
        return process

    def safe_log(process):
        text = process.croc_log.read_text(errors='replace')[-5000:].replace(code, '[invitation]')
        return re.sub(r'\b[0-9a-fA-F]{64}\b', '[opaque]', text)

    def rows():
        text = (root / 'sender.log').read_text(errors='replace')
        return [dict(re.findall(r'(\w+)=([^\s]+)', line))
                for line in text.splitlines() if line.startswith('receiver=')]

    def identities():
        return list(dict.fromkeys(row['receiver'] for row in rows() if int(row.get('attempt', 0)) > 0))

    def until(predicate, description, timeout=25):
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            result = predicate()
            if result:
                return result
            if sender is not None and sender.poll() is not None:
                raise AssertionError(f'sender exited waiting for {description}:\n{safe_log(sender)}')
            time.sleep(.04)
        raise AssertionError(f'timed out: {description}\n{safe_log(sender) if sender else ""}')

    def progress(ident, attempt, fraction=None, sent_min=0):
        for row in reversed(rows()):
            if row['receiver'] != ident or int(row.get('attempt', 0)) != attempt:
                continue
            logical = int(row['sent']) + int(row['recovered'])
            if int(row['sent']) >= sent_min and (fraction is None or logical >= fraction * int(row['total'])):
                return row
        return None

    def wait_ok(process):
        result = process.wait(timeout=45)
        if result:
            raise AssertionError(f'process exited {result}:\n{safe_log(process)}')

    def receiver(name, address, output, answer_once=False):
        output.mkdir(exist_ok=True)
        flags = [] if answer_once else ['--yes']
        return start(name, ['--relay', address, *flags, '--ignore-stdin', '--disable-clipboard',
                            '--out', str(output)], code, answer_once=answer_once)

    try:
        held = [socket.socket(), socket.socket()]
        for sock in held:
            sock.bind(('127.0.0.1', 0))
        ports = [sock.getsockname()[1] for sock in held]
        for sock in held:
            sock.close()
        relay_address = f'127.0.0.1:{ports[0]}'
        start('relay', ['relay', '--host', '127.0.0.1', '--ports', ','.join(map(str, ports))])

        def relay_ready():
            try:
                with socket.create_connection(('127.0.0.1', ports[0]), timeout=.2):
                    return True
            except OSError:
                return False
        until(relay_ready, 'relay startup')
        b_proxy, c_proxy = ControlProxy(('127.0.0.1', ports[0])), ControlProxy(('127.0.0.1', ports[0]))
        proxies.extend([b_proxy, c_proxy])
        source = root / 'source'
        source.mkdir()
        data = hashlib.shake_256(b'croc-resume-fixture-v1').digest(16 << 20)
        (source / 'payload.bin').write_bytes(data)
        (source / 'zero.bin').write_bytes(b'')
        for index in range(24):
            (source / f'small-{index:02}.txt').write_bytes(f'resume {index}\n'.encode() * 101)
        files = sorted(source.iterdir())
        expected = {p.name: hashlib.sha256(p.read_bytes()).hexdigest() for p in files}
        empty = source / 'empty'
        empty.mkdir()
        sender = start('sender', ['--relay', relay_address, '--yes', '--ignore-stdin', '--disable-clipboard',
                                  '--no-compress', '--throttleUpload', '2m', 'send', '--multi', '--multi-resume',
                                  *(['--max-upload-rate', rate, '--receiver-inflight', str(inflight)] if rate is not None else []),
                                  '--max-receivers', '4', '--multi-until', '4', '--multi-duration', '2m',
                                  *map(str, files), str(empty)], code)
        until(lambda: 'Multi session ready' in (root / 'sender.log').read_text(errors='replace'), 'sender ready')
        handle_baseline = process_handle_count(sender)
        file_baseline = process_file_handle_count(sender)
        b = receiver('B', b_proxy.address, root / 'B', answer_once=True)
        until(lambda: len(identities()) == 1, 'B authenticated')
        bid = identities()[0]
        c = receiver('C', c_proxy.address, root / 'C')
        until(lambda: len(identities()) == 2, 'C authenticated')
        cid = identities()[1]
        d = receiver('D', relay_address, root / 'D')
        until(lambda: len(identities()) == 3, 'D authenticated')
        did = identities()[2]
        # Same checkpoint/token while C is active must not take over its lease.
        duplicate = receiver('C-duplicate', c_proxy.address, root / 'C')
        assert duplicate.wait(timeout=10) != 0, 'duplicate active recovery accepted'
        before_b = until(lambda: progress(bid, 1, .45), 'B reaches 45%')
        assert .4 <= (int(before_b['sent']) / int(before_b['total'])) <= .7
        b_proxy.drop()
        before_c = until(lambda: progress(cid, 1, .45), 'C reaches 45%')
        assert .4 <= (int(before_c['sent']) / int(before_c['total'])) <= .7
        c_proxy.drop()
        b2 = until(lambda: progress(bid, 2, sent_min=1 << 20), 'B automatic resume')
        c2 = until(lambda: progress(cid, 2, sent_min=1 << 20), 'C automatic resume')
        assert int(b2['recovered']) > 0 and int(c2['recovered']) > 0
        # Kill the receiver process, retaining only its encrypted disk checkpoint.
        c.kill()
        c.wait(timeout=5)
        until(lambda: any(row['receiver'] == cid and row['state'] == 'disconnected'
                          and int(row['attempt']) == 2 for row in rows()), 'C process disconnect')
        c = receiver('C-restarted', c_proxy.address, root / 'C')
        until(lambda: progress(cid, 3, sent_min=32768), 'C restart with same identity')
        until(lambda: progress(bid, 2, .75), 'B reaches 75%')
        b_proxy.drop()
        until(lambda: progress(bid, 3, sent_min=32768), 'B second independent resume')
        for process in (b, c, d):
            wait_ok(process)
        assert sender.poll() is None, 'sender exited before completion policy target'
        if file_baseline is not None:
            until(lambda: process_file_handle_count(sender) <= file_baseline + 2, 'sender file/socket handles released', timeout=5)
            print(f'FILE_HANDLES sender before={file_baseline} after={process_file_handle_count(sender)} (transient allowance=2)')
        if handle_baseline is not None:
            print(f'ALL_HANDLES sender before={handle_baseline} after={process_handle_count(sender)} (includes cached Go runtime Events)')
        for directory in ('B', 'C', 'D'):
            for filename, digest in expected.items():
                assert hashlib.sha256((root / directory / filename).read_bytes()).hexdigest() == digest
            assert (root / directory / 'empty').is_dir()
            assert not list((root / directory / '.croc-resume').glob('*.checkpoint')), 'completed token retained'
        final_rows = rows()
        for ident in (bid, cid):
            final = next(row for row in reversed(final_rows) if row['receiver'] == ident and row['state'] == 'completed')
            assert int(final['attempt']) == 3 and int(final['recovered']) > 0
            assert int(final['sent']) + int(final['recovered']) == int(final['total']), 'retransmitted verified data'
            print('RESUMED', ' '.join(f'{key}={final[key]}' for key in ('receiver', 'attempt', 'sent', 'recovered', 'verified', 'total')))
        d_final = next(row for row in reversed(final_rows) if row['receiver'] == did and row['state'] == 'completed')
        assert int(d_final['attempt']) == 1, 'healthy D was reset'
        # A fresh identity at 100% verifies disk files and uploads no payload.
        all_present = receiver('all-present', relay_address, root / 'D')
        wait_ok(all_present)
        wait_ok(sender)
        last = next(row for row in reversed(rows()) if row['state'] == 'completed')
        assert int(last['sent']) == 0, '100% destination retransmitted'
        print('PASS: B/C alternate outages, C process restart, stable identities, D uninterrupted; SHA-256 match')
        print('PASS: duplicate token rejected; 0/100%, 24 small files, zero-byte file and empty folder')
        print('SHA256 payload.bin', expected['payload.bin'])
    finally:
        for process in reversed(processes):
            if process.poll() is None:
                process.terminate()
                try:
                    process.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.wait(timeout=5)
            if process.stdin is not None:
                process.stdin.close()
        for proxy in proxies:
            proxy.close()
        for handle in handles:
            handle.close()


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--binary', required=True)
    parser.add_argument('--rate', help='optional phase04 global payload budget, e.g. 4MiB/s')
    parser.add_argument('--inflight', type=int, default=2)
    args = parser.parse_args()
    with tempfile.TemporaryDirectory(prefix='croc-resume-') as tmp:
        run(str(Path(args.binary).resolve()), Path(tmp), args.rate, args.inflight)


if __name__ == '__main__':
    main()
