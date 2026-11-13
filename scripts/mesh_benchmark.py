"""Measured private-relay mesh/native comparisons, with isolated real processes.

Payload, framed ciphertext and proxy TCP application bytes are separate metrics.
No IP/TCP headers, retransmissions, synthetic counters or public infrastructure.
"""
import argparse
import csv
import ctypes
import hashlib
import json
import math
import os
from pathlib import Path
import platform
import re
import secrets
import shutil
import socket
import statistics
import subprocess
import tempfile
import threading
import time
import zipfile

def rate_bytes(value):
    if value in ('', '0'):
        return 0
    match = re.fullmatch(r'([0-9]+)(GiB/s|MiB/s|KiB/s|GB/s|MB/s|kB/s|B/s|[gGmMkK])?', value)
    units = {'GiB/s': 1 << 30, 'MiB/s': 1 << 20, 'KiB/s': 1 << 10,
             'GB/s': 10**9, 'MB/s': 10**6, 'kB/s': 1000, 'B/s': 1, None: 1,
             'g': 1 << 30, 'G': 1 << 30, 'm': 1 << 20, 'M': 1 << 20, 'k': 1024, 'K': 1024}
    if not match:
        raise ValueError('invalid rate units')
    rate = int(match[1]) * units[match[2]]
    if not 0 < rate <= 1 << 40:
        raise ValueError('rate must be 0 or 1 B/s .. 1 TiB/s')
    return rate


def resources(process):
    if os.name == 'nt':
        from ctypes import wintypes

        class Memory(ctypes.Structure):
            _fields_ = [('cb', wintypes.DWORD), ('faults', wintypes.DWORD),
                        *[(name, ctypes.c_size_t) for name in ('peak_ws', 'ws', 'peak_paged', 'paged',
                                                               'peak_nonpaged', 'nonpaged', 'pagefile', 'peak_pagefile')]]

        kernel = ctypes.WinDLL('kernel32', use_last_error=True)
        kernel.OpenProcess.argtypes = [wintypes.DWORD, wintypes.BOOL, wintypes.DWORD]
        kernel.OpenProcess.restype = wintypes.HANDLE
        kernel.CloseHandle.argtypes = [wintypes.HANDLE]
        kernel.GetProcessTimes.argtypes = [wintypes.HANDLE, *([ctypes.POINTER(wintypes.FILETIME)] * 4)]
        kernel.GetProcessHandleCount.argtypes = [wintypes.HANDLE, ctypes.POINTER(wintypes.DWORD)]
        memory_query = ctypes.WinDLL('psapi').GetProcessMemoryInfo
        memory_query.argtypes = [wintypes.HANDLE, ctypes.POINTER(Memory), wintypes.DWORD]
        handle = kernel.OpenProcess(0x0400 | 0x0010, False, process.pid)
        if not handle:
            return None
        try:
            memory = Memory(cb=ctypes.sizeof(Memory))
            times = [wintypes.FILETIME() for _ in range(4)]
            handles = wintypes.DWORD()
            if not memory_query(handle, ctypes.byref(memory), memory.cb):
                return None
            if not kernel.GetProcessTimes(handle, *map(ctypes.byref, times)):
                return None
            kernel.GetProcessHandleCount(handle, ctypes.byref(handles))
            cpu = sum((t.dwHighDateTime << 32) | t.dwLowDateTime for t in times[2:]) / 1e7
            return dict(rss_bytes=memory.ws, cpu_seconds=cpu, handles=handles.value)
        finally:
            kernel.CloseHandle(handle)
    directory = Path(f'/proc/{process.pid}')
    try:
        stat = (directory / 'stat').read_text().split(') ', 1)[1].split()
        rss = int(stat[21]) * os.sysconf('SC_PAGE_SIZE')
        cpu = (int(stat[11]) + int(stat[12])) / os.sysconf('SC_CLK_TCK')
        return dict(rss_bytes=rss, cpu_seconds=cpu, handles=len(list((directory / 'fd').iterdir())))
    except (OSError, IndexError, ValueError):
        return None


class MeterProxy:
    """Transparent bounded TCP relay meter; optional frame-delay laboratory."""
    def __init__(self, target, delay=0):
        self.target, self.delay = target, delay
        self.listener = socket.create_server(('127.0.0.1', 0))
        self.listener.settimeout(.2)
        self.address = f'127.0.0.1:{self.listener.getsockname()[1]}'
        self.lock, self.stop = threading.Lock(), threading.Event()
        self.sockets, self.workers = [], []
        self.up = self.down = self.active = self.peak = 0
        self.acceptor = threading.Thread(target=self.accept, daemon=True)
        self.acceptor.start()

    def accept(self):
        while not self.stop.is_set():
            try:
                client, _ = self.listener.accept()
            except socket.timeout:
                continue
            except OSError:
                return
            try:
                server = socket.create_connection(self.target, timeout=3)
                server.settimeout(None)
                with self.lock:
                    if self.stop.is_set() or self.active >= 256:
                        client.close(); server.close(); continue
                    self.active += 1
                    self.peak = max(self.peak, self.active)
                    self.sockets.extend((client, server))
                for src, dst, direction in ((client, server, 'up'), (server, client, 'down')):
                    worker = threading.Thread(target=self.pipe, args=(src, dst, direction), daemon=True)
                    self.workers.append(worker)
                    worker.start()
            except OSError:
                client.close()

    def pipe(self, src, dst, direction):
        try:
            while not self.stop.is_set():
                data = src.recv(65536)
                if not data:
                    break
                # This is explicitly a per-read stream-delay emulator, not a
                # claim of physical RTT or IP packet loss. netem is separate.
                if self.delay and self.stop.wait(self.delay):
                    break
                view = memoryview(data)
                while view:
                    n = dst.send(view)
                    if not n:
                        return
                    with self.lock:
                        setattr(self, direction, getattr(self, direction) + n)
                    view = view[n:]
        except OSError:
            pass
        finally:
            try:
                dst.shutdown(socket.SHUT_WR)
            except OSError:
                pass
            if direction == 'up':
                with self.lock:
                    self.active -= 1

    def snapshot(self):
        with self.lock:
            return dict(up=self.up, down=self.down, peak_connections=self.peak)

    def close(self):
        self.stop.set(); self.listener.close()
        for connection in self.sockets:
            try:
                connection.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass
            connection.close()
        end = time.monotonic()+3
        self.acceptor.join(timeout=3.5)
        for worker in self.workers:
            worker.join(timeout=max(0, end-time.monotonic()))
        if self.acceptor.is_alive() or any(worker.is_alive() for worker in self.workers):
            raise AssertionError('meter proxy worker did not stop')


def fixture(root, size):
    file = root / 'payload.bin'
    entries = {}
    if size == 'small':
        file = root / 'small-files.zip'
        with zipfile.ZipFile(file, 'w', compression=zipfile.ZIP_STORED) as archive:
            for i in range(128):
                data = hashlib.shake_256(f'mesh-small-{i}'.encode()).digest(16384)
                name = f'nested/{i:04}.bin'
                info = zipfile.ZipInfo(name, date_time=(2020, 1, 1, 0, 0, 0))
                archive.writestr(info, data)
                entries[name] = hashlib.sha256(data).hexdigest()
    else:
        block = hashlib.shake_256(b'croc mesh production benchmark v1').digest(1 << 20)
        remaining = int(size)
        with file.open('wb') as stream:
            while remaining:
                amount = min(remaining, len(block))
                stream.write(block[:amount])
                remaining -= amount
    with file.open('rb') as stream:
        digest = hashlib.file_digest(stream, 'sha256').hexdigest()
    return file, digest, entries


def run_case(args, count, size, mode, profile, repetition):
    code = 'm4-' + secrets.token_hex(32)
    if mode == 'single':
        code = '1234-' + secrets.token_hex(12)
    password = os.getenv('CROC_PASS', '') if args.relay else secrets.token_hex(24)
    processes, logs, meters, peak, cpu, finished = {}, [], {}, {}, {}, {}
    killed = set()
    cache = {}
    with tempfile.TemporaryDirectory(prefix='croc-mesh-bench-', dir=args.temp_dir) as temporary:
        root = Path(temporary)
        file, digest, entries = fixture(root, size)
        deadline = time.monotonic()+args.timeout

        def log(name):
            state=cache.setdefault(name,dict(position=0,text='',pending='',stats={},verified=False))
            with (root/(name+'.log')).open('rb') as stream:
                stream.seek(state['position']);part=stream.read();state['position']+=len(part)
            if part:
                delta=part.decode(errors='replace');state['text']+=delta
                lines=(state['pending']+delta).split('\n');state['pending']=lines.pop()
                for line in lines:
                    if line.startswith('mesh_transfer '):state['stats']=json.loads(line[14:])['stats']
                    if 'Mesh file verified and published' in line:state['verified']=True
            return state['text']

        def sample():
            now = time.monotonic()
            for name, child in processes.items():
                stat = resources(child)
                if stat:
                    prior = peak.setdefault(name, dict(rss_bytes=0, handles=0))
                    for field in prior:
                        prior[field] = max(prior[field], stat[field])
                    cpu[name] = stat['cpu_seconds']
                if child.poll() is not None:
                    finished.setdefault(name, now)

        def wait(predicate, label):
            while not predicate():
                sample()
                for name, child in processes.items():
                    if name not in killed and child.poll() not in (None, 0):
                        raise failure(name,label)
                if time.monotonic() > deadline:
                    raise AssertionError(f'{mode}/{profile}/{count}: deadline during {label}')
                time.sleep(.035)
            sample()

        def failure(name,label):
            tail=log(name)[-2500:].replace(code,'[invitation]')
            if password:tail=tail.replace(password,'[password]')
            tail=re.sub(r'\b[0-9a-fA-F]{64}\b','[opaque]',tail)
            tail=re.sub(r'\b(?:[0-9]{1,3}\.){3}[0-9]{1,3}(?::[0-9]+)?','[endpoint]',tail)
            return AssertionError(f'{mode}/{profile}/{count}: {name} failed during {label}: '+tail)

        def start(name, argv, meter=True):
            env = os.environ.copy()
            for key in [name for name in env if name.startswith('CROC_')] + ['LOGGER','UMAMI_URL','UMAMI_WEBSITE_ID','UMAMI_SRC','SITE_URL']:
                env.pop(key, None)
            env.update(CROC_SECRET=code, CROC_PASS=password, CROC_NO_UPDATE_CHECK='1',
                       CROC_CONFIG_DIR=str(root/(name+'-config')))
            if meter:
                proxy = MeterProxy(target, .015 if profile == 'stream-delay' else 0)
                meters[name] = proxy
                argv = ['--relay', proxy.address, *argv]
            stream = (root/(name+'.log')).open('wb'); logs.append(stream)
            child = subprocess.Popen([args.binary, *argv], cwd=root, env=env,
                                     stdin=subprocess.DEVNULL, stdout=stream, stderr=stream)
            processes[name] = child
            return child

        def mesh_stats(name):
            log(name)
            return cache[name]['stats']

        def verified(name):
            log(name)
            return cache[name]['verified']

        try:
            if args.relay:
                host, port = args.relay.rsplit(':', 1); target = (host, int(port))
            else:
                held = [socket.socket(), socket.socket()]
                for sock in held:
                    sock.bind(('127.0.0.1', 0))
                ports = [sock.getsockname()[1] for sock in held]
                for sock in held:
                    sock.close()
                target = ('127.0.0.1', ports[0])
                start('relay', ['relay', '--host', '127.0.0.1', '--ports', ','.join(map(str, ports)),
                               '--source-join-limit', '1024', '--max-connections', '512',
                               '--max-pending-handshakes', '128', '--max-pending-handshakes-per-source', '128', '--metrics'], meter=False)

            def ready():
                try:
                    with socket.create_connection(target, timeout=.2):
                        return True
                except OSError:
                    return False
            wait(ready, 'private relay')
            rate = '4MiB/s' if profile == 'constrained' else args.rate
            begin = time.monotonic()
            if mode.startswith('mesh'):
                common = ['--no-update-check', 'mesh-transfer', '--scalable', '--max-peers', str(count),
                          '--duration', f'{min(int(args.timeout),1800)}s', '--request-timeout', '10s',
                          '--max-upload-rate', rate, '--peer-grace', '2s']
                sender = start('sender', [*common, '--listen', str(file)])
                wait(lambda: 'Mesh transfer ready:' in log('sender'), 'sender readiness')
            else:
                common = ['--yes', '--ignore-stdin', '--disable-clipboard', '--no-compress', '--no-update-check']
                sender = start('sender', [*common, '--throttleUpload', str(rate_bytes(rate)),
                                          'send', '--no-local', '--transport', 'relay', str(file)])

            def completed(i):
                name = f'r{i}'
                return verified(name) if mode.startswith('mesh') else processes[name].poll() is not None

            started, completion = {}, {}
            for i in range(count):
                name = f'r{i}'; destination = root/name; destination.mkdir()
                if mode.startswith('mesh'):
                    flags = ['--out', str(destination)]
                    if mode == 'mesh':
                        flags += ['--seed']
                    if profile == 'asymmetric' and i % 2 == 0:
                        flags += ['--max-upload-rate', '256KiB/s']
                    start(name, [*common, *flags])
                else:
                    start(name, [*common, '--out', str(destination)])
                started[name] = time.monotonic()
                if mode.startswith('mesh'):
                    wait(lambda: 'Mesh transfer admitted' in log(name), 'bounded sequential admission')
                # Same favorable arrival schedule in every mode: first receiver
                # completes, then all remaining receivers start. Its cost is included.
                if i == 0 and count > 1 and profile != 'cold-start':
                    wait(lambda: completed(0), 'first receiver verified before fanout')
                    completion[name] = time.monotonic()

            departed = False
            while not all(completed(i) for i in range(count)):
                sample()
                for i in range(count):
                    name = f'r{i}'
                    if completed(i):
                        completion.setdefault(name, time.monotonic())
                if profile == 'churn' and mode == 'mesh' and count > 1 and not departed:
                    if any(mesh_stats(f'r{i}').get('bytes_from_peers', 0) > 0 for i in range(1,count)):
                        killed.add('r0'); processes['r0'].kill(); processes['r0'].wait(timeout=5); departed = True
                wait(lambda: True, 'transfer health')
                for name, child in processes.items():
                    if name not in killed and child.poll() not in (None,0):
                        raise failure(name,'transfer')
                if time.monotonic() > deadline:
                    raise AssertionError(f'{mode}/{profile}/{count}: transfer deadline')
                time.sleep(.035)
            end = time.monotonic()
            for i in range(count):
                completion.setdefault(f'r{i}', end)
                actual = root/f'r{i}'/file.name
                with actual.open('rb') as stream:
                    if hashlib.file_digest(stream,'sha256').hexdigest() != digest:
                        raise AssertionError('final SHA256 mismatch')
                if entries:
                    with zipfile.ZipFile(actual) as archive:
                        if any(hashlib.sha256(archive.read(name)).hexdigest()!=sha for name,sha in entries.items()):
                            raise AssertionError('small-file archive member SHA256 mismatch')
            # Settle endpoint status after completion; exclude this from wall time.
            if mode.startswith('mesh'):
                settle_end = time.monotonic()+.6
                while time.monotonic()<settle_end:
                    sample(); time.sleep(.04)
                source = mesh_stats('sender')
                peers = [mesh_stats(f'r{i}') for i in range(count)]
                payload_bytes = source['payload_bytes_sent']
                peer_bytes = sum(row['payload_bytes_sent'] for row in peers)
                goroutines = max([source['goroutines'],*[row['goroutines'] for row in peers]])
                errors = sum(row['CorruptChunks'] for row in peers)
                retries = sum(row['scheduler']['Reassignments'] for row in peers)
                timeouts = sum(row['scheduler']['Timeouts'] for row in peers)
                source_frames = source['framed_wire_bytes_sent']
                if mode == 'mesh' and count>1 and profile != 'cold-start' and sum(row['bytes_from_peers'] for row in peers)<=0:
                    raise AssertionError('mesh sample contains no actual peer DATA')
                if profile=='churn' and mode=='mesh' and count>1 and not departed:
                    raise AssertionError('requested seeder churn was not exercised')
                if mode == 'mesh_baseline' and peer_bytes:
                    raise AssertionError('nonseeding mesh baseline served peer payload')
            else:
                wait(lambda: sender.poll() is not None, 'native authenticated completion receipts')
                payload_bytes = file.stat().st_size
                source_frames = goroutines = None
                peer_bytes = errors = retries = timeouts = 0
            if not mode.startswith('mesh'):
                settle=time.monotonic()+.4
                while time.monotonic()<settle:sample();time.sleep(.04)
            for name in processes:
                if name.startswith('r') and name!='relay' and (code in log(name) or password and password in log(name)):
                    raise AssertionError('receiver log leaked credential')
            sent = meters['sender'].snapshot()
            relay_up = sum(m.snapshot()['up'] for m in meters.values())
            relay_down = sum(m.snapshot()['down'] for m in meters.values())
            relay_rows = [json.loads(line[len('relay_metrics '):]) for line in log('relay').splitlines() if line.startswith('relay_metrics ') and line.endswith('}')] if 'relay' in processes else []
            if relay_rows:
                relay_up, relay_down = relay_rows[-1]['tcp_read_bytes'], relay_rows[-1]['tcp_write_bytes']
            goodputs = [file.stat().st_size/(completion[f'r{i}']-started[f'r{i}']) for i in range(count)]
            fairness = sum(goodputs)**2/(len(goodputs)*sum(value*value for value in goodputs))
            return dict(mode=mode, profile=(f"netem-delay-{os.getenv('MESH_LAB_DELAY')}-loss-{os.getenv('MESH_LAB_LOSS')}" if args.relay and os.getenv('MESH_LAB_LOSS') else profile), repetition=repetition, receivers=count,
                        input_bytes=file.stat().st_size, workload='128-small-files-stored-zip' if entries else 'single-binary',
                        sha256=digest, all_checksums_verified=True, wall_seconds=end-begin,arrival_policy='no-preload; bounded sequential admissions' if profile=='cold-start' else 'first receiver completes before fanout',
                        receiver_seconds=[completion[f'r{i}']-started[f'r{i}'] for i in range(count)],
                        receiver_goodput_Bps=goodputs, jain_goodput_fairness=fairness,
                        sender_payload_bytes=payload_bytes, peer_payload_bytes=peer_bytes,
                        receiver_mesh_stats=peers if mode.startswith('mesh') else None,
                        preloaded_seeder_payload_bytes=peers[0]['payload_bytes_sent'] if mode.startswith('mesh') and profile!='cold-start' else None,
                        sender_framed_ciphertext_bytes=source_frames,
                        sender_primary_proxy_tcp_up_bytes=sent['up'], relay_tcp_ingress_bytes=relay_up,
                        relay_tcp_egress_bytes=relay_down,relay_bytes_source='relay accepted-socket counters' if relay_rows else 'primary-port proxy only (external relay)',
                        payload_bytes_source='mesh successful writes' if mode.startswith('mesh') else 'exact verified fresh single-file workload length',
                        sender_cpu_seconds=cpu.get('sender'), total_sampled_cpu_seconds=sum(cpu.values()),
                        sender_peak_rss_bytes=peak.get('sender',{}).get('rss_bytes'),
                        sum_process_peak_rss_bytes=sum(row['rss_bytes'] for row in peak.values()),
                        peak_process_resources=peak, sender_peak_handles=peak.get('sender',{}).get('handles'),
                        peak_observed_goroutines=goroutines if not mode.startswith('mesh') else None,
                        settled_max_goroutines=goroutines if mode.startswith('mesh') else None,
                        proxy_peak_connections=sum(m.snapshot()['peak_connections'] for m in meters.values()),
                        retries=retries,timeouts=timeouts,hash_failures=errors,completion_rate=1,
                        seeder_churn_exercised=departed, rate=rate, size_argument=size)
        finally:
            for child in reversed(list(processes.values())):
                if child.poll() is None:
                    child.terminate()
                    try:
                        child.wait(timeout=5)
                    except subprocess.TimeoutExpired:
                        child.kill(); child.wait(timeout=5)
            for meter in meters.values():
                meter.close()
            for stream in logs:
                stream.close()


def summarize(rows):
    groups={}
    for row in rows:
        if 'error' not in row:
            groups.setdefault((row['mode'],row['profile'],row['receivers'],row['size_argument']),[]).append(row)
    result=[]
    for (mode,profile,count,size),samples in groups.items():
        times=sorted(row['wall_seconds'] for row in samples)
        item=dict(mode=mode,profile=profile,receivers=count,size_argument=size,samples=len(samples),
                  median_seconds=statistics.median(times),p95_seconds=times[math.ceil(.95*len(times))-1],
                  p95_note='nearest-rank; with3samples this is the maximum, not a stable tail estimate',
                  median_sender_payload_bytes=statistics.median(row['sender_payload_bytes'] for row in samples))
        if mode=='mesh':
            baseline=groups.get(('mesh_baseline',profile,count,size))
            if baseline:
                base=statistics.median(row['sender_payload_bytes'] for row in baseline)
                item['payload_savings_vs_mesh_baseline']=1-item['median_sender_payload_bytes']/base
        result.append(item)
    return result


def command_text(argv):
    try:return subprocess.check_output(argv,text=True,stderr=subprocess.DEVNULL).strip()
    except (OSError,subprocess.CalledProcessError):return None


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--binary',required=True)
    parser.add_argument('--counts',default='2,5,10,20');parser.add_argument('--sizes',default='100000000')
    parser.add_argument('--modes',default='single,mesh_baseline,mesh')
    parser.add_argument('--profiles',default='lan');parser.add_argument('--repeats',type=int,default=3)
    parser.add_argument('--timeout',type=float,default=600);parser.add_argument('--rate',default='32MiB/s')
    parser.add_argument('--output',required=True);parser.add_argument('--temp-dir');parser.add_argument('--relay')
    parser.add_argument('--keep-going',action='store_true')
    args=parser.parse_args();args.binary=str(Path(args.binary).resolve())
    counts=[int(value) for value in args.counts.split(',')];sizes=args.sizes.split(',');modes=args.modes.split(',');profiles=args.profiles.split(',')
    if not 1<=args.repeats<=10 or any(not 1<=count<=20 for count in counts) or not 30<=args.timeout<=1800:
        parser.error('bounded repeats1..10, receivers1..20, timeout30..1800seconds required')
    if any(size!='small' and not 1<=int(size)<=2**31 for size in sizes):parser.error('size must be1..2GiB bytes or small')
    if any(mode not in ('single','mesh_baseline','mesh') for mode in modes):parser.error('unknown mode')
    if any(profile not in ('lan','constrained','stream-delay','asymmetric','churn','cold-start') for profile in profiles):parser.error('unknown profile')
    if (args.relay or 'stream-delay' in profiles) and any(not mode.startswith('mesh') for mode in modes):
        parser.error('external relay/stream-delay comparisons require mesh_baseline and mesh; native data uses additional relay ports')
    output=Path(args.output);output.parent.mkdir(parents=True,exist_ok=True)
    rows=[]
    metadata=dict(platform=platform.platform(),cpu_count=os.cpu_count(),cpu_description=platform.processor(),harness_sha256=hashlib.sha256(Path(__file__).read_bytes()).hexdigest(),binary_sha256=hashlib.sha256(Path(args.binary).read_bytes()).hexdigest(),
                  source_revision=os.getenv('CROC_BENCH_SOURCE_REVISION') or command_text(['git','rev-parse','HEAD']),
                  source_dirty=(lambda value: None if value is None else bool(value))(command_text(['git','status','--porcelain'])),
                  go_version=command_text(['go','version']),
                  note='local private relay; sequential isolated cases; first receiver completes before fanout except cold-start; wall includes initial transfer/startup',
                  byte_scope='payload separate from framed ciphertext; proxy counters are actual forwarded TCP application bytes, exclude IP/TCP/retransmissions; only TCP relay modes are measured',
                  small_files_adapter='same deterministic ZIP_STORED input in every mode; every member checked; mesh still single-file',
                  packet_loss_note='Python does not drop IP packets; Docker lab netem applies only the isolated relay namespace',netem_delay=os.getenv('MESH_LAB_DELAY'),netem_loss=os.getenv('MESH_LAB_LOSS'))
    def save():
        output.write_text(json.dumps(dict(metadata=metadata,rows=rows,summary=summarize(rows)),indent=2)+'\n')
        flat=[{key:value for key,value in row.items() if isinstance(value,(str,int,float,bool)) or value is None} for row in rows]
        fields=sorted({key for row in flat for key in row})
        with output.with_suffix('.csv').open('w',newline='') as stream:
            writer=csv.DictWriter(stream,fieldnames=fields);writer.writeheader();writer.writerows(flat)
    for size in sizes:
        if size!='small' and shutil.disk_usage(args.temp_dir or tempfile.gettempdir()).free<int(size)*(max(counts)+3):
            raise RuntimeError('insufficient workspace disk for requested workload')
        for profile in profiles:
            for count in counts:
                for mode in modes:
                    if mode=='single' and count!=counts[0]:continue
                    actual_count=1 if mode=='single' else count
                    for repetition in range(1,args.repeats+1):
                        try:
                            row=run_case(args,actual_count,size,mode,profile,repetition);rows.append(row);save()
                            print('PASS',mode,profile,actual_count,size,repetition,'seconds',round(row['wall_seconds'],3),'sender_payload',row['sender_payload_bytes'],flush=True)
                        except Exception as error:
                            rows.append(dict(mode=mode,profile=profile,receivers=actual_count,size_argument=size,repetition=repetition,error=str(error),completion_rate=0));save()
                            if not args.keep_going:raise
    print('report',str(output),flush=True)


if __name__=='__main__':main()
