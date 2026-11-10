"""Actual automatic selection, private relay, independent CLIs, final SHA256."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import secrets
import socket
import subprocess
import tempfile
import time


def run_case(binary, name, count, size, seed, rate, timeout):
    with tempfile.TemporaryDirectory(prefix='croc-auto-e2e-') as directory:
        root=Path(directory); payload=root/'payload.bin'
        block=hashlib.shake_256(b'croc auto distribution fixture').digest(65536)
        with payload.open('wb') as stream:
            for offset in range(0,size,len(block)):stream.write(block[:min(len(block),size-offset)])
        sha=hashlib.sha256(payload.read_bytes()).hexdigest()
        code='a1-'+secrets.token_hex(32); password=secrets.token_hex(24)
        held=[socket.socket(),socket.socket()]
        for sock in held:sock.bind(('127.0.0.1',0))
        ports=[sock.getsockname()[1] for sock in held]
        for sock in held:sock.close()
        relay=f'127.0.0.1:{ports[0]}'
        children={};logs={};streams=[];deadline=time.monotonic()+timeout
        def start(role,args):
            env={k:v for k,v in os.environ.items() if not k.upper().startswith(('CROC_','UMAMI_')) and k.upper() not in ('LOGGER','SITE_URL')}
            env.update(CROC_SECRET=code,CROC_PASS=password,CROC_NO_UPDATE_CHECK='1',CROC_CONFIG_DIR=str(root/(role+'-config')))
            log=root/(role+'.log');logs[role]=log;stream=log.open('wb');streams.append(stream)
            child=subprocess.Popen([binary,*args],env=env,stdin=subprocess.DEVNULL,stdout=stream,stderr=stream,cwd=root)
            children[role]=child;return child
        def text(role):return logs[role].read_text(errors='replace')
        def wait(predicate,label):
            while not predicate():
                for role,child in children.items():
                    if child.poll() not in (None,0):
                        safe=text(role).replace(code,'[invitation]').replace(password,'[password]')
                        raise AssertionError(f'{name}: {role} failed during {label}: {safe[-1800:]}')
                if time.monotonic()>deadline:raise AssertionError(f'{name}: deadline during {label}')
                time.sleep(.04)
        try:
            start('relay',['relay','--host','127.0.0.1','--ports',','.join(map(str,ports)),'--source-join-limit','1024','--max-connections','512','--max-pending-handshakes','128','--max-pending-handshakes-per-source','128'])
            def ready():
                try:
                    with socket.create_connection(('127.0.0.1',ports[0]),timeout=.2):return True
                except OSError:return False
            wait(ready,'relay')
            common=['--relay',relay,'auto-transfer','--duration',f'{int(timeout)}s','--round-timeout',f'{min(int(timeout)-5,120)}s']
            start('sender',[*common,'--listen',str(payload),'--receivers',str(count),'--join-timeout','20s','--probe-small-bytes','65536','--probe-large-bytes','262144','--max-upload-rate',rate])
            wait(lambda:'Auto transfer ready:' in text('sender'),'source readiness')
            for i in range(count):
                flags=['--seed','--max-upload-rate','8MiB/s'] if seed else []
                start(f'r{i}',[*common,'--out',str(root/f'r{i}'),*flags])
                wait(lambda:'Auto transfer admitted' in text(f'r{i}'),'admission')
            wait(lambda:children['sender'].poll() is not None,'automatic file transfer')
            wait(lambda:all(children[f'r{i}'].poll() is not None for i in range(count)),'receiver shutdown')
            rows=[json.loads(line[len('auto_transfer '):]) for line in text('sender').splitlines() if line.startswith('auto_transfer ')]
            if not any(row['event']=='completed' for row in rows):
                diagnostic='\n'.join(role+': '+text(role)[-1800:] for role in ['sender',*[f'r{i}' for i in range(count)]])
                raise AssertionError(f'{name}: transfer did not complete: '+diagnostic.replace(code,'[invitation]').replace(password,'[password]'))
            decision=next(row['value'] for row in rows if row['event']=='selection')
            if name!='constrained_mesh' and decision['mode']!='native':raise AssertionError(f'{name}: expected native, got {decision}')
            if any(row['event']=='preload' for row in rows):raise AssertionError('full-file preload reintroduced')
            rounds=[row['value'] for row in rows if row['event'] in ('probe','completed')]
            if any(row['arrival_policy']!='bounded sequential starts; no full-file preload' for row in rounds):raise AssertionError('unexpected receiver start schedule')
            if name=='constrained_mesh':
                # Cold-start trials may legitimately choose native. Assert the
                # decision contract against observed evidence, not a preloaded win.
                mesh=[row for row in rounds if row['mode']=='mesh']
                native=[row for row in rounds if row['mode']=='native']
                if len(mesh)<2 or len(native)<2:raise AssertionError('missing real paired probes')
                last=mesh[1];useful=last['peer_payload_bytes']>0 and last['sender_payload_bytes']<.9*native[1]['sender_payload_bytes']
                reason=decision['reason']
                if decision['mode']=='mesh':
                    if not useful or reason!='measured_offload_and_time_margin' or decision['estimated_mesh_seconds']>.75*decision['estimated_native_seconds']:raise AssertionError('mesh chosen without measured benefit')
                elif reason=='no_useful_peer_offload':
                    if useful:raise AssertionError('useful offload discarded without timing assessment')
                elif reason=='native_estimated_faster_or_margin_small':
                    if decision['estimated_mesh_seconds']<=.75*decision['estimated_native_seconds']:raise AssertionError('native chosen against reported time margin')
                elif reason!='inconclusive_probe':raise AssertionError('unexpected native decision')
            for i in range(count):
                actual=root/f'r{i}'/'payload.bin'
                if hashlib.sha256(actual.read_bytes()).hexdigest()!=sha:raise AssertionError('SHA256 mismatch')
                if 'Auto file verified' not in text(f'r{i}'):raise AssertionError('missing authenticated final receipt')
                if code in text(f'r{i}') or password in text(f'r{i}'):raise AssertionError('receiver credential leak')
            result=dict(case=name,receivers=count,input_bytes=size,sha256=sha,all_checksums_verified=True,decision=decision,events=rows)
            print('PASS',name,decision,flush=True);return result
        finally:
            for child in reversed(list(children.values())):
                if child.poll() is None:
                    child.terminate()
                    try:child.wait(timeout=5)
                    except subprocess.TimeoutExpired:child.kill();child.wait(timeout=5)
            for stream in streams:stream.close()


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--binary',required=True);parser.add_argument('--output',required=True)
    parser.add_argument('--case',choices=['all','few_receivers','no_seed_consent','constrained_mesh'],default='all')
    args=parser.parse_args();binary=str(Path(args.binary).resolve())
    # Native can now win the cold-start trials. Keep its full N-copy transfer
    # within the 120-second round limit too (2 MiB * 4 / 128 KiB/s = 64s).
    cases=[('few_receivers',2,1048576,True,'8MiB/s',90),('no_seed_consent',3,2097152,False,'8MiB/s',90),('constrained_mesh',4,2097152,True,'128KiB/s',170)]
    results=[];output=Path(args.output);output.parent.mkdir(parents=True,exist_ok=True)
    for case in cases:
        if args.case not in ('all',case[0]):continue
        results.append(run_case(binary,*case))
        output.write_text(json.dumps(dict(binary_sha256=hashlib.sha256(Path(binary).read_bytes()).hexdigest(),cases=results),indent=2)+'\n')


if __name__=='__main__':main()
