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


def run_case(binary, name, count, size, seed, rate, timeout, relay_binary=None):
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
            executable=relay_binary if role=='relay' and relay_binary else binary
            child=subprocess.Popen([executable,*args],env=env,stdin=subprocess.DEVNULL,stdout=stream,stderr=stream,cwd=root)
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
            # Each upgraded endpoint gets exactly one relay admission from
            # localhost. Any hidden lobby, peer room or new file connection fails.
            join_limit = 1024 if relay_binary else count+1
            relay_args=['relay','--host','127.0.0.1','--ports',','.join(map(str,ports)),'--source-join-limit',str(join_limit),'--max-pending-handshakes','128','--max-pending-handshakes-per-source','128']
            if not relay_binary:relay_args+=['--max-connections','512']
            start('relay',relay_args)
            def ready():
                try:
                    with socket.create_connection(('127.0.0.1',ports[0]),timeout=.2):return True
                except OSError:return False
            wait(ready,'relay')
            common=['--relay',relay,'auto-transfer','--duration',f'{int(timeout)}s','--round-timeout',f'{min(int(timeout)-5,120)}s']
            sender_begin=time.monotonic()
            sender=start('sender',[*common,'--listen',str(payload),'--receivers',str(count),'--join-timeout','20s','--max-upload-rate',rate])
            if relay_binary:
                if sender.wait(timeout=15)==0 or 'relay supports pairwise rooms only' not in text('sender') or 'Auto transfer ready:' in text('sender'):
                    raise AssertionError('stock relay did not reject group transfer before starting the session')
                print('PASS stock relay rejects group transfer before admission',flush=True)
                return dict(case='stock_relay_rejects_group',group_admitted=False,reported_upgrade_required=True)
            wait(lambda:'Auto transfer ready:' in text('sender'),'source readiness')
            for i in range(count):
                flags=['--seed','--max-upload-rate','8MiB/s'] if seed else []
                start(f'r{i}',[*common,'--out',str(root/f'r{i}'),*flags])
                wait(lambda:'Auto transfer admitted' in text(f'r{i}'),'admission')
            wait(lambda:children['sender'].poll() is not None,'automatic file transfer')
            wait(lambda:all(children[f'r{i}'].poll() is not None for i in range(count)),'receiver shutdown')
            session_wall=time.monotonic()-sender_begin
            rows=[json.loads(line[len('auto_transfer '):]) for line in text('sender').splitlines() if line.startswith('auto_transfer ')]
            if not any(row['event']=='completed' for row in rows):
                diagnostic='\n'.join(role+': '+text(role)[-1800:] for role in ['sender',*[f'r{i}' for i in range(count)]])
                raise AssertionError(f'{name}: transfer did not complete: '+diagnostic.replace(code,'[invitation]').replace(password,'[password]'))
            decision=next(row['value'] for row in rows if row['event']=='selection')
            expected='mesh' if name in ('constrained_mesh','unlimited_mesh') else 'native'
            if decision['mode']!=expected:raise AssertionError(f'{name}: expected {expected}, got {decision}')
            if any(row['event'] in ('preload','probe','probe_seconds') for row in rows):raise AssertionError('separate probe or full-file preload reintroduced')
            rounds=[row['value'] for row in rows if row['event']=='completed']
            if len(rounds)!=1 or rounds[0]['bytes']!=size:raise AssertionError('expected exactly one requested-file round')
            if any(row['arrival_policy']!='bounded sequential starts; no full-file preload' for row in rounds):raise AssertionError('unexpected receiver start schedule')
            if name=='constrained_mesh':
                # Useful peer exchange is measured on the requested file itself.
                actual=rounds[0]
                if actual['peer_payload_bytes']<=0 or actual['sender_payload_bytes']>=size*count:raise AssertionError('no useful actual-file offload')
            if expected=='mesh' and decision['reason']!='seeded_cohort_no_probe':raise AssertionError('missing heuristic decision reason')
            if expected=='native' and rounds[0]['peer_payload_bytes']!=0:
                raise AssertionError('source-only transfer used receiver uploads')
            if any(key.startswith('estimated_') for key in decision):raise AssertionError('fabricated engine ETA without probes')
            for i in range(count):
                actual=root/f'r{i}'/'payload.bin'
                if hashlib.sha256(actual.read_bytes()).hexdigest()!=sha:raise AssertionError('SHA256 mismatch')
                if 'Auto file verified' not in text(f'r{i}'):raise AssertionError('missing authenticated final receipt')
                if text(f'r{i}').count('Auto receiving via')!=1:raise AssertionError('receiver ran more than one file round')
                if code in text(f'r{i}') or password in text(f'r{i}'):raise AssertionError('receiver credential leak')
            result=dict(case=name,receivers=count,input_bytes=size,sha256=sha,all_checksums_verified=True,separate_probe_rounds=0,session_wall_seconds=session_wall,decision=decision,events=rows)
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
    parser.add_argument('--relay-binary',help='independent unmodified relay binary; ordinary room protocol only')
    parser.add_argument('--case',choices=['all','few_receivers','no_seed_consent','constrained_mesh','small_file','quick_native','unlimited_mesh'],default='all')
    args=parser.parse_args();binary=str(Path(args.binary).resolve())
    relay_binary=str(Path(args.relay_binary).resolve()) if args.relay_binary else None
    cases=[('few_receivers',2,1048576,True,'8MiB/s',90),('no_seed_consent',3,2097152,False,'8MiB/s',90),('constrained_mesh',4,2097152,True,'128KiB/s',90),('small_file',3,65536,True,'128KiB/s',90),('quick_native',3,1048576,True,'8MiB/s',90),('unlimited_mesh',3,1048576,True,'0',90)]
    results=[];output=Path(args.output);output.parent.mkdir(parents=True,exist_ok=True)
    for case in cases:
        if args.case not in ('all',case[0]):continue
        results.append(run_case(binary,*case,relay_binary=relay_binary))
        report=dict(binary_sha256=hashlib.sha256(Path(binary).read_bytes()).hexdigest(),relay_protocol='stock-pairwise' if relay_binary else 'group-room',cases=results)
        if relay_binary:report['relay_binary_sha256']=hashlib.sha256(Path(relay_binary).read_bytes()).hexdigest()
        output.write_text(json.dumps(report,indent=2)+'\n')
        if relay_binary:
            break


if __name__=='__main__':main()
