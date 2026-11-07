"""A sender plus B/C/D, real verified peer DATA, isolated private relay."""
import argparse
import json
from pathlib import Path
import subprocess
import sys

parser=argparse.ArgumentParser(description=__doc__)
parser.add_argument('--binary',required=True)
parser.add_argument('--output',default='mesh-demo.json')
args=parser.parse_args()
subprocess.run([sys.executable,'-B',str(Path(__file__).with_name('mesh_benchmark.py')),
                '--binary',args.binary,'--counts','3','--sizes','4194304','--modes','mesh',
                '--repeats','1','--timeout','120','--output',args.output],check=True)
row=json.loads(Path(args.output).read_text())['rows'][0]
if row['preloaded_seeder_payload_bytes']<=0:
    raise AssertionError('demo requires actual upload from the completed B seeder')
print('Verified B peer upload bytes:',row['preloaded_seeder_payload_bytes'])
