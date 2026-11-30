"""Send one verified file to three receivers through an isolated relay."""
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
if not row['all_checksums_verified'] or row['peer_payload_bytes'] != 0:
    raise AssertionError('expected verified delivery from the sender to all receivers')
print('Receivers verified:', row['receivers'])
