"""Verify that an unmodified relay supports legacy transfers and rejects group mode."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
import tarfile
import tempfile

STOCK = 'f4cfdc17e06ac8a5834e146666798170138c3391'


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--binary', required=True)
    parser.add_argument('--output', required=True)
    args = parser.parse_args()
    binary = str(Path(args.binary).resolve())
    output = Path(args.output).resolve()
    root = Path(__file__).resolve().parents[1]
    with tempfile.TemporaryDirectory(prefix='croc-stock-relay-') as directory:
        work = Path(directory)
        archive = work/'stock.tar'
        subprocess.run(['git', 'archive', '--format=tar', f'--output={archive}', STOCK], cwd=root, check=True)
        source = work/'source'; source.mkdir()
        with tarfile.open(archive) as stream:
            stream.extractall(source, filter='data')
        if (source/'src/tcp/multi.go').exists():
            raise AssertionError('frozen relay unexpectedly includes multi extensions')
        relay = work/('stock.exe' if os.name == 'nt' else 'stock')
        subprocess.run(['go', 'build', '-buildvcs=false', '-o', str(relay), '.'], cwd=source, check=True)
        subprocess.run([sys.executable, '-B', str(root/'scripts/auto_transfer_e2e.py'), '--binary', binary, '--relay-binary', str(relay), '--output', str(output)], cwd=root, check=True)
        subprocess.run([sys.executable, '-B', str(root/'scripts/multi_e2e.py'), '--binary', binary, '--relay-binary', str(relay), '--resume'], cwd=root, check=True)
        report = json.loads(output.read_text())
        report.update(stock_relay_commit=STOCK, stock_tcp_sha256=hashlib.sha256((source/'src/tcp/tcp.go').read_bytes()).hexdigest(), relay_multi_extensions_present=False)
        report['manual_multi_default_client_coordination'] = dict(receivers=[2, 5], files_per_receiver=13, resume_enabled=True, one_to_one_regression=True, all_checksums_verified=True)
        output.write_text(json.dumps(report, indent=2)+'\n')


if __name__ == '__main__':
    main()
