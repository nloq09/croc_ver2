"""Verify that an unmodified relay rejects distribution rooms."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import subprocess
import tarfile
import tempfile

from mesh_exchange_e2e import run_case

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
        report = run_case(binary, b'croc group rejection fixture', 30, str(relay))
        report.update(stock_relay_commit=STOCK, stock_tcp_sha256=hashlib.sha256((source/'src/tcp/tcp.go').read_bytes()).hexdigest(), relay_multi_extensions_present=False)
        output.parent.mkdir(parents=True, exist_ok=True)
        output.write_text(json.dumps(report, indent=2)+'\n')


if __name__ == '__main__':
    main()
