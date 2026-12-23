#!/usr/bin/env python3
"""Run the documented representative matrix serially, never alongside another case."""
import argparse
import json
from pathlib import Path
import subprocess
import sys
ROOT = Path(__file__).resolve().parent.parent

def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--output',type=Path,required=True)
    parser.add_argument('--cases',nargs='*')
    args=parser.parse_args()
    names=args.cases or json.loads((ROOT/'benchmarks/scenarios/campaign.json').read_text())
    if len(names)>50 or any(not name.replace('-','').isalnum() for name in names):
        parser.error('invalid bounded scenario list')
    for number,name in enumerate(names,1):
        print(f'[{number}/{len(names)}] {name}',flush=True)
        subprocess.run([sys.executable,str(ROOT/'scripts/benchmark.py'),'--config',str(ROOT/f'benchmarks/scenarios/{name}.toml'),'--output',str(args.output/(name+'.json')),'--label','m7-final'],cwd=ROOT,check=True)

if __name__=='__main__':
    main()
