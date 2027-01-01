#!/usr/bin/env python3
"""Serialized alternating replay comparisons; preserves every child result."""
import argparse
import json
import os
from pathlib import Path
import subprocess
import sys
import time

p = argparse.ArgumentParser(description=__doc__)
p.add_argument('--baseline', required=True)
p.add_argument('--candidate', required=True)
p.add_argument('--output', type=Path, required=True)
p.add_argument('--repeats', type=int, default=5)
p.add_argument('--samples', type=int, default=16000)
p.add_argument('--scenarios', nargs='+', default=['stable', 'changing', 'recovery', 'futures', 'idle'])
p.add_argument('--devices', type=int, nargs='+', default=[1, 4, 8, 16, 32])
p.add_argument('--alloc', action='store_true')
p.add_argument('--json-topics', action='store_true')
a = p.parse_args()
a.output.mkdir(parents=True, exist_ok=True)
script = Path(__file__).with_name('replay.py')
for scenario in a.scenarios:
    for devices in a.devices:
        for repeat in range(a.repeats):
            for label in (('baseline', 'candidate') if repeat % 2 == 0 else ('candidate', 'baseline')):
                path = a.output / f'{scenario}-{devices}-{repeat}-{label}.json'
                if path.exists():
                    raise SystemExit(f'Preserving existing result: {path}')
                cmd = [sys.executable, str(script), '--root', getattr(a, label), '--devices', str(devices),
                       '--cycles', str(max(200, a.samples // devices)), '--scenario', scenario]
                if a.json_topics:
                    cmd += ['--json-topics']
                if a.alloc:
                    cmd += ['--alloc']
                t = time.time()
                result = subprocess.run(cmd, capture_output=True, text=True, env={**os.environ, 'PYTHONDONTWRITEBYTECODE': '1'})
                if result.returncode:
                    path.with_suffix('.error').write_text(result.stderr + result.stdout)
                    raise SystemExit(result.returncode)
                record = json.loads(result.stdout)
                record.update(label=label, repetition=repeat, started_epoch=t, command=cmd)
                path.write_text(json.dumps(record, indent=2, sort_keys=True) + '\n')
                print(path.name, f"cpu={record['cpu_s']:.4f}", flush=True)
