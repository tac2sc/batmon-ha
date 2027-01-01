#!/usr/bin/env python3
"""Sequential component qualification. Does not rerun existing results."""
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
p.add_argument('--groups', nargs='+', default=['cpu', 'memory', 'mqtt', 'async', 'core'])
a = p.parse_args()
a.output.mkdir(parents=True, exist_ok=True)
benchdir = Path(__file__).resolve().parent


def execute(group, repeat, label, options, script):
    path = a.output / f'{group}-{repeat}-{label}.json'
    if path.exists():
        raise SystemExit(f'Preserving existing result: {path}')
    cmd = [sys.executable, str(script), '--root', getattr(a, label), *options]
    t = time.time()
    run = subprocess.run(cmd, capture_output=True, text=True, env={**os.environ, 'PYTHONDONTWRITEBYTECODE': '1'})
    if run.returncode:
        path.with_suffix('.error').write_text(run.stdout + run.stderr)
        raise SystemExit(run.returncode)
    try:
        result = json.loads(run.stdout)
    except json.JSONDecodeError:
        result = [json.loads(line) for line in run.stdout.splitlines()]
    path.write_text(json.dumps(dict(label=label, started_epoch=t, ended_epoch=time.time(), command=cmd, result=result), indent=2) + '\n')
    print(path.name, flush=True)


jobs = []
if 'cpu' in a.groups:
    jobs += [('cpu', benchdir / 'bench_cpu.py', ['--devices', '1', '8', '32', '--iterations', '1000', '--repeat', '1'])]
if 'memory' in a.groups:
    for scenario in ('group', 'ambient'):
        for mode, iterations in (('timing', '20000'), ('allocations', '1000')):
            jobs += [(f'memory-{scenario}-{mode}', benchdir / 'bench_memory.py', ['--scenario', scenario, '--mode', mode, '--iterations', iterations, '--repeats', '1'])]
if 'mqtt' in a.groups:
    for scenario in ('mqtt-off', 'mqtt-on', 'flatten', 'influx', 'questdb', 'discovery'):
        # Component attribution at 8 devices; shared pipeline separately covers 1..32.
        jobs += [(f'mqtt-{scenario}', benchdir / 'bench_mqtt.py', ['--scenario', scenario, '--devices', '8', '--iterations', '1000' if scenario != 'discovery' else '30', '--repeats', '1'])]
    jobs += [('mqtt-flatten-heap', benchdir / 'bench_mqtt.py', ['--scenario', 'flatten', '--devices', '8', '--iterations', '1000', '--repeats', '1', '--measure', 'heap'])]
if 'async' in a.groups:
    for mode in ('timing', 'allocations'):
        jobs += [(f'async-{mode}', benchdir / 'bench_async.py', ['--iterations', '3000' if mode == 'timing' else '100', '--repeats', '1'] + (['--allocations'] if mode == 'allocations' else []))]
if 'core' in a.groups:
    jobs += [('core', Path(__file__).with_name('bench_core.py'), ['--iterations', '10000'])]

for group, script, options in jobs:
    for repeat in range(a.repeats):
        for label in (('baseline', 'candidate') if repeat % 2 == 0 else ('candidate', 'baseline')):
            execute(group, repeat, label, options, script)
