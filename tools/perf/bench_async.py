#!/usr/bin/env python3
"""Offline real scanner-connect path; run baseline/candidate SERIALIZED.

Example (same script, separate fresh processes, alternate roots):
  python tools/perf/bench_async.py --root ../baseline
  python tools/perf/bench_async.py --root .

No radio, adapter, network, or production process access. These are synthetic
reconnect stress workloads, not estimates of normal sampling CPU or energy.
Tracemalloc is opt-in and must be run separately from timing qualification.
"""

import argparse
import asyncio
import gc
import json
import logging
from pathlib import Path
import platform
import resource
import sys
import time
from types import SimpleNamespace


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--root', type=Path, required=True)
    parser.add_argument('--iterations', type=int, default=3000)
    parser.add_argument('--warmup', type=int, default=100)
    parser.add_argument('--repeats', type=int, default=5)
    parser.add_argument('--devices', default='1,4,8,16,32,256')
    parser.add_argument('--positions', default='head,middle,tail')
    parser.add_argument('--allocations', action='store_true')
    args = parser.parse_args()
    root = args.root.resolve()
    if not (root / 'bmslib/ble/bt.py').is_file():
        parser.error('--root must contain bmslib/ble/bt.py')
    sizes = [int(n) for n in args.devices.split(',')]
    positions = args.positions.split(',')
    if (min(sizes + [args.iterations, args.repeats]) < 1 or args.warmup < 0
            or any(p not in ('head', 'middle', 'tail') for p in positions)):
        parser.error('positive sizes/iterations/repeats and positions head,middle,tail required')
    sys.path.insert(0, str(root))
    from bmslib.ble import bt
    if not Path(bt.__file__).resolve().is_relative_to(root):
        raise RuntimeError('wrong import root: ' + bt.__file__)
    logging.disable(logging.CRITICAL)
    target = 'AA:BB:CC:DD:EE:FF'

    class Scanner:
        devices = []

        def __init__(self, **kwargs):
            self.discovered_devices = self.devices

        async def start(self):
            pass

        async def stop(self):
            pass

    class Client:
        async def disconnect(self):
            raise AssertionError('success scenario unexpectedly disconnected')

    class Bms(bt.BtBms):
        def __init__(self):
            # No real BleakClient / adapters. Exercise the actual inherited path.
            self.address = target
            self.name = 'benchmark'
            self._adapter = None
            self.logger = logging.getLogger('benchmark')
            self.client = Client()
            self.connects = 0

        async def _connect_client(self, timeout, scan_on_not_found=True):
            assert timeout == 10 and scan_on_not_found is False
            self.connects += 1

    bt.BleakScanner = Scanner
    bt.BtBms.shutdown = False
    metadata = dict(root=str(root), module=str(Path(bt.__file__).resolve()),
                    python=sys.version, platform=platform.platform(),
                    mode='allocations' if args.allocations else 'timing',
                    iterations=args.iterations, warmup=args.warmup)

    async def measure(size, position, repeat):
        Scanner.devices = [SimpleNamespace(address='00:00:00:00:%02X:%02X' % divmod(n, 256))
                           for n in range(size)]
        index = {'head': 0, 'middle': size // 2, 'tail': size - 1}[position]
        Scanner.devices[index].address = target.lower()
        bms = Bms()
        for _ in range(args.warmup):
            await bms._connect_with_scanner()
        gc.collect()
        before = resource.getrusage(resource.RUSAGE_SELF)
        if args.allocations:
            import tracemalloc
            tracemalloc.start()
        wall_start, cpu_start = time.perf_counter(), time.process_time()
        for _ in range(args.iterations):
            await bms._connect_with_scanner()
        cpu_s, wall_s = time.process_time() - cpu_start, time.perf_counter() - wall_start
        memory = {}
        if args.allocations:
            current, peak = tracemalloc.get_traced_memory()
            tracemalloc.stop()
            memory = dict(traced_current_bytes=current, traced_peak_bytes=peak)
        after = resource.getrusage(resource.RUSAGE_SELF)
        assert bms.connects == args.warmup + args.iterations
        record = dict(metadata, devices=size, position=position, repeat=repeat,
                      cpu_s=cpu_s, wall_s=wall_s,
                      cpu_ns_per_connect=cpu_s * 1e9 / args.iterations,
                      voluntary_context_switches=after.ru_nvcsw - before.ru_nvcsw,
                      involuntary_context_switches=after.ru_nivcsw - before.ru_nivcsw,
                      process_peak_rss_kib=after.ru_maxrss,
                      active_tasks=len(asyncio.all_tasks()), **memory)
        print(json.dumps(record, sort_keys=True), flush=True)

    async def run():
        for repeat in range(args.repeats):
            for size in sizes:
                for position in positions:
                    await measure(size, position, repeat)

    asyncio.run(run())


if __name__ == '__main__':
    main()
