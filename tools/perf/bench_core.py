#!/usr/bin/env python3
"""CRC CPU/heap and future operation-count probes. Run comparisons sequentially."""
import argparse
import asyncio
import gc
import json
from pathlib import Path
import sys
import time
import tracemalloc

p = argparse.ArgumentParser()
p.add_argument('--root', required=True)
p.add_argument('--iterations', type=int, default=10000)
p.add_argument('--alloc', action='store_true')
a = p.parse_args()
sys.path.insert(0, a.root)
from bmslib.uart.modbus_rtu import crc16_modbus
from bmslib import FuturesPool

async def future_probe():
    pool = FuturesPool()
    loop = asyncio.get_running_loop()
    original = loop.call_later
    timers = 0
    def counted(*args, **kwargs):
        nonlocal timers
        timers += 1
        return original(*args, **kwargs)
    loop.call_later = counted
    try:
        for i in range(1000):
            with pool.acquire(i):
                pool.set_result(i, i)
                assert await pool.wait_for(i, 5) == i
    finally:
        loop.call_later = original
    return dict(completed=1000, timers_created=timers, pending=len(pool._futures), tasks=len(asyncio.all_tasks()))

out = dict(root=a.root, futures=asyncio.run(future_probe()), results=[])
for size in (6, 32, 64, 128, 256):
    data = bytes(range(256))[:size]
    expected = crc16_modbus(data)
    for _ in range(100):
        assert crc16_modbus(data) == expected
    gc.collect()
    if a.alloc:
        tracemalloc.start()
    cpu0 = time.process_time()
    value = 0
    for _ in range(a.iterations):
        value ^= crc16_modbus(data)
    cpu = time.process_time() - cpu0
    r = dict(bytes=size, iterations=a.iterations, cpu_s=cpu, crc=expected, xor=value)
    if a.alloc:
        r['heap_current_bytes'], r['heap_peak_bytes'] = tracemalloc.get_traced_memory()
        tracemalloc.stop()
    out['results'].append(r)
print(json.dumps(out, sort_keys=True))
