#!/usr/bin/env python3
"""Offline real-decoder -> MQTT replay. No Bluetooth/broker connection is made.
Run the SAME harness with --root pointing at each revision; JSON on stdout.
CPU runs are uninstrumented; --alloc measures Python heap separately.
"""
import argparse
import asyncio
import gc
import hashlib
import json
import logging
import os
from pathlib import Path
import resource
import statistics
import struct
import sys
import time
import tracemalloc
from types import SimpleNamespace


def memory():
    result = {}
    for name in ('status', 'smaps_rollup'):
        try:
            for line in Path('/proc/self/' + name).read_text().splitlines():
                key, _, val = line.partition(':')
                if key in ('VmRSS', 'VmHWM', 'Pss'):
                    result[key + '_kib'] = int(val.split()[0])
        except (OSError, ValueError):
            pass
    return result


def percentile(values, p):
    return sorted(values)[min(len(values) - 1, int((len(values) - 1) * p))] if values else None


def frame(cmd, payload):
    b = bytes((0xdd, cmd, 0, len(payload))) + payload
    return b + ((-sum(b[2:])) & 65535).to_bytes(2, 'big') + b'\x77'


def fixtures():
    # 16S, 52.8 V, discharging 5 A, 70 / 100 Ah, 3 NTCs, MOS on.
    info = struct.pack('>HhHHHHHHHBBBBBHHH', 5280, -500, 7000, 10000,
                       123, 0x3021, 1, 0, 0, 0x80, 70, 3, 16, 3, 2981, 2991, 3001)
    cells = struct.pack('>16H', *(3300 + i % 7 for i in range(16)))
    return frame(3, info), frame(4, cells)


class Recorder:
    def __init__(self):
        self.count = self.volume = self.failures = 0
        self.digest = hashlib.sha256()
        self.fail = False

    def publish(self, topic, payload, qos=0, retain=False):
        if self.fail:
            self.failures += 1
            return SimpleNamespace(rc=4)
        data = str(payload).encode()
        self.count += 1
        self.volume += len(data)
        self.digest.update(topic.encode() + b'\0' + data + bytes((qos, retain)))
        return SimpleNamespace(rc=0)


async def run(args):
    from bmslib import FuturesPool
    from bmslib.models.jbd import JbdBt
    from bmslib.uart.modbus_rtu import extract_read_frame
    from bmslib.models.daly import DalyBt
    from bmslib.test.data import daly_fixtures
    import bmslib.mqtt_util as mqtt

    logging.disable(logging.CRITICAL)
    clock = [100.0]
    mqtt.time = SimpleNamespace(monotonic=lambda: clock[0], time=lambda: 1700000000 + clock[0])
    mqtt.set_json_topics(args.json_topics)
    rec = Recorder()
    basic, cells_frame = fixtures()
    devices = []
    for i in range(args.devices):
        protocol = args.protocol if args.protocol != 'mixed' else ('jbd' if i % 2 == 0 else 'daly')
        bms = (JbdBt if protocol == 'jbd' else DalyBt)(f'02:00:00:00:00:{i:02X}', name=f'perf{i}')
        if protocol == 'jbd':
            async def query(cmd, **kw):
                return basic if cmd == 3 else cells_frame
        else:
            bms._states = {'num_cycles': 123}
            async def query(cmd, **kw):
                return daly_fixtures.ALL_SOC[0]['raw']
        bms._q = query
        devices.append((bms, protocol, f'batmon/perf{i}'))

    lag, latencies, loop_lag = [], [], []
    max_tasks = 0
    processed = 0
    memory_series = []
    pool = FuturesPool()
    # Independent wire fixture: precomputed baseline-compatible CRC, not the
    # implementation under measurement. 16 registers in a normal RTU reply.
    body = bytes((1, 3, 32)) + bytes(range(32))
    crc = 0xffff
    for b in body:
        crc ^= b
        for _ in range(8):
            crc = (crc >> 1) ^ (0xa001 if crc & 1 else 0)
    uart_frame = body + crc.to_bytes(2, 'little')

    async def one(dev, cycle, record):
        nonlocal processed, max_tasks
        if record and max_tasks == 0:
            max_tasks = len(asyncio.all_tasks())
        bms, protocol, topic = dev
        start = time.perf_counter()
        if args.scenario == 'uart':
            buffer = bytearray(uart_frame[:12])
            assert extract_read_frame(buffer, 1) is None
            buffer += uart_frame[12:]
            assert extract_read_frame(buffer, 1) == (1, 3, bytes(range(32)))
            assert not buffer
        elif args.scenario == 'futures':
            with pool.acquire(topic):
                pool.set_result(topic, cycle)
                assert await pool.wait_for(topic, 5) == cycle
        else:
            if protocol == 'jbd':
                sample = await bms.fetch()
                cells = await bms.fetch_voltages()
            else:
                sample = await bms.fetch_soc(sample_kwargs={'charge': 70., 'switches': {'charge': True, 'discharge': True}})
                cells = [3300 + i % 7 for i in range(16)]
            sample.timestamp = 1700000000 + clock[0]
            sample.num_samples = cycle
            if args.scenario in ('changing', 'recovery'):
                sample.current += (cycle % 17) * 0.01
                cells[cycle % len(cells)] += cycle % 3
            if args.scenario == 'recovery' and cycle % 37 == 0:
                mqtt.forget_published(topic)
                rec.fail = cycle % 74 == 0
            mqtt.publish_sample(rec, topic, sample)
            mqtt.publish_cell_voltages(rec, topic, cells)
            mqtt.publish_temperatures(rec, topic, sample.temperatures)
            rec.fail = False
        if record:
            processed += 1
            # Bounded reservoir: earliest 8192 observations, not unbounded retention.
            if len(latencies) < 8192:
                latencies.append(time.perf_counter() - start)

    async def batch(cycle, record):
        nonlocal max_tasks
        tick = time.perf_counter()
        # A concurrent task per monitored device; no fake transport sleeps.
        await asyncio.gather(*(one(d, cycle, record) for d in devices))
        if record:
            if len(lag) < 8192:
                lag.append(time.perf_counter() - tick)
        clock[0] += args.period

    for cycle in range(args.warmup):
        await batch(cycle, False)
    mqtt._last_values.clear()
    rec = Recorder()
    gc.collect()
    before_mem = memory()
    gc_before = gc.get_stats()
    if args.alloc:
        tracemalloc.start()
        snap_before = tracemalloc.take_snapshot()
    async def heartbeat():
        while True:
            target = time.perf_counter() + .001
            await asyncio.sleep(.001)
            if len(loop_lag) < 8192:
                loop_lag.append(max(0., time.perf_counter() - target))
    monitor = None if args.no_observer else asyncio.create_task(heartbeat())
    await asyncio.sleep(0)
    usage0 = resource.getrusage(resource.RUSAGE_SELF)
    cpu0, wall0 = time.process_time(), time.perf_counter()
    cycles = 0
    if args.scenario == 'idle':
        await asyncio.sleep(args.duration or 2)
    else:
        while cycles < args.cycles or (args.duration and time.perf_counter() - wall0 < args.duration):
            await batch(cycles, True)
            cycles += 1
            if args.duration and (not memory_series or time.perf_counter() - wall0 - memory_series[-1]['elapsed_s'] >= 1):
                memory_series.append(dict(elapsed_s=time.perf_counter() - wall0, samples=processed,
                                          tasks=len(asyncio.all_tasks()), cache_entries=len(mqtt._last_values), **memory()))
            if args.pace:
                await asyncio.sleep(args.pace)
    cpu, wall = time.process_time() - cpu0, time.perf_counter() - wall0
    usage1 = resource.getrusage(resource.RUSAGE_SELF)
    if monitor is not None:
        monitor.cancel()
        try:
            await monitor
        except asyncio.CancelledError:
            pass
    alloc = {}
    if args.alloc:
        current, peak = tracemalloc.get_traced_memory()
        snap_after = tracemalloc.take_snapshot()
        diffs = snap_after.compare_to(snap_before, 'lineno')
        alloc = {'traced_current_bytes': current, 'traced_peak_bytes': peak,
                 'retained_positive_bytes': sum(max(0, d.size_diff) for d in diffs),
                 'retained_positive_count': sum(max(0, d.count_diff) for d in diffs)}
        tracemalloc.stop()
    after_mem = memory()
    sources = ('bmslib/__init__.py', 'bmslib/mqtt_util.py', 'bmslib/wire/fields.py',
               'bmslib/uart/modbus_rtu.py', 'bmslib/models/jbd.py', 'bmslib/models/daly.py')
    return dict(schema=1, root=str(args.root), python=sys.version, pid=os.getpid(),
                source_sha256={p: hashlib.sha256((args.root / p).read_bytes()).hexdigest() for p in sources},
                harness_sha256=hashlib.sha256(Path(__file__).read_bytes()).hexdigest(),
                scenario=args.scenario, protocol=args.protocol, devices=args.devices,
                cycles=cycles, samples=processed, period_simulated_s=args.period, pace_s=args.pace,
                warmup=args.warmup, json_topics=args.json_topics, instrumented=args.alloc,
                observer_enabled=not args.no_observer,
                user_cpu_s=usage1.ru_utime-usage0.ru_utime, system_cpu_s=usage1.ru_stime-usage0.ru_stime,
                voluntary_context_switches=usage1.ru_nvcsw-usage0.ru_nvcsw,
                involuntary_context_switches=usage1.ru_nivcsw-usage0.ru_nivcsw,
                cpu_s=cpu, wall_s=wall, cpu_us_per_sample=cpu / processed * 1e6 if processed else None,
                cpu_s_per_device=cpu / args.devices, samples_per_s=processed / wall,
                rss_before=before_mem, rss_after=after_mem,
                peak_rss_kib=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,
                allocations=alloc, tasks_after=len(asyncio.all_tasks()), max_tasks_observed=max_tasks,
                pending_pool=len(pool._futures), mqtt_cache_entries=len(mqtt._last_values),
                mqtt_publications=rec.count, payload_bytes=rec.volume, mqtt_failed_attempts=rec.failures,
                publication_sha256=rec.digest.hexdigest(),
                latency_us={str(p): percentile(latencies, p) * 1e6 if latencies else None for p in (.5, .95, .99)},
                batch_event_loop_latency_us={str(p): percentile(lag, p) * 1e6 if lag else None for p in (.5, .95, .99)},
                event_loop_lag_us={str(p): percentile(loop_lag, p) * 1e6 if loop_lag else None for p in (.5, .95, .99)},
                gc_collections=[b['collections'] - a['collections'] for a, b in zip(gc_before, gc.get_stats())],
                memory_series=memory_series, loadavg=os.getloadavg())


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('--root', type=Path, required=True)
    p.add_argument('--devices', type=int, default=1, choices=(1, 4, 8, 16, 32))
    p.add_argument('--cycles', type=int, default=1000)
    p.add_argument('--warmup', type=int, default=100)
    p.add_argument('--duration', type=float, default=0)
    p.add_argument('--pace', type=float, default=0)
    p.add_argument('--period', type=float, default=1)
    p.add_argument('--protocol', choices=('jbd', 'daly', 'mixed'), default='mixed')
    p.add_argument('--scenario', choices=('stable', 'changing', 'recovery', 'futures', 'uart', 'idle'), default='stable')
    p.add_argument('--json-topics', action='store_true')
    p.add_argument('--alloc', action='store_true')
    p.add_argument('--no-observer', action='store_true', help='disable 1ms observer for realistic paced/idle CPU')
    args = p.parse_args()
    args.root = args.root.resolve()
    sys.path.insert(0, str(args.root))
    print(json.dumps(asyncio.run(run(args)), sort_keys=True))


if __name__ == '__main__':
    main()
