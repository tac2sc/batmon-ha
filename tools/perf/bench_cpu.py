#!/usr/bin/env python3
"""Offline production-path replay. Run baseline/candidate SEQUENTIALLY.

Example:
  python tools/perf/bench_cpu.py --root ../baseline \
      --iterations 1000 --repeat 7 --output baseline.json

No Bluetooth, serial, MQTT, network, sleeps, or background tasks are used. All
fixtures are deterministic. Rates are synthetic throughput, not radio savings.
"""
import argparse
import cProfile
import hashlib
import json
import logging
import math
import os
from pathlib import Path
import platform
import statistics
import subprocess
import sys
import time

SCENARIOS = ('cell_stats_4', 'cell_stats_16', 'cell_stats_32', 'cell_stats_200',
             'jk_notify_20', 'jk_notify_300', 'jk_notify_debug',
             'jk04_decode', 'ogt_full', 'ogt_fragmented', 'ogt_burst', 'ogt_malformed',
             'modbus_crc_control')


def sha(value):
    return hashlib.sha256(value).hexdigest()


def ogt_raw():
    raw = bytearray(56)
    raw[0:4] = (13200).to_bytes(4, 'little')
    raw[4:8] = (-927).to_bytes(4, 'little', signed=True)
    raw[14:16] = (90).to_bytes(2, 'little')
    raw[16:18] = (2931).to_bytes(2, 'little')
    raw[22:30] = (3300).to_bytes(2, 'little') * 4
    raw[54:56] = sum(raw[:54]).to_bytes(2, 'big')
    return bytes(raw)


def prepare(scenario, device_count):
    # Imports occur only after --root is installed at sys.path[0]. Fixture and
    # production module loading is deliberately OUTSIDE the timed region.
    from bmslib.models.jikong import JKBt
    from bmslib.models.jk04 import decode_jk04_status
    from bmslib.models.offgridtec import OffgridtecBt
    from bmslib.test.data import jk04_fixtures, jk_fixtures
    from bmslib.uart.modbus_rtu import crc16_modbus
    from bmslib.wire.fields import cell_stats

    result = []
    frame = jk_fixtures.ISSUE_365_B2A8S20P['status_frame']
    jk04_frame = jk04_fixtures.B2A24S_CELL_INFO
    raw = ogt_raw()
    fixture_bytes = frame + jk04_frame + raw
    units = device_count

    if scenario.startswith('cell_stats_'):
        n = int(scenario.rsplit('_', 1)[1])
        # Stable and changing measurements mixed without random-number cost in
        # timing; includes ties, zero-valued cells and high-voltage boundaries.
        variants = [[3300 + (i * 7 + j) % 15 for i in range(n)] for j in range(8)]
        variants[0][0] = 0
        variants[0][-1] = 5000
        fixture_bytes = json.dumps(variants).encode()
        turn = 0

        def run():
            nonlocal result, turn
            values = variants[turn % len(variants)]
            result = [cell_stats(values) for _ in range(device_count)]
            turn += 1

        def observe():
            # Signature independent of warmup/iteration count.
            return [cell_stats(v) for v in variants]

    elif scenario.startswith('jk_notify_'):
        devices = [JKBt('00:11:22:33:44:55', name='offline-cpu')
                   for _ in range(device_count)]
        level = logging.DEBUG if scenario == 'jk_notify_debug' else logging.INFO
        # A NullHandler measures log-record construction without I/O variance.
        # Production log configuration is not changed for other processes.
        logger = logging.Logger('offline-cpu-isolated', level)
        logger.addHandler(logging.NullHandler())
        for bms in devices:
            bms.logger = logger
            bms.is_new_11fw_32s = True
            bms.num_cells = 4  # captured issue #365 frame
            assert bms._status_frame_implausible(frame) is None
        size = 300 if scenario == 'jk_notify_300' else 20
        chunks = tuple(frame[i:i + size] for i in range(0, len(frame), size))

        def run():
            for bms in devices:
                for chunk in chunks:
                    bms._notification_handler(None, chunk)

        def observe():
            return [(bytes(bms._resp_table[2][0]).hex(), bytes(bms._buffer).hex())
                    for bms in devices]

    elif scenario == 'jk04_decode':
        def run():
            nonlocal result
            result = [decode_jk04_status(jk04_frame) for _ in range(device_count)]

        def observe():
            return result

    elif scenario.startswith('ogt_'):
        devices = [OffgridtecBt('00:11:22:33:44:55', name='offline-cpu')
                   for _ in range(device_count)]
        logger = logging.Logger('offline-cpu-isolated', logging.INFO)
        logger.addHandler(logging.NullHandler())
        for bms in devices:
            bms.logger = logger
        wire = b'\xb6' + raw.hex().upper().encode('ascii') + b'\x03' * 8
        if scenario == 'ogt_burst':
            wire *= 8
            units *= 8
        elif scenario == 'ogt_malformed':
            # Invalid text and checksum errors must still resync to good data.
            bad = bytearray(raw)
            bad[0] ^= 1
            wire = b'\xb6' + b'G' * 112 + b'\xb6' + bad.hex().encode('ascii') + wire
        size = 20 if scenario == 'ogt_fragmented' else len(wire)
        chunks = tuple(wire[i:i + size] for i in range(0, len(wire), size))

        def run():
            for bms in devices:
                for chunk in chunks:
                    bms._notification_handler(None, chunk)

        def observe():
            return [(bms._last_record, bytes(bms._buffer).hex()) for bms in devices]

    elif scenario == 'modbus_crc_control':
        # Measure the shared CRC independently of notification processing.
        payload = frame[:190]
        fixture_bytes = payload

        def run():
            nonlocal result
            result = [crc16_modbus(payload) for _ in range(device_count)]

        def observe():
            return result
    else:
        raise ValueError(scenario)

    return run, observe, units, sha(fixture_bytes)


def percentile(values, p):
    values = sorted(values)
    pos = (len(values) - 1) * p
    lo, hi = math.floor(pos), math.ceil(pos)
    return values[lo] + (values[hi] - values[lo]) * (pos - lo)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--root', type=Path, required=True)
    parser.add_argument('--revision', help='Baseline SHA when --root is an exported tree without .git')
    parser.add_argument('--scenario', choices=SCENARIOS, action='append')
    parser.add_argument('--devices', type=int, nargs='+', default=[1, 4, 8, 16, 32])
    parser.add_argument('--iterations', type=int, default=1000)
    parser.add_argument('--warmup', type=int, default=100)
    parser.add_argument('--repeat', type=int, default=7)
    parser.add_argument('--output', type=Path)
    parser.add_argument('--profile', type=Path, help='Separate cProfile run; not comparable timing')
    args = parser.parse_args()
    root = args.root.resolve()
    if not (root / 'bmslib').is_dir():
        parser.error('--root must contain bmslib/')
    if min(args.devices + [args.iterations, args.repeat]) < 1 or args.warmup < 0:
        parser.error('devices, iterations and repeat must be positive; warmup nonnegative')
    sys.path.insert(0, str(root))
    import bmslib.models.jikong as imported
    assert Path(imported.__file__).resolve().is_relative_to(root), imported.__file__

    def git(*parts):
        proc = subprocess.run(['git', '-C', str(root), *parts], text=True,
                              stdout=subprocess.PIPE, stderr=subprocess.PIPE)
        return proc.stdout.strip() if proc.returncode == 0 else None

    sources = ['bmslib/models/jikong.py', 'bmslib/models/jk04.py',
               'bmslib/models/offgridtec.py', 'bmslib/wire/fields.py',
               'bmslib/uart/modbus_rtu.py']
    metadata = dict(root=str(root), revision=args.revision or git('rev-parse', 'HEAD'),
                    git_status=git('status', '--short'), python=sys.version,
                    executable=sys.executable, platform=platform.platform(),
                    cpu_count=os.cpu_count(), load_before=os.getloadavg(),
                    script_sha256=sha(Path(__file__).read_bytes()),
                    source_sha256={p: sha((root / p).read_bytes()) for p in sources},
                    clock=time.get_clock_info('process_time')._asdict()
                    if hasattr(time.get_clock_info('process_time'), '_asdict') else
                    vars(time.get_clock_info('process_time')),
                    qualification='profile-only' if args.profile else 'synthetic-throughput')
    rows = []
    profile = cProfile.Profile() if args.profile else None
    for scenario in args.scenario or SCENARIOS:
        for devices in args.devices:
            run, observe, units, fixture_sha = prepare(scenario, devices)
            for _ in range(args.warmup):
                run()
            samples = []
            for repeat in range(args.repeat):
                if profile:
                    profile.enable()
                cpu0, wall0 = time.process_time_ns(), time.perf_counter_ns()
                for _ in range(args.iterations):
                    run()
                wall_ns = time.perf_counter_ns() - wall0
                cpu_ns = time.process_time_ns() - cpu0
                if profile:
                    profile.disable()
                samples.append(dict(repeat=repeat, cpu_ns=cpu_ns, wall_ns=wall_ns,
                                    cpu_ns_per_frame=cpu_ns / (args.iterations * units),
                                    wall_ns_per_frame=wall_ns / (args.iterations * units)))
            signature = sha(json.dumps(observe(), sort_keys=True, allow_nan=True).encode())
            cpus = [s['cpu_ns_per_frame'] for s in samples]
            median = statistics.median(cpus)
            rows.append(dict(scenario=scenario, devices=devices, iterations=args.iterations,
                             warmup=args.warmup, units_per_iteration=units,
                             fixture_sha256=fixture_sha, output_sha256=signature, samples=samples,
                             cpu_ns_per_frame_median=median,
                             cpu_ns_per_frame_mad=statistics.median(abs(x - median) for x in cpus),
                             cpu_ns_per_frame_p50=percentile(cpus, .5),
                             cpu_ns_per_frame_p95=percentile(cpus, .95),
                             cpu_ns_per_frame_p99=percentile(cpus, .99)))
    metadata['load_after'] = os.getloadavg()
    if profile:
        profile.dump_stats(str(args.profile))
    text = json.dumps(dict(metadata=metadata, results=rows), indent=2, sort_keys=True)
    if args.output:
        args.output.write_text(text + '\n')
    else:
        print(text)


if __name__ == '__main__':
    main()
