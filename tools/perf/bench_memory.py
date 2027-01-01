#!/usr/bin/env python3
"""Offline workload runner; run baseline/candidate SEQUENTIALLY in fresh processes.

Imports only from --root. No devices, MQTT clients, network, or live clocks are
needed by workloads. Allocation and CPU measurements are deliberately separate.
"""
import argparse
import gc
import hashlib
import json
import os
from pathlib import Path
import platform
import resource
import statistics
import sys
import time
import tracemalloc


def proc_memory():
    out = {}
    for filename, names in (("status", ("VmRSS:", "VmHWM:")),
                            ("smaps_rollup", ("Pss:",))):
        try:
            for line in Path("/proc/self", filename).read_text().splitlines():
                if line.split()[0] in names:
                    key, value, unit = line.split()
                    out[key.rstrip(":") + "_bytes"] = int(value) * 1024
        except OSError:
            pass
    return out


def make_workload(scenario, devices, cells):
    if scenario == "group":
        from bmslib.group import BmsGroup
        group = BmsGroup("synthetic-bank")
        group.bms_names = [f"pack-{i}" for i in range(devices)]
        group.voltages = {name: [3300 + i] * cells
                          for i, name in enumerate(group.bms_names)}
        expected = [v for name in group.bms_names for v in group.voltages[name]]
        def step():
            return group.fetch_voltages()
        def check():
            assert step() == expected
            return {"output_length": len(expected), "sum_mv": sum(expected)}
    elif scenario == "ambient":
        from bmslib.estimators.ambient_cache import AmbientCache
        cache = AmbientCache()
        callbacks = [cache.topic_callback(f"room-{i}") for i in range(devices)]
        def step():
            for callback in callbacks:
                callback("18.25")
        def check():
            step()
            assert all(cache.get(f"room-{i}") == 18.25 for i in range(devices))
            return {"channels": len(cache._channels), "value": 18.25}
    elif scenario == "sample":
        from bmslib.bms import BmsSample
        samples = [BmsSample(52.8, 8, temperatures=[20.0, 21.0],
                             timestamp=1000.0, extra_values={"custom": i})
                   for i in range(devices)]
        for sample in samples:
            sample.extension = {"cell_count": cells}
        def step():
            return [sample.multiply_current(-1).values() for sample in samples]
        def check():
            values = step()
            assert all(v["current"] == -8 and v["extension"]["cell_count"] == cells
                       and "soc_reported" not in v for v in values)
            return {"samples": len(values), "power_w": values[0]["power"]}
    else:
        from bmslib.estimators.cell_capacity import CellCapacityEstimator
        from bmslib.estimators.impedance import CellResistanceEstimator
        from bmslib.estimators.qmax import QmaxEstimator
        from bmslib.estimators.pack_temp_rc import PackTempRCEstimator
        from bmslib.estimators.soc_count import SocCounter
        estimators = [(CellCapacityEstimator(str(i), capacity=100),
                       CellResistanceEstimator(str(i)), QmaxEstimator(str(i), design_capacity=100),
                       PackTempRCEstimator(), SocCounter(100)) for i in range(devices)]
        voltages = [3300] * cells
        clock = 1000.0
        def step():
            nonlocal clock
            clock += 1.0
            for cellcap, impedance, qmax, thermal, soc in estimators:
                cellcap.add(clock, 8.0, voltages)
                impedance.add(clock, 8.0, voltages, soc=50.0, temp=20.0, capacity=100)
                qmax.add(clock, 8.0, voltages)
                thermal.update(25.0, room_c=20.0, t=clock)
                soc.add(clock, 8.0, None)
        def check():
            return {"estimators": devices * 5, "last_synthetic_timestamp": clock,
                    "impedance_rows": [len(e[1]._rows) for e in estimators],
                    "qmax_rest_bins": [len(e[2]._rest_bins) for e in estimators],
                    "cellcap_cells": [len(e[0]._cells) for e in estimators]}
    return step, check


def measure(step, mode, iterations):
    gc.collect()
    collections_before = [s["collections"] for s in gc.get_stats()]
    result = {"iterations": iterations, "mode": mode}
    result["proc_before"] = proc_memory()
    if mode == "allocations":
        tracemalloc.start(1)
        gc.collect()
        start_snapshot = tracemalloc.take_snapshot()
        start_current, _ = tracemalloc.get_traced_memory()
        tracemalloc.reset_peak()
        for _ in range(iterations):
            step()
        end_current, peak = tracemalloc.get_traced_memory()
        gc.collect()
        end_after_gc, _ = tracemalloc.get_traced_memory()
        end_snapshot = tracemalloc.take_snapshot()
        diff = end_snapshot.compare_to(start_snapshot, "lineno")
        result.update(traced_current_delta_bytes=end_current - start_current,
                      traced_peak_growth_bytes=max(0, peak - start_current),
                      traced_retained_after_gc_delta_bytes=end_after_gc - start_current,
                      snapshot_net_blocks=sum(s.count_diff for s in diff),
                      snapshot_net_bytes=sum(s.size_diff for s in diff),
                      largest_positive_diffs=[{"site": str(s.traceback), "bytes": s.size_diff,
                                               "blocks": s.count_diff}
                                              for s in diff if s.size_diff > 0][:8])
        tracemalloc.stop()
    else:
        start_cpu, start_wall = time.process_time_ns(), time.perf_counter_ns()
        for _ in range(iterations):
            step()
        result.update(cpu_ns=time.process_time_ns() - start_cpu,
                      wall_ns=time.perf_counter_ns() - start_wall)
    result["proc_after"] = proc_memory()
    result["gc_collections_delta"] = [s["collections"] - n
                                        for s, n in zip(gc.get_stats(), collections_before)]
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", required=True, type=Path)
    parser.add_argument("--scenario", choices=("group", "ambient", "sample", "estimators"), default="group")
    parser.add_argument("--devices", default="1,4,8,16,32")
    parser.add_argument("--cells", type=int, default=32)
    parser.add_argument("--iterations", type=int, default=2000)
    parser.add_argument("--warmup", type=int, default=100)
    parser.add_argument("--repeats", type=int, default=5)
    parser.add_argument("--mode", choices=("allocations", "timing"), default="allocations")
    args = parser.parse_args()
    root = args.root.resolve()
    if not (root / "bmslib/bms.py").is_file():
        parser.error("--root must contain bmslib/bms.py")
    devices = [int(n) for n in args.devices.split(",")]
    if min(devices) < 1 or min(args.cells, args.iterations, args.repeats) < 1 or args.warmup < 0:
        parser.error("device counts, cells, iterations and repeats must be positive; warmup >= 0")
    sys.path.insert(0, str(root))
    sources = ("bmslib/bms.py", "bmslib/group.py", "bmslib/cache/mem.py",
               "bmslib/estimators/ambient_cache.py")
    report = {"root": str(root), "python": sys.version, "executable": sys.executable,
              "platform": platform.platform(), "loadavg": os.getloadavg(),
              "scenario": args.scenario, "cells": args.cells, "warmup_steps": args.warmup,
              "mode": args.mode,
              "sources_sha256": {name: hashlib.sha256((root / name).read_bytes()).hexdigest()
                                 for name in sources}, "workloads": []}
    for count in devices:
        records = []
        for repeat in range(args.repeats):
            step, check = make_workload(args.scenario, count, args.cells)
            for _ in range(args.warmup):
                step()
            record = measure(step, args.mode, args.iterations)
            record["repeat"] = repeat
            record["check"] = check()
            records.append(record)
            del step, check
        metric = "traced_peak_growth_bytes" if args.mode == "allocations" else "cpu_ns"
        values = [r[metric] for r in records]
        median = statistics.median(values)
        report["workloads"].append({"devices": count, "raw": records,
                                     "summary_metric": metric, "median": median,
                                     "min": min(values), "max": max(values),
                                     "mad": statistics.median(abs(v - median) for v in values)})
    report["maxrss_native_units"] = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    print(json.dumps(report, indent=2, sort_keys=True))


if __name__ == "__main__":
    main()
