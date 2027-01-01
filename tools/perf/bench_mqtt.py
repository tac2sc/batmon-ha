#!/usr/bin/env python3
"""Offline real-code MQTT/sink benchmark; run baseline/candidate serially.

Timing and Python-heap experiments are separate (--measure cpu|heap).
--trace emits deterministic publication/field compatibility data, no timings.
"""
import argparse
import gc
import hashlib
import json
import math
import os
from pathlib import Path
import statistics
import sys
import time
from types import SimpleNamespace


def arguments():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('--root', type=Path, required=True)
    p.add_argument('--scenario', choices=['mqtt-off', 'mqtt-on', 'flatten', 'influx', 'questdb', 'discovery'],
                   default='mqtt-off')
    p.add_argument('--devices', type=int, choices=[1, 4, 8, 16, 32], default=1)
    p.add_argument('--updates', choices=['stable', 'changing'], default='stable')
    p.add_argument('--iterations', type=int, default=1000, help='cycles, each visits every device')
    p.add_argument('--warmup', type=int, default=100)
    p.add_argument('--repeats', type=int, default=5)
    p.add_argument('--measure', choices=['cpu', 'heap'], default='cpu')
    p.add_argument('--trace', action='store_true')
    args = p.parse_args()
    if args.iterations < 1 or args.repeats < 1 or args.warmup < 0:
        p.error('iterations/repeats must be positive and warmup nonnegative')
    return args


def main():
    args = arguments()
    root = args.root.resolve(strict=True)
    sys.path.insert(0, str(root))
    from bmslib import mqtt_util as mqtt, sinks
    from bmslib.bms import BmsSample, DeviceInfo

    assert Path(mqtt.__file__).resolve().is_relative_to(root)
    assert Path(sinks.__file__).resolve().is_relative_to(root)
    clock = [100.]
    mqtt.time = SimpleNamespace(monotonic=lambda: clock[0], time=lambda: 1000. + clock[0])
    sinks.random.random = lambda: .5  # deterministic normal dedup path, no probabilistic full refresh

    def sample():
        return BmsSample(
            53.21789, -4.51234, soc=81.125, capacity=100, charge=81.125,
            aged_capacity=98.5, total_charge_throughput=1234.567, num_cycles=25,
            balance_current=.125, mos_temperature=31.23456, uptime=12345,
            runtime=0, total_charge_net=-15.12345,
            temperatures=[20.1234, math.nan, 24.],
            switches={'charge': True, 'discharge': False},
            alarms={'over_voltage': False, 'hot': True}, problem_code=8,
            balancing_cells=(1 << 31) | 17, battery_charging=False, battery_mode='FLOAT',
            extra_values={'vendor/value': 1.234567, 'label': 'ready', 'zero': 0,
                          'none': None, 'nan': math.nan, 'inf': math.inf}, timestamp=1000.)

    class Client:
        def __init__(self, capture=False):
            self.count = self.bytes = 0
            self.calls = [] if capture else None
            self.rc = 0
            self.subscriptions = []
            self.result = SimpleNamespace(rc=0)

        def publish(self, topic, payload, qos=0, retain=False):
            self.count += 1
            self.bytes += len(str(payload).encode('utf-8'))
            if self.calls is not None:
                self.calls.append([topic, payload, qos, retain])
            self.result.rc = self.rc
            return self.result

        def subscribe(self, topic, qos=0):
            self.subscriptions.append([topic, qos])

    def reset(json_topics=False):
        mqtt._last_values.clear()
        mqtt._json_warned.clear()
        mqtt._last_publish_time = 0.
        mqtt.set_json_topics(json_topics)
        clock[0] = 100.

    def make_sink(cls):
        obj = cls.__new__(cls)  # no DB client, network, queue worker, or system side effect
        obj._prev_fields = {}
        return obj

    if args.trace:
        phases = []
        for enabled in (False, True):
            reset(enabled)
            c, s = Client(capture=True), sample()
            mqtt._switch_callbacks.clear()
            mqtt._command_callbacks.clear()
            mqtt._state_callbacks.clear()
            mqtt._discovery_requested_at = 0.
            mqtt.subscribe_switches(c, 'site/pack', SimpleNamespace(name='Pack'), ['charge', 'discharge'])
            mqtt.subscribe_set_soc(c, 'site/pack', SimpleNamespace(name='Pack'))
            mqtt.subscribe_jk_settings(c, 'site/pack', SimpleNamespace(writable={'charge_utp'}))
            mqtt.register_state_topic('room/temp', lambda payload: None)
            phases.append({'json_topics': enabled, 'phase': 'initial-subscriptions',
                           'subscriptions': list(c.subscriptions)})
            di = DeviceInfo('test', 'synthetic', '1', '2', 'Pack', sn='serial',
                            values={'settings/limit': 3.65})

            def states():
                mqtt.publish_sample(c, 'site/pack', s)
                mqtt.publish_cell_voltages(c, 'site/pack', [3301, 3305, 3299, 3310])
                mqtt.publish_temperatures(c, 'site/pack', s.temperatures)
                mqtt.publish_device_info_values(c, 'site/pack', di)

            for phase in ('initial', 'duplicate', 'expired', 'reconnect', 'changed', 'failure', 'retry'):
                c.calls.clear()
                if phase == 'expired':
                    clock[0] += mqtt.MIN_VALUE_EXPIRY / 2
                elif phase == 'reconnect':
                    c.subscriptions.clear()
                    mqtt.subscribe_state_topics(c)
                    mqtt.resubscribe_commands(c)
                    mqtt.subscribe_ha_status(c)
                    mqtt.request_discovery()
                    assert mqtt.discovery_due(0.) == clock[0]
                    phases.append({'json_topics': enabled, 'phase': 'reconnect-subscriptions',
                                   'subscriptions': list(c.subscriptions)})
                    mqtt.publish_hass_discovery(
                        c, 'site/pack', 60, s, 4, s.temperatures, device_info=di, set_soc=True,
                        cell_resistance=True, soh_est=True, pack_temp_est=True, cell_capacity=True,
                        temperature_names=['Front'], link={'link/age': 5., 'link/connects': 2})
                    mqtt.forget_published('site/pack')
                elif phase == 'changed':
                    s.current = 0.
                    s.switches['charge'] = False
                    s.balancing_cells = 0
                elif phase == 'failure':
                    mqtt.forget_published('site/pack')
                    c.rc = 4
                elif phase == 'retry':
                    c.rc = 0
                states()
                phases.append({'json_topics': enabled, 'phase': phase, 'calls': list(c.calls)})
        # Exact field encoding/ordering and stable/changing dedup traces for both sinks.
        for cls in (sinks.InfluxDBSink, sinks.QuestDBSink):
            obj, s, points = make_sink(cls), sample(), []
            obj._enqueue = points.append
            obj.publish_sample('pack', s, tags={'site': 'test'})
            obj.publish_sample('pack', s, tags={'site': 'test'})
            s.current = 0.
            obj.publish_sample('pack', s, tags={'site': 'test'})
            phases.append({'sink': cls.__name__, 'points': points})
        print(json.dumps(phases, separators=(',', ':'), allow_nan=False))
        return

    def workload():
        reset(args.scenario == 'mqtt-on')
        client = Client()
        samples = [sample() for _ in range(args.devices)]
        topics = [f'bench/pack-{i}' for i in range(args.devices)]
        flattened = [{**s.values(), 'timestamp': None, 'extra_desc': None} for s in samples]
        sink = make_sink(sinks.QuestDBSink if args.scenario == 'questdb' else sinks.InfluxDBSink)
        point_count = [0]

        def record_point(point):
            point_count[0] += 1

        sink._enqueue = record_point

        def run(iterations):
            for cycle in range(iterations):
                clock[0] += .1  # synthetic 10 Hz; refresh/dedup semantics remain active
                for i in range(args.devices):
                    s, topic = samples[i], topics[i]
                    if args.updates == 'changing':
                        s.current = -4.5 - cycle % 20 * .01
                        flattened[i]['current'] = s.current
                    if args.scenario.startswith('mqtt'):
                        mqtt.publish_sample(client, topic, s)
                    elif args.scenario == 'discovery':
                        mqtt.publish_hass_discovery(client, topic, 60, s, 32, s.temperatures)
                    elif args.scenario == 'flatten':
                        sinks.flatten(flattened[i])
                    else:
                        sink.publish_sample(topic, s)

        return run, client, point_count

    warmup, _, _ = workload()
    warmup(args.warmup)
    results = []
    for _ in range(args.repeats):
        run, client, points = workload()
        gc.collect()
        if args.measure == 'heap':
            import tracemalloc
            tracemalloc.start()
            before = tracemalloc.take_snapshot()
            run(args.iterations)
            current, peak = tracemalloc.get_traced_memory()
            after = tracemalloc.take_snapshot()
            changes = after.compare_to(before, 'lineno')
            result = {'python_heap_current_bytes': current, 'python_heap_peak_bytes': peak,
                      'retained_size_diff_bytes': sum(c.size_diff for c in changes),
                      'retained_count_diff': sum(c.count_diff for c in changes)}
            tracemalloc.stop()
        else:
            start_cpu, start_wall = time.process_time_ns(), time.perf_counter_ns()
            run(args.iterations)
            wall = time.perf_counter_ns() - start_wall
            cpu = time.process_time_ns() - start_cpu
            result = {'cpu_ns': cpu, 'wall_ns': wall,
                      'cpu_ns_per_sample': cpu / (args.devices * args.iterations)}
        result.update(publications=client.count, payload_bytes=client.bytes, sink_points=points[0])
        results.append(result)
    output = {
        'root': str(root), 'scenario': args.scenario, 'updates': args.updates,
        'measure': args.measure, 'devices': args.devices, 'iterations': args.iterations,
        'warmup_cycles_separate_workload': args.warmup, 'python': sys.version,
        'synthetic_clock_seconds_per_cycle': .1, 'host_load_at_end': os.getloadavg(),
        'source_sha256': {name: hashlib.sha256((root / name).read_bytes()).hexdigest()
                          for name in ('bmslib/mqtt_util.py', 'bmslib/sinks.py')},
        'results': results,
    }
    if args.measure == 'cpu':
        values = [r['cpu_ns_per_sample'] for r in results]
        output['median_cpu_ns_per_sample'] = statistics.median(values)
        output['range_cpu_ns_per_sample'] = [min(values), max(values)]
    print(json.dumps(output, sort_keys=True))


if __name__ == '__main__':
    main()
