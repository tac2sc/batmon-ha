# Offline performance benchmarks

These developer tools exercise real decoding, aggregation, notification and
publication code with synthetic transports and MQTT clients. They do not connect
to a BMS, Bluetooth adapter, serial port, broker or Home Assistant.

## Requirements and scope

Use Linux with readable `/proc/self/status` and `/proc/self/smaps_rollup`, and a
Python environment with the project's existing test dependencies. Git must be
installed for CPU-runner revision and working-tree metadata. The scripts
use Unix `resource`/load-average APIs and Linux procfs; they are **not** advertised
as cross-platform. No new production dependency is added. The benchmark root
must be a full source checkout, including `bmslib/test/data` fixtures.

Run the **same harness and fixtures**, with the **same Python environment**, on
both roots. Keep source trees and host settings fixed, run only one benchmark
child at a time, and do not overlap timing with tests or profiling. Use fresh
output directories; runners refuse to overwrite existing result files.

```sh
python tools/perf/compare.py \
  --baseline ../baseline --candidate . --output ../replay-results \
  --samples 16000 --repeats 5 --scenarios stable changing recovery uart futures

python tools/perf/component_compare.py \
  --baseline ../baseline --candidate . --output ../component-results --repeats 5

python tools/perf/replay.py --root . --devices 4 --scenario changing \
  --cycles 0 --duration 10 --pace 1 --no-observer

python tools/perf/startup.py --root .
```

`compare.py` alternates baseline/candidate order between repetitions and starts
fresh children sequentially. It records commands, timestamps and raw results;
it does not calculate a publishable speedup automatically. Compare medians,
ranges, median absolute deviations and paired changes, retaining unfavorable
results. Small changes within dispersion are inconclusive.

## Workload contract

- Replay warms up 100 batches. Stable/changing/recovery scenarios use valid
  synthetic JBD frames and an existing Daly SOC fixture, real cell statistics
  and scalar/temperature publication. The Daly cell list is synthetic; this is
  not a Daly notification-parser benchmark. `uart` exercises fragmented RTU
  extraction; `futures` exercises already-delivered replies.
- This is **not the complete add-on**: the full sampler/estimator/settings/
  persistence loop, real transport and broker costs are outside the replay.
  Do not interpret throughput stress as service CPU, energy or radio savings.
- Device count and total work are separate dimensions. Cycles are
  `max(200, samples // devices)` in the comparison driver. Record actual samples:
  the minimum cycle floor can increase work at large device counts. Compare
  equal work **within each baseline/candidate pair**, not presumed equal work
  across every device-count row.
- Component runners cover recorded upstream JK/JK04 fixtures, deterministic
  Offgridtec bytes, group/ambient work, scanner lookup, MQTT/discovery and sinks.
  They never instantiate a live database connection. `bench_core.py` also
  records completed-future timer counts.
- Fixed-count pairs must agree on outputs, samples, publications, payload
  digests and final cache/pool/task state. Duration-limited runs may process
  different work; do not require their aggregate publication digests to match.

## Timing and memory interpretation

CPU timers exclude imports/setup. `startup.py` is an **import-only** control,
not Bluetooth connection or full service startup. Balance existing bytecode
caches (or seed separate `PYTHONPYCACHEPREFIX` trees equivalently) before drawing
import/RSS conclusions; `PYTHONDONTWRITEBYTECODE` alone does not prevent reading
existing caches. Keep corrected controls separate from earlier measurements.

`compare.py --alloc` and component heap modes use tracemalloc and must be run
**separately** from uninstrumented timing. Traced current/peak and net-positive
retained snapshot differences are not cumulative allocation volume or RSS.
RSS/HWM/PSS are process snapshots subject to allocator/cache/ASLR noise; a short
run is not steady-state memory retention or leak-freedom qualification.

The replay's default 1 ms observer measures event-loop lag and contributes CPU.
Use `--no-observer` for realistic paced/idle CPU controls. Idle is a sleeping
replay with instantiated objects, not the complete running service. Sample and
batch latency reservoirs retain the first 8192 observations; duration runs add
bounded-per-duration memory snapshots. Task observation is sampled, not a
complete lifetime trace. Simulated MQTT clock advancement is independent of
wall pacing. No physical timing, multi-hour reliability or deployment claim is
established by these tools.

Raw output records local root paths, process IDs, Git status and environment
metadata. Review generated
results separately before sharing; do not commit local logs or credentials.
