#!/usr/bin/env python3
"""Fresh-process module-import control only, NOT device connection startup."""
import argparse
import json
from pathlib import Path
import resource
import sys
import time

p=argparse.ArgumentParser()
p.add_argument('--root', required=True, type=Path)
a=p.parse_args()
sys.path.insert(0, str(a.root.resolve()))
cpu0,wall0=time.process_time(),time.perf_counter()
import bmslib.sampling
import bmslib.sinks
import bmslib.models.jk04
import bmslib.models.offgridtec
import bmslib.uart.modbus_rtu
cpu,wall=time.process_time()-cpu0,time.perf_counter()-wall0
mem={}
for name in ('status','smaps_rollup'):
    for line in Path('/proc/self/'+name).read_text().splitlines():
        key,_,val=line.partition(':')
        if key in ('VmRSS','VmHWM','Pss'):mem[key+'_kib']=int(val.split()[0])
print(json.dumps(dict(root=str(a.root),cpu_s=cpu,wall_s=wall,modules=len(sys.modules),memory=mem,
                      peak_rss_kib=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss)))
