#!/usr/bin/env python3
"""Buffered append + fsync microbenchmark on separate temporary files (Linux)."""
import argparse
from concurrent.futures import ThreadPoolExecutor
import json
import math
import os
from pathlib import Path
import tempfile
import threading
import time


def percentile(values, q):
    return sorted(values)[math.ceil(len(values)*q)-1]


def measure(root, writers, count):
    gate=threading.Barrier(writers+1, timeout=30)
    block=os.urandom(4096)
    def worker(index):
        path=root/f'writer-{index}.bin'
        with path.open('xb', buffering=0) as f:
            os.fsync(f.fileno())
            gate.wait()
            sync_times=[]
            for _ in range(count):
                if f.write(block)!=len(block):
                    raise OSError('Short write')
                start=time.perf_counter_ns()
                os.fsync(f.fileno())
                sync_times.append((time.perf_counter_ns()-start)/1e6)
            return sync_times
    with ThreadPoolExecutor(max_workers=writers) as pool:
        futures=[pool.submit(worker,i) for i in range(writers)]
        start=time.perf_counter(); gate.wait()
        samples=[v for future in futures for v in future.result()]
        elapsed=time.perf_counter()-start
    return {'writers':writers,'syncs':len(samples),'seconds':elapsed,
            'syncs_per_second':len(samples)/elapsed,'mean_sync_ms':sum(samples)/len(samples),
            'p50_sync_ms':percentile(samples,.5),'p99_sync_ms':percentile(samples,.99),
            'max_sync_ms':max(samples)}


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--data-root',type=Path,default=Path('/tmp'))
    p.add_argument('--syncs-per-writer',type=int,default=512,choices=range(1,4097),metavar='1..4096')
    p.add_argument('--rounds',type=int,choices=[1,2,3],default=2)
    p.add_argument('--output',type=Path,required=True)
    a=p.parse_args()
    if not a.data_root.is_dir() or a.output.exists() or a.output.is_symlink():
        p.error('Existing data root and new output path required')
    orders=[[1,2,4,8,16],[16,8,4,2,1],[4,1,16,2,8]]
    rows=[]
    for round_id,order in enumerate(orders[:a.rounds],1):
        for writers in order:
            with tempfile.TemporaryDirectory(prefix='splav-sync-probe-',dir=a.data_root) as d:
                row=measure(Path(d),writers,a.syncs_per_writer)
            row['round']=round_id; rows.append(row)
            print(f"R={round_id} W={writers:2} sync/s={row['syncs_per_second']:9.2f} mean={row['mean_sync_ms']:7.3f}ms p99={row['p99_sync_ms']:7.3f}ms",flush=True)
    a.output.parent.mkdir(parents=True,exist_ok=True)
    with a.output.open('x') as f:
        json.dump({'status':'PASS','scope':'buffered 4096-byte append + fsync, separate files, not broker throughput or power-loss proof','data_root':str(a.data_root.resolve()),'syncs_per_writer':a.syncs_per_writer,'rows':rows},f,indent=2); f.write('\n')
    print('PASS: STORAGE SYNC PROBE',a.output)

if __name__=='__main__': main()
