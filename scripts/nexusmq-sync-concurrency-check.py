#!/usr/bin/env python3
"""Fixed writer count, bounded concurrent fsync calls; isolated Linux probe."""
import argparse
from concurrent.futures import ThreadPoolExecutor
import json
import math
import os
from pathlib import Path
from statistics import mean
import tempfile
import threading
import time


def stats(samples):
    ordered = sorted(samples)
    return {'mean_ms': mean(ordered),
            'p50_ms': ordered[math.ceil(len(ordered)*.5)-1],
            'p99_ms': ordered[math.ceil(len(ordered)*.99)-1],
            'max_ms': ordered[-1]}


def measure(root, writers, cap, count):
    start_gate = threading.Barrier(writers+1, timeout=30)
    permits = threading.BoundedSemaphore(cap)
    block = os.urandom(4096)
    def writer(i):
        rows = []
        with (root/f'writer-{i:02}.bin').open('xb', buffering=0) as f:
            os.fsync(f.fileno())
            start_gate.wait()
            for _ in range(count):
                start = time.perf_counter_ns()
                if f.write(block) != len(block):
                    raise OSError('Short write')
                queued = time.perf_counter_ns()
                with permits:
                    acquired = time.perf_counter_ns()
                    os.fsync(f.fileno())
                    finished = time.perf_counter_ns()
                rows.append(tuple(v/1e6 for v in (acquired-queued, finished-acquired, finished-start)))
        return rows
    with ThreadPoolExecutor(max_workers=writers) as pool:
        futures = [pool.submit(writer,i) for i in range(writers)]
        start = time.perf_counter()
        start_gate.wait()
        rows = [v for future in futures for v in future.result()]
        elapsed = time.perf_counter()-start
    if len(rows) != writers*count:
        raise RuntimeError('Missing samples')
    if any(p.stat().st_size != count*4096 for p in root.glob('writer-*.bin')) or len(list(root.glob('writer-*.bin'))) != writers:
        raise RuntimeError('Unexpected file sizes')
    wait, sync, total = zip(*rows)
    return {'writers':writers,'cap':cap,'syncs':len(rows),'seconds':elapsed,
            'syncs_per_second':len(rows)/elapsed,'permit_wait':stats(wait),
            'fsync_service':stats(sync),'write_to_sync_complete':stats(total)}


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('--data-root', type=Path, default=Path('/tmp'))
    p.add_argument('--writers', type=int, choices=(4,8,16), default=16)
    p.add_argument('--syncs-per-writer', type=int, choices=range(1,4097), default=256, metavar='1..4096')
    p.add_argument('--rounds', type=int, choices=(1,2), default=2)
    p.add_argument('--output', type=Path, required=True)
    a = p.parse_args()
    if not a.data_root.is_dir() or a.output.exists() or a.output.is_symlink():
        p.error('Existing data root and new output path required')
    caps = [c for c in (1,2,4,8,16) if c<=a.writers]
    rows = []
    for r in range(1,a.rounds+1):
        for cap in (caps if r==1 else caps[::-1]):
            with tempfile.TemporaryDirectory(prefix='nexus-sync-cap-',dir=a.data_root) as d:
                row = measure(Path(d),a.writers,cap,a.syncs_per_writer)
            row['round'] = r
            rows.append(row)
            print(f'R={r} W={a.writers:2} Cap={cap:2} sync/s={row["syncs_per_second"]:9.2f} '
                  f'WaitP99={row["permit_wait"]["p99_ms"]:8.3f}ms '
                  f'SyncP99={row["fsync_service"]["p99_ms"]:8.3f}ms '
                  f'TotalP99={row["write_to_sync_complete"]["p99_ms"]:8.3f}ms',flush=True)
    a.output.parent.mkdir(parents=True,exist_ok=True)
    with a.output.open('x') as f:
        json.dump({'status':'PASS','scope':'fixed writers; per-file buffered append plus fsync; cap only limits fsync calls; not broker throughput or power-loss proof',
                   'data_root':str(a.data_root.resolve()),'syncs_per_writer':a.syncs_per_writer,'rows':rows},f,indent=2)
        f.write('\n')
    print('PASS: FIXED-WRITER SYNC CONCURRENCY',a.output)

if __name__=='__main__':
    main()
