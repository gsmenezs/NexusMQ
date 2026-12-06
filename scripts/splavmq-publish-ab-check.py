#!/usr/bin/env python3
"""Paired publish-only diagnostic using the project's Alpha.2.4-C SplavBench.

No broker source changes, third-party modules, or live data access.
Metrics are sampled outside the timed stage; no consumption/recovery claims.
"""
import argparse
import concurrent.futures
import contextlib
import datetime
import hashlib
import importlib.util
import json
import os
from pathlib import Path
import platform
import statistics
import threading
import time

ENV = {
    'SPLAV_GROUP_MAX_BATCH': '32',
    'SPLAV_GROUP_WAIT_US': '0',
    'SPLAV_GROUP_MAX_BYTES': '2097152',
    'SPLAV_SEGMENT_BYTES': '67108864',
}
COUNTERS = ('splav_wal_syncs_total', 'splav_wal_synced_events_total',
            'splav_wal_sync_duration_seconds_total', 'splav_wal_synced_bytes_total',
            'splav_group_closed_by_bytes_total')


def load_bench(project):
    path = project / 'scripts/splavbench.py'
    spec = importlib.util.spec_from_file_location('splavbench_local', path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def phase_delta(before, after):
    d = {k: after[k] - before[k] for k in COUNTERS if k in before and k in after}
    if any(v < 0 for v in d.values()):
        raise RuntimeError('counter decreased during publish stage')
    n = d['splav_wal_syncs_total']
    if n <= 0:
        raise RuntimeError('no sync in publish stage')
    d['mean_sync_ms'] = 1000 * d['splav_wal_sync_duration_seconds_total'] / n
    d['events_per_sync'] = d['splav_wal_synced_events_total'] / n
    return d


def run_case(args, bench, binary, label, run):
    args.binary = binary
    count, workers = args.messages, args.workers
    payload = 'x' * (args.payload_bytes - 2)
    gate = threading.Barrier(workers)
    with bench.broker(args) as (process, port, env, directory):
        with contextlib.closing(bench.Client(port, env)) as admin:
            admin.cmd('ADMIN', 'create_topic', topic=bench.TOPIC)
            for name, mode in [('bench-queue', 'queue'), ('bench-stream', 'stream')]:
                admin.cmd('ADMIN', 'create_subscription', topic=bench.TOPIC,
                          subscription=name, mode=mode, max_attempts=5,
                          retry_ms=1000, lease_ms=30000)
            before = admin.group_commit_metrics()
            cpu_before = bench.proc_stats(process.pid)

            def producer(worker):
                samples, offsets = [], []
                with contextlib.closing(bench.Client(port, env)) as client:
                    gate.wait(timeout=10)
                    for i in range(worker, count, workers):
                        answer, ms = client.cmd('PUBLISH', 'publish', topic=bench.TOPIC,
                                                idempotency_key=f'bench-{i}', payload=payload)
                        bench.require(answer['duplicate'] is False, 'unexpected duplicate')
                        offsets.append(answer['offset'])
                        samples.append(ms)
                return samples, offsets

            start = time.perf_counter()
            with concurrent.futures.ThreadPoolExecutor(max_workers=workers) as pool:
                results = list(pool.map(producer, range(workers)))
            elapsed = time.perf_counter() - start
            after = admin.group_commit_metrics()
            cpu_after = bench.proc_stats(process.pid)
            samples = [ms for times, _ in results for ms in times]
            offsets = [offset for _, values in results for offset in values]
            bench.require(len(offsets) == count and set(offsets) == set(range(count)),
                          'offset coverage failed')
            delta = phase_delta(before, after)
            segments = sorted((directory / 'segments').glob('*.seg'))
            bench.require(bool(segments), 'expected segmented WAL')
            segment_bytes = sum(p.stat().st_size for p in segments)
            with (directory / 'events.wal').open('rb') as guard:
                magic = guard.read(8)
            bench.require(magic in (b'NXWAL002', b'NXWAL003'), 'unexpected WAL format')
            watermark = 'not_available'
            if 'splav_wal_append_watermark_records' in after:
                for unit in ('records', 'bytes'):
                    bench.require(after[f'splav_wal_append_watermark_{unit}'] ==
                                  after[f'splav_wal_durable_watermark_{unit}'],
                                  'watermark mismatch')
                    bench.require(after[f'splav_wal_pending_{unit}'] == 0, 'pending WAL')
                bench.require(after['splav_wal_durable_watermark_records'] ==
                              after['splav_wal_synced_events_total'], 'record watermark mismatch')
                bench.require(after['splav_wal_durable_watermark_bytes'] ==
                              after['splav_wal_synced_bytes_total'] == segment_bytes - 32 * len(segments),
                              'byte watermark mismatch')
                watermark = 'PASS'
            result = {
                'run': run, 'version': label,
                'broker_sha256': hashlib.sha256(binary.read_bytes()).hexdigest(),
                'publish': bench.stats(samples, elapsed, count),
                'publish_offset_integrity': 'PASS', 'watermark_integrity': watermark,
                'publish_wal_delta': delta, 'wal_before': before, 'wal_after': after,
                'broker_cpu_seconds_delta': round(cpu_after['cpu_seconds'] - cpu_before['cpu_seconds'], 4),
                'broker_process_after': cpu_after,
                'wal_segments': len(segments), 'wal_segment_bytes_after_publish': segment_bytes,
                'wal_format': magic.decode('ascii'),
            }
            print(f"{label} #{run}: {result['publish']['messages_per_second']:.2f} msg/s; "
                  f"p99={result['publish']['p99_ms']:.3f} ms; "
                  f"sync={delta['mean_sync_ms']:.3f} ms; "
                  f"events/sync={delta['events_per_sync']:.3f}; "
                  f"CPU={result['broker_cpu_seconds_delta']:.2f} s; PASS", flush=True)
            return result


def summarize(cases):
    fields = {
        'publish_msg_s': lambda c: c['publish']['messages_per_second'],
        'publish_p99_ms': lambda c: c['publish']['p99_ms'],
        'publish_p9999_ms': lambda c: c['publish']['p9999_ms'],
        'syncs': lambda c: c['publish_wal_delta']['splav_wal_syncs_total'],
        'mean_sync_ms': lambda c: c['publish_wal_delta']['mean_sync_ms'],
        'events_per_sync': lambda c: c['publish_wal_delta']['events_per_sync'],
        'cpu_seconds': lambda c: c['broker_cpu_seconds_delta'],
    }
    med = {label: {key: statistics.median(fn(c) for c in cases if c['version'] == label)
                   for key, fn in fields.items()} for label in ('old', 'new')}
    return {'medians': med, 'new_vs_old_pct': {
        key: (med['new'][key] / med['old'][key] - 1) * 100
        for key in fields if med['old'][key] != 0}}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--project', type=Path, default=Path.cwd())
    parser.add_argument('--old', type=Path, required=True)
    parser.add_argument('--new', type=Path, default=Path('target/release/splavmq'))
    parser.add_argument('--messages', type=int, default=100000)
    parser.add_argument('--workers', type=int, default=16)
    parser.add_argument('--payload-bytes', type=int, default=1024)
    parser.add_argument('--data-root', type=Path, default=Path('/tmp'))
    parser.add_argument('--output', type=Path, required=True)
    args = parser.parse_args()
    args.project = args.project.resolve(strict=True)
    args.old = args.old.resolve(strict=True)
    args.new = args.new.resolve(strict=True)
    args.data_root = args.data_root.resolve(strict=True)
    if not (1 <= args.messages <= 100000 and 1 <= args.workers <= min(32, args.messages)
            and 2 <= args.payload_bytes <= 65536):
        parser.error('invalid workload')
    if not args.data_root.is_dir():
        parser.error('data-root must be a directory')
    for p in (args.old, args.new):
        if not p.is_file() or not os.access(p, os.X_OK):
            parser.error(f'not an executable: {p}')
    if args.output.exists():
        parser.error('output already exists; choose a new path')
    if not (args.project / 'config/principals.json').is_file():
        parser.error('missing project config/principals.json')
    args.output.parent.mkdir(parents=True, exist_ok=True)
    bench = load_bench(args.project)
    os.environ.update(ENV)
    order = [('old', args.old), ('new', args.new), ('new', args.new), ('old', args.old)]
    report = {'benchmark': 'SplavMQ paired publish-only diagnostic ABBA',
              'timestamp_utc': datetime.datetime.now(datetime.timezone.utc).isoformat(),
              'platform': platform.platform(), 'logical_cpus': os.cpu_count(),
              'messages': args.messages, 'workers': args.workers,
              'payload_json_bytes': args.payload_bytes, 'audit_enabled': True,
              'data_root': str(args.data_root), 'requested_env': ENV,
              'protocol': 'HTTP/1.1 loopback keep-alive',
              'scope': 'publish request/response and offset coverage only; no consumption or crash test',
              'complete': False, 'cases': []}
    for idx, (label, binary) in enumerate(order, 1):
        report['cases'].append(run_case(args, bench, binary, label, idx))
        args.output.write_text(json.dumps(report, indent=2) + '\n')
    report['summary'] = summarize(report['cases'])
    report['complete'] = True
    args.output.write_text(json.dumps(report, indent=2) + '\n')
    print(json.dumps(report['summary'], indent=2))
    print(f'PASS: PUBLISH-ONLY ABBA; report: {args.output.resolve()}')


if __name__ == '__main__':
    main()
