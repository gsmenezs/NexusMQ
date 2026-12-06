#!/usr/bin/env python3
"""SplavBench baseline for SplavMQ alpha.1. Python standard library only."""
from splavmq_test_protocol import broker_env, metric_prefix
import argparse
import hashlib
import concurrent.futures
import contextlib
import datetime
import http.client
import json
import math
import os
from pathlib import Path
import platform
import secrets
import socket
import subprocess
import tempfile
import threading
import time

TOPIC = 'pagamentos'
ROLES = ('ADMIN', 'PUBLISH', 'CONSUME', 'VIEW', 'AUDIT', 'METRICS')


class Client:
    def __init__(self, port, env):
        self.conn = http.client.HTTPConnection('127.0.0.1', port, timeout=60)
        self.env = env

    def close(self):
        self.conn.close()

    def cmd(self, role, op, **fields):
        body = json.dumps(dict(op=op, **fields), separators=(',', ':')).encode()
        start = time.perf_counter_ns()
        self.conn.request('POST', '/v1/command', body, {
            'Content-Type': 'application/json',
            'Authorization': 'Bearer ' + self.env['SPLAV_' + role + '_TOKEN'],
        })
        response = self.conn.getresponse()
        data = response.read()
        elapsed = (time.perf_counter_ns() - start) / 1e6
        if response.status != 200:
            raise RuntimeError(f'{op}: HTTP {response.status}: {data[:300]!r}')
        return json.loads(data), elapsed

    def group_commit_metrics(self):
        self.conn.request('GET', '/metrics', headers={
            'Authorization': 'Bearer ' + self.env['SPLAV_METRICS_TOKEN'],
        })
        response = self.conn.getresponse()
        data = response.read().decode('utf-8')
        require(response.status == 200, f'metrics HTTP {response.status}')
        names = {'splav_wal_syncs_total', 'splav_wal_synced_events_total',
                 'splav_wal_sync_duration_seconds_total', 'splav_wal_max_batch_events'}
        optional = {'splav_wal_synced_bytes_total', 'splav_wal_max_batch_bytes',
                    'splav_wal_last_batch_bytes', 'splav_group_target_bytes',
                    'splav_group_closed_by_bytes_total', 'splav_group_closed_by_commands_total',
                    'splav_group_closed_by_drained_total', 'splav_group_closed_by_deadline_total',
                    'splav_group_closed_by_metrics_total'}
        watermarks = {'splav_wal_append_watermark_records', 'splav_wal_pending_records', 'splav_wal_durable_watermark_bytes', 'splav_wal_append_watermark_bytes', 'splav_wal_pending_bytes', 'splav_wal_durable_watermark_records'}
        result = {}
        for line in data.splitlines():
            fields = line.split()
            prefix = self.env.get('SPLAV_TEST_METRIC_PREFIX', 'splav_')
            if fields and fields[0].startswith(prefix):
                fields[0] = 'splav_' + fields[0][len(prefix):]
            if len(fields) == 2 and fields[0] in names | optional | watermarks:
                result[fields[0]] = float(fields[1]) if fields[0].endswith('seconds_total') else int(fields[1])
        if result:
            require(names <= set(result), 'incomplete WAL metrics')
            if optional & set(result):
                require(optional <= set(result), 'incomplete byte-aware metrics')
            if watermarks & set(result):
                require(watermarks <= set(result), 'incomplete watermark metrics')
            syncs = result['splav_wal_syncs_total']
            require(syncs > 0, 'no successful WAL sync')
            result['events_per_sync'] = round(result['splav_wal_synced_events_total'] / syncs, 4)
        return result


def stats(samples, elapsed, messages=None):
    ordered = sorted(samples)
    if not ordered or elapsed <= 0:
        raise RuntimeError('empty measurement')
    result = {'operations': len(ordered), 'seconds': round(elapsed, 6),
              'operations_per_second': round(len(ordered) / elapsed, 2)}
    if messages is not None:
        result.update(messages=messages, messages_per_second=round(messages / elapsed, 2))
    for name, q in [('p50', .5), ('p95', .95), ('p99', .99), ('p999', .999), ('p9999', .9999)]:
        result[name + '_ms'] = round(ordered[max(0, math.ceil(q * len(ordered)) - 1)], 6)
    result['max_ms'] = round(ordered[-1], 6)
    result['mean_ms'] = round(sum(ordered) / len(ordered), 6)
    result['over_8ms'] = sum(x > 8 for x in ordered)
    return result


def free_port():
    with socket.socket() as s:
        s.bind(('127.0.0.1', 0))
        return s.getsockname()[1]


def proc_stats(pid):
    result = {}
    try:
        for line in Path(f'/proc/{pid}/status').read_text().splitlines():
            if line.startswith(('VmRSS:', 'VmHWM:')):
                result[line.split(':')[0] + '_KiB'] = int(line.split()[1])
        stat = Path(f'/proc/{pid}/stat').read_text().rsplit(')', 1)[1].split()
        result['cpu_seconds'] = round((int(stat[11]) + int(stat[12])) / os.sysconf('SC_CLK_TCK'), 4)
    except (OSError, ValueError, IndexError):
        pass
    return result


@contextlib.contextmanager
def broker(args):
    # Unique directory, dedicated local port and fresh credentials. Never use the user's live data.
    with tempfile.TemporaryDirectory(prefix='splavbench-', dir=args.data_root) as temp:
        directory = Path(temp)
        port = free_port()
        env = dict(os.environ, SPLAV_DATA=str(directory / 'data'),
                   SPLAV_BIND=f'127.0.0.1:{port}', SPLAV_AUDIT='true',
                   SPLAV_PRINCIPALS=str(args.project / 'config/principals.json'))
        env.update({'SPLAV_' + role + '_TOKEN': secrets.token_hex(32) for role in ROLES})
        env['SPLAV_TEST_METRIC_PREFIX'] = metric_prefix(args.binary)
        log = directory / 'broker.log'
        with log.open('wb') as output:
            process = subprocess.Popen([str(args.binary)],
                                       cwd=args.project, env=broker_env(args.binary, env), stdout=output, stderr=subprocess.STDOUT)
            try:
                deadline = time.monotonic() + 20
                while time.monotonic() < deadline:
                    if process.poll() is not None:
                        raise RuntimeError('broker exited before readiness')
                    if f'http://127.0.0.1:{port}' in log.read_text(errors='replace'):
                        break
                    time.sleep(.05)
                else:
                    raise RuntimeError('broker did not become ready')
                if process.poll() is not None:
                    raise RuntimeError('broker exited')
                yield process, port, env, directory / 'data'
            except Exception:
                print('Broker log:', log.read_text(errors='replace')[-4000:])
                raise
            finally:
                if process.poll() is None:
                    process.terminate()
                    try:
                        process.wait(timeout=10)
                    except subprocess.TimeoutExpired:
                        process.kill()
                        process.wait()


def require(condition, message):
    if not condition:
        raise RuntimeError(message)


def run_case(args, workers):
    with broker(args) as (process, port, env, directory):
        with contextlib.closing(Client(port, env)) as admin:
            admin.cmd('ADMIN', 'create_topic', topic=TOPIC)
            for name, mode in [('bench-queue', 'queue'), ('bench-stream', 'stream')]:
                admin.cmd('ADMIN', 'create_subscription', topic=TOPIC, subscription=name,
                          mode=mode, max_attempts=5, retry_ms=1000, lease_ms=30000)
            # Exact JSON payload size: ASCII string content plus two quotes.
            payload = 'x' * (args.payload_bytes - 2)
            count = args.messages
            gate = threading.Barrier(workers)

            def producer(worker):
                samples, offsets = [], {}
                with contextlib.closing(Client(port, env)) as client:
                    gate.wait(timeout=10)
                    for i in range(worker, count, workers):
                        answer, ms = client.cmd('PUBLISH', 'publish', topic=TOPIC,
                                                idempotency_key=f'bench-{i}', payload=payload)
                        require(answer['duplicate'] is False, 'unexpected duplicate')
                        offsets[i] = answer['offset']
                        samples.append(ms)
                return samples, offsets

            start = time.perf_counter()
            with concurrent.futures.ThreadPoolExecutor(max_workers=workers) as executor:
                results = list(executor.map(producer, range(workers)))
            elapsed = time.perf_counter() - start
            samples = [x for times, _ in results for x in times]
            offsets = {i: v for _, mapping in results for i, v in mapping.items()}
            require(set(offsets.values()) == set(range(count)), 'offset mismatch or lost publish')
            result = {'workers': workers, 'messages': count,
                      'publish': stats(samples, elapsed, count)}
            print(f'  publish: {result["publish"]["messages_per_second"]} msg/s', flush=True)

            with contextlib.closing(Client(port, env)) as client:
                samples = []
                start = time.perf_counter()
                for i in range(min(count, args.duplicates)):
                    answer, ms = client.cmd('PUBLISH', 'publish', topic=TOPIC,
                                            idempotency_key=f'bench-{i}', payload=payload)
                    require(answer['duplicate'] is True and answer['offset'] == offsets[i], 'dedup failed')
                    samples.append(ms)
                result['duplicate_publish'] = stats(samples, time.perf_counter() - start)

                poll_times, ack_times, cycle_times, seen = [], [], [], set()
                start = time.perf_counter()
                for _ in range(count):
                    delivery, poll = client.cmd('CONSUME', 'poll', topic=TOPIC, subscription='bench-queue')
                    message = delivery['message']
                    require(message is not None, 'missing queue message')
                    offset = message['offset']
                    require(offset not in seen and message['payload'] == payload, 'invalid queue delivery')
                    seen.add(offset)
                    _, ack = client.cmd('CONSUME', 'ack', topic=TOPIC, subscription='bench-queue',
                                        offset=offset, receipt=delivery['receipt'])
                    poll_times.append(poll); ack_times.append(ack); cycle_times.append(poll + ack)
                elapsed = time.perf_counter() - start
                require(seen == set(range(count)), 'queue offset coverage failed')
                result['queue_poll_ack'] = stats(cycle_times, elapsed, count)
                result['queue_poll'] = stats(poll_times, elapsed)
                result['queue_ack'] = stats(ack_times, elapsed)
                print(f'  queue: {result["queue_poll_ack"]["messages_per_second"]} msg/s', flush=True)

                cursor = 0
                fetch_times, commit_times, cycles = [], [], []
                start = time.perf_counter()
                while cursor < count:
                    batch, fetch = client.cmd('CONSUME', 'fetch', topic=TOPIC,
                                              subscription='bench-stream', limit=args.batch)
                    messages = batch['messages']
                    end = batch['next']
                    require(end > cursor and end <= count and len(messages) == end-cursor,
                            'invalid stream batch')
                    require([m['offset'] for m in messages] == list(range(cursor, end)) and
                            all(m['payload'] == payload for m in messages), 'invalid stream content')
                    _, commit = client.cmd('CONSUME', 'commit', topic=TOPIC, subscription='bench-stream',
                                           expected=cursor, next=end)
                    cursor = end
                    fetch_times.append(fetch); commit_times.append(commit); cycles.append(fetch+commit)
                elapsed = time.perf_counter() - start
                result['stream_fetch_commit'] = stats(cycles, elapsed, count)
                result['stream_fetch'] = stats(fetch_times, elapsed)
                result['stream_commit'] = stats(commit_times, elapsed)
                print(f'  stream: {result["stream_fetch_commit"]["messages_per_second"]} msg/s', flush=True)

            overview, _ = admin.cmd('VIEW', 'overview')
            require(len(overview['topics']) == 1 and overview['topics'][0]['messages'] == count,
                    'logical message count mismatch')
            require(len(overview['subscriptions']) == 2 and all(s['lag'] == 0 and s['dlq'] == 0
                    for s in overview['subscriptions']), 'backlog or DLQ remains')
            result['integrity'] = 'PASS'
            guard = directory / 'events.wal'
            with guard.open('rb') as stream:
                magic = stream.read(8)
            segment_dir = directory / 'segments'
            if magic in (b'NXWAL002', b'NXWAL003'):
                segments = sorted(segment_dir.glob('*.seg'))
                require(bool(segments), 'segmented storage has no segments')
                segment_bytes = sum(path.stat().st_size for path in segments)
                result['wal_format'] = 'segmented-binary-v2' if magic == b'NXWAL003' else 'segmented-binary-v1'
                result['wal_segments'] = len(segments)
                result['wal_segment_bytes'] = segment_bytes
                result['wal_guard_bytes'] = guard.stat().st_size
                result['wal_bytes'] = segment_bytes + result['wal_guard_bytes']
            else:
                require(magic == b'NXWAL001', 'unknown WAL format')
                result['wal_format'] = 'legacy-json-v1'
                result['wal_bytes'] = guard.stat().st_size
            result['broker_process'] = proc_stats(process.pid)
            result['group_commit'] = admin.group_commit_metrics()
            g = result['group_commit']
            if 'splav_wal_append_watermark_records' in g:
                for unit in ('records', 'bytes'):
                    require(g[f'splav_wal_append_watermark_{unit}'] == g[f'splav_wal_durable_watermark_{unit}'], 'watermark barrier mismatch')
                    require(g[f'splav_wal_pending_{unit}'] == 0, 'pending WAL at metrics barrier')
                require(g['splav_wal_durable_watermark_records'] == g['splav_wal_synced_events_total'], 'fresh WAL record watermark mismatch')
                require(g['splav_wal_durable_watermark_bytes'] == g['splav_wal_synced_bytes_total'] == result['wal_segment_bytes'] - 32 * result['wal_segments'], 'fresh WAL byte watermark mismatch')
                result['watermark_integrity'] = 'PASS'
            return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--project', type=Path, default=Path.cwd())
    parser.add_argument('--binary', type=Path, help='Broker executable; defaults to project target/release/splavmq')
    parser.add_argument('--messages', type=int, default=2000)
    parser.add_argument('--workers', type=int, nargs='+', default=[1, 4, 16])
    parser.add_argument('--payload-bytes', type=int, default=1024)
    parser.add_argument('--batch', type=int, default=50)
    parser.add_argument('--duplicates', type=int, default=200)
    parser.add_argument('--data-root', type=Path, help='Existing directory for isolated WALs (default: system temp)')
    parser.add_argument('--output', type=Path, default=Path('splavbench-alpha1.json'))
    args = parser.parse_args()
    args.project = args.project.resolve()
    if not (1 <= args.messages <= 100000 and 2 <= args.payload_bytes <= 65536 and
            1 <= args.batch <= 50 and args.duplicates >= 1 and
            all(1 <= w <= min(32, args.messages) for w in args.workers)):
        parser.error('messages 1..100000, payload 2..65536, batch 1..50, workers 1..min(32,messages), duplicates >=1')
    args.binary = (args.binary or args.project / 'target/release/splavmq').resolve()
    if not args.binary.is_file() or not os.access(args.binary, os.X_OK):
        parser.error(f'not an executable broker: {args.binary}')
    for path in ['config/principals.json']:
        if not (args.project / path).is_file():
            parser.error(f'missing {path} in project')
    if args.data_root is not None:
        args.data_root = args.data_root.resolve(strict=True)
    report = {'benchmark': 'SplavBench baseline-compatible (WAL metrics after timed stages)', 'timestamp_utc': datetime.datetime.now(datetime.timezone.utc).isoformat(),
              'platform': platform.platform(), 'architecture': platform.machine(), 'logical_cpus': os.cpu_count(),
              'payload_json_bytes': args.payload_bytes, 'stream_batch_limit': args.batch, 'audit_enabled': True,
              'data_root': str(args.data_root or tempfile.gettempdir()), 'protocol': 'HTTP/1.1 loopback, keep-alive',
              'latency_scope': 'client request/response, not live publish-to-delivery; nearest-rank percentiles',
              'group_commit_env': {'max_batch': os.environ.get('SPLAV_GROUP_MAX_BATCH', '32'),
                                   'wait_us': os.environ.get('SPLAV_GROUP_WAIT_US', '0')}, 'cases': []}
    report['broker_sha256'] = hashlib.sha256(args.binary.read_bytes()).hexdigest()
    report['requested_group_max_bytes'] = os.environ.get('SPLAV_GROUP_MAX_BYTES')
    report['requested_segment_bytes'] = os.environ.get('SPLAV_SEGMENT_BYTES', '268435456')
    for workers in args.workers:
        print(f'Case: {workers} producers / {args.messages} messages / {args.payload_bytes} bytes', flush=True)
        report['cases'].append(run_case(args, workers))
        args.output.write_text(json.dumps(report, indent=2) + '\n')
    print(f'PASS: all cases; report: {args.output.resolve()}')


if __name__ == '__main__':
    main()
