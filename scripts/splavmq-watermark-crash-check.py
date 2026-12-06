#!/usr/bin/env python3
"""SplavMQ Alpha.2.4-C: isolated watermark and multi-segment process-crash test."""
from splavmq_test_protocol import broker_env
import concurrent.futures
import contextlib
import http.client
import json
import os
from pathlib import Path
import secrets
import socket
import subprocess
import tempfile
import threading
import struct
import zlib
import time

ROOT = Path.cwd()
TOPIC = 'pagamentos'
ROLES = ('ADMIN', 'PUBLISH', 'CONSUME', 'VIEW', 'AUDIT', 'METRICS')
INITIAL, BURST, DONE = 64, 16, 4
SEGMENT_BYTES = 65536


def payload_for(i):
    return {'n': i, 'padding': 'x' * 4096}


def check_segments(data, label):
    with (data / 'events.wal').open('rb') as guard:
        require(guard.read(8) == b'NXWAL003', 'Wrong WAL format')
    segments = sorted((data / 'segments').glob('*.seg'))
    require(len(segments) > 1, 'Test did not exercise segment rotation')
    require([p.name for p in segments] == [f'{i:020}.seg' for i in range(len(segments))],
            'Unexpected segment sequence')
    require(all(32 <= p.stat().st_size <= SEGMENT_BYTES for p in segments),
            'Unexpected segment size')
    print(f'{label}: {len(segments)} segments, {sum(p.stat().st_size for p in segments)} bytes', flush=True)


def require(condition, message):
    if not condition:
        raise RuntimeError(message)


class HTTPFailure(RuntimeError):
    def __init__(self, status, body):
        super().__init__(f'HTTP {status}: {body[:300]!r}')
        self.status = status


def main():
    binary = ROOT / 'target/release/splavmq'
    principals = ROOT / 'config/principals.json'
    require(binary.is_file() and principals.is_file(), 'Run from the SplavMQ project root after cargo build --release --locked')
    with tempfile.TemporaryDirectory(prefix='splav-crash-') as tmp:
        root = Path(tmp)
        with socket.socket() as sock:
            sock.bind(('127.0.0.1', 0))
            port = sock.getsockname()[1]
        env = dict(os.environ, SPLAV_DATA=str(root / 'data'),
                   SPLAV_BIND=f'127.0.0.1:{port}', SPLAV_AUDIT='true',
                   SPLAV_PRINCIPALS=str(principals), SPLAV_GROUP_MAX_BATCH='32',
                   SPLAV_GROUP_WAIT_US='0', SPLAV_SEGMENT_BYTES=str(SEGMENT_BYTES))
        env.update({f'SPLAV_{role}_TOKEN': secrets.token_hex(32) for role in ROLES})
        log = root / 'broker.log'

        def cmd(role, op, **fields):
            conn = http.client.HTTPConnection('127.0.0.1', port, timeout=15)
            try:
                conn.request('POST', '/v1/command', json.dumps(dict(op=op, **fields)), {
                    'Content-Type': 'application/json',
                    'Authorization': 'Bearer ' + env[f'SPLAV_{role}_TOKEN'],
                })
                res = conn.getresponse()
                body = res.read()
                if res.status != 200:
                    raise HTTPFailure(res.status, body)
                return json.loads(body)
            finally:
                conn.close()

        def check_watermarks(label, baseline=(0, 0)):
            conn = http.client.HTTPConnection('127.0.0.1', port, timeout=15)
            try:
                conn.request('GET', '/metrics', headers={
                    'Authorization': 'Bearer ' + env['SPLAV_METRICS_TOKEN'],
                })
                res = conn.getresponse()
                body = res.read().decode('utf-8')
                require(res.status == 200, 'Metrics request failed')
            finally:
                conn.close()
            metrics = {}
            for line in body.splitlines():
                parts = line.split()
                if len(parts) == 2 and parts[0].startswith('splav_wal_') and '{' not in parts[0]:
                    metrics[parts[0]] = parts[1]
            records = int(metrics['splav_wal_durable_watermark_records'])
            size = int(metrics['splav_wal_durable_watermark_bytes'])
            for unit, value in [('records', records), ('bytes', size)]:
                require(int(metrics[f'splav_wal_append_watermark_{unit}']) == value, 'Watermark barrier mismatch')
                require(int(metrics[f'splav_wal_pending_{unit}']) == 0, 'Pending frames at barrier')
            require(records == int(metrics['splav_wal_events_total']), 'Applied event position mismatch')
            if baseline is None:
                baseline = (records, size)
            require(records - baseline[0] == int(metrics['splav_wal_synced_events_total']), 'Process-local event counter mismatch')
            require(size - baseline[1] == int(metrics['splav_wal_synced_bytes_total']), 'Process-local byte counter mismatch')
            physical_records = physical_bytes = 0
            for index, path in enumerate(sorted((root / 'data' / 'segments').glob('*.seg'))):
                data = path.read_bytes()
                require(len(data) >= 32 and data[:8] == b'NXSEG001', 'Invalid segment header')
                segment_id, first, crc, reserved = struct.unpack_from('<QQII', data, 8)
                require(segment_id == index and first == physical_records and reserved == 0 and crc == zlib.crc32(data[:24]), 'Invalid segment sequence')
                pos = 32
                while pos < len(data):
                    require(len(data) - pos >= 12, 'Partial frame header at barrier')
                    length, inverse, checksum = struct.unpack_from('<III', data, pos)
                    end = pos + 12 + length
                    require(length > 0 and inverse == (length ^ 0xffffffff) and end <= len(data), 'Invalid frame length')
                    require(zlib.crc32(data[pos + 12:end]) == checksum, 'Invalid frame checksum')
                    physical_records += 1
                    physical_bytes += end - pos
                    pos = end
            require((records, size) == (physical_records, physical_bytes), 'Watermark differs from physical WAL')
            print(f'{label}: records={records}, frame_bytes={size}, pending=0', flush=True)
            return records, size

        @contextlib.contextmanager
        def broker():
            with log.open('ab') as output:
                proc = subprocess.Popen([str(binary)], cwd=ROOT, env=broker_env(binary, env),
                                        stdout=output, stderr=subprocess.STDOUT)
                try:
                    deadline = time.monotonic() + 20
                    while time.monotonic() < deadline:
                        require(proc.poll() is None, 'Broker exited during startup')
                        try:
                            with socket.create_connection(('127.0.0.1', port), timeout=.2):
                                break
                        except OSError:
                            time.sleep(.05)
                    else:
                        raise RuntimeError('Broker did not become ready')
                    yield proc
                finally:
                    if proc.poll() is None:
                        proc.kill()
                    proc.wait(timeout=10)

        def pub(i, payload=None):
            return cmd('PUBLISH', 'publish', topic=TOPIC,
                       idempotency_key=f'crash-{i}', payload=payload_for(i) if payload is None else payload)

        def poll_ack():
            result = cmd('CONSUME', 'poll', topic=TOPIC, subscription='crash-queue')
            require(result.get('message') is not None, 'Expected a queue message')
            offset = result['message']['offset']
            cmd('CONSUME', 'ack', topic=TOPIC, subscription='crash-queue',
                offset=offset, receipt=result['receipt'])
            return offset

        confirmed = {}
        try:
            with broker() as proc:
                cmd('ADMIN', 'create_topic', topic=TOPIC)
                for sub, mode in [('crash-queue', 'queue'), ('crash-stream', 'stream')]:
                    cmd('ADMIN', 'create_subscription', topic=TOPIC, subscription=sub, mode=mode)
                with concurrent.futures.ThreadPoolExecutor(max_workers=16) as pool:
                    for i, result in enumerate(pool.map(pub, range(INITIAL))):
                        require(result['duplicate'] is False, 'Unexpected duplicate')
                        confirmed[i] = result
                require(sorted(r['offset'] for r in confirmed.values()) == list(range(INITIAL)), 'Initial offsets invalid')
                require([poll_ack() for _ in range(DONE)] == list(range(DONE)), 'Initial queue order invalid')
                fetch = cmd('CONSUME', 'fetch', topic=TOPIC, subscription='crash-stream', limit=DONE)
                require(fetch['next'] == DONE and len(fetch['messages']) == DONE, 'Initial stream fetch invalid')
                cmd('CONSUME', 'commit', topic=TOPIC, subscription='crash-stream', expected=0, next=DONE)
                check_segments(root / 'data', 'Before SIGKILL')
                before = check_watermarks('Before SIGKILL watermark')
                # Race a burst against SIGKILL. The exact crash point is not guaranteed.
                gate = threading.Barrier(BURST + 1, timeout=15)
                def racing(i):
                    gate.wait()
                    try:
                        return i, pub(i)
                    except HTTPFailure as exc:
                        if exc.status != 503:
                            raise
                        return i, None
                    except (OSError, http.client.HTTPException):
                        return i, None
                with concurrent.futures.ThreadPoolExecutor(max_workers=BURST) as pool:
                    futures = [pool.submit(racing, i) for i in range(INITIAL, INITIAL + BURST)]
                    gate.wait()
                    time.sleep(.001)
                    proc.kill()
                    proc.wait(timeout=10)
                    for future in futures:
                        i, result = future.result()
                        if result is not None:
                            confirmed[i] = result
                print(f'SIGKILL: {len(confirmed)} publish responses confirmed; {INITIAL + BURST - len(confirmed)} uncertain', flush=True)

            with broker():
                check_segments(root / 'data', 'After recovery')
                # Recovery counters are process-local and must restart at zero.
                # Read recovered positions first, without issuing audited commands.
                recovered = check_watermarks('Recovered watermark', None)
                require(all(a >= b for a, b in zip(recovered, before)), 'Previously durable prefix lost')
                # Check the persisted audit before any publication retries.
                audit = cmd('AUDIT', 'audit', limit=1000)
                audited_ids = {a.get('detail', {}).get('id') for a in audit['events']
                               if a['operation'] == 'publish' and a['outcome'] == 'success'}
                require(all(r['id'] in audited_ids for r in confirmed.values()), 'Confirmed publication audit lost')
                overview = cmd('VIEW', 'overview')
                subs = {s['subscription']: s for s in overview['subscriptions']}
                require(subs['crash-queue']['acked'] == DONE, 'Queue ACK lost')
                require(subs['crash-stream']['cursor'] == DONE, 'Stream cursor lost')
                offsets = {}
                for i in range(INITIAL + BURST):
                    result = pub(i)
                    if i in confirmed:
                        old = confirmed[i]
                        require(result['duplicate'] is True and result['id'] == old['id'] and result['offset'] == old['offset'],
                                f'Confirmed publication lost or changed: {i}')
                    offsets[i] = result['offset']
                require(sorted(offsets.values()) == list(range(INITIAL + BURST)), 'Duplicate or missing logical messages')
                try:
                    pub(0, {'n': -1})
                except HTTPFailure as exc:
                    require(exc.status == 409, 'Wrong conflict status')
                else:
                    raise RuntimeError('Conflicting idempotency key accepted')
                require([poll_ack() for _ in range(INITIAL + BURST - DONE)] == list(range(DONE, INITIAL + BURST)),
                        'Queue lost or redelivered an acknowledged message')
                cursor = DONE
                by_offset = {v: k for k, v in offsets.items()}
                while cursor < INITIAL + BURST:
                    batch = cmd('CONSUME', 'fetch', topic=TOPIC, subscription='crash-stream', limit=50)
                    end = batch['next']
                    require(batch['cursor'] == cursor and cursor < end <= INITIAL + BURST, 'Invalid stream cursor')
                    require([m['offset'] for m in batch['messages']] == list(range(cursor, end)), 'Invalid stream offsets')
                    require(all(m['payload'] == payload_for(by_offset[m['offset']]) for m in batch['messages']), 'Payload mismatch')
                    cmd('CONSUME', 'commit', topic=TOPIC, subscription='crash-stream', expected=cursor, next=end)
                    cursor = end
                overview = cmd('VIEW', 'overview')
                require(overview['topics'][0]['messages'] == INITIAL + BURST, 'Logical message count mismatch')
                require(all(s['lag'] == 0 and s['dlq'] == 0 for s in overview['subscriptions']), 'Pending backlog or DLQ')
                check_segments(root / 'data', 'After replay and consumption')
                final = check_watermarks('Final watermark', recovered)
                require(all(a > b for a, b in zip(final, recovered)), 'Watermark did not advance after recovery')
                print('PASS: COMMIT WATERMARK RECOVERY')
                print('PASS: MULTI-SEGMENT CRASH RECOVERY')
                print('PASS: confirmed publishes, deduplication, audit, queue ACKs, stream cursor and payload replay')
                print('Scope: process SIGKILL only; no power-loss or storage-device failure guarantee.')
        except Exception:
            if log.exists():
                print(log.read_text(errors='replace')[-4000:])
            raise


if __name__ == '__main__':
    main()
