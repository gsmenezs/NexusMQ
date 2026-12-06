#!/usr/bin/env python3
"""Offline migration integration test. Uses only temporary data and ephemeral tokens."""
from splavmq_test_protocol import broker_env
import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
import hashlib
import http.client
import json
import os
from pathlib import Path
import secrets
import socket
import struct
import subprocess
import tempfile
import time
import zlib

ROOT = Path.cwd()
ROLES = ('ADMIN', 'PUBLISH', 'CONSUME', 'VIEW', 'AUDIT', 'METRICS')
COUNT = 4
MESSAGES = 24


def require(condition, detail):
    if not condition:
        raise RuntimeError(detail)


def owner(topic):
    h = 14695981039346656037
    for b in topic.encode('utf-8'):
        h = ((h ^ b) * 1099511628211) & ((1 << 64) - 1)
    return h % COUNT


def free_port():
    with socket.socket() as sock:
        sock.bind(('127.0.0.1', 0))
        return sock.getsockname()[1]


def snapshot(root):
    return {str(p.relative_to(root)): hashlib.sha256(p.read_bytes()).hexdigest()
            for p in root.rglob('*') if p.is_file()}


def count_records(root):
    records = 0
    for index, path in enumerate(sorted((root/'segments').glob('*.seg'))):
        data = path.read_bytes()
        require(len(data) >= 32 and data[:8] == b'NXSEG001', 'Invalid segment magic')
        require(struct.unpack_from('<QQ', data, 8) == (index, records), 'Invalid segment sequence')
        require(struct.unpack_from('<I', data, 24)[0] == zlib.crc32(data[:24]), 'Invalid segment header checksum')
        pos = 32
        while pos < len(data):
            require(pos + 12 <= len(data), 'Incomplete frame header')
            size, inverse, crc = struct.unpack_from('<III', data, pos)
            pos += 12
            require(size > 0 and inverse == (size ^ 0xffffffff) and pos + size <= len(data), 'Invalid frame length')
            require(zlib.crc32(data[pos:pos+size]) == crc, 'Invalid frame checksum')
            pos += size
            records += 1
    return records


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--binary', type=Path, default=ROOT/'target/release/splavmq')
    parser.add_argument('--old', type=Path, default=ROOT.parent/'build-baselines/alpha.2.4/legacy-broker')
    parser.add_argument('--stage-b', type=Path, default=ROOT.parent/'build-baselines/alpha.2.5b/legacy-broker')
    args = parser.parse_args()
    binary, old, stage_b = args.binary.resolve(), args.old.resolve(), args.stage_b.resolve()
    for path in (binary, old, stage_b):
        require(path.is_file(), f'Missing binary: {path}')
        print(f'{path.name} SHA256={hashlib.sha256(path.read_bytes()).hexdigest()}')
    topics = {}
    for i in range(1000):
        name = f'migration-check-{i}'
        topics.setdefault(owner(name), name)
        if len(topics) == COUNT:
            break
    require(len(topics) == COUNT, 'Missing shard topic')
    with tempfile.TemporaryDirectory(prefix='splav-migration-check-') as tmp:
        root = Path(tmp)
        source, destination = root/'source', root/'destination'
        log = root/'broker.log'
        port = free_port()
        env = dict(os.environ, SPLAV_BIND=f'127.0.0.1:{port}',
                   SPLAV_PRINCIPALS=str(ROOT/'config/principals.json'), SPLAV_AUDIT='true',
                   SPLAV_SEGMENT_BYTES='65536', SPLAV_GROUP_MAX_BATCH='32',
                   SPLAV_GROUP_MAX_BYTES='2097152', SPLAV_GROUP_WAIT_US='0')
        env.update({f'SPLAV_{role}_TOKEN': secrets.token_hex(32) for role in ROLES})

        def request(op, role='ADMIN', status=200, **fields):
            conn = http.client.HTTPConnection('127.0.0.1', port, timeout=15)
            try:
                conn.request('POST', '/v1/command', json.dumps(dict(op=op, **fields)),
                             {'Content-Type':'application/json', 'Authorization':'Bearer '+env[f'SPLAV_{role}_TOKEN']})
                res = conn.getresponse()
                body = res.read()
                require(res.status == status, f'{op}: expected HTTP {status}, got {res.status}: {body[:250]!r}')
                return json.loads(body)
            finally:
                conn.close()

        @contextmanager
        def broker(executable, data, count):
            with log.open('ab') as out:
                proc = subprocess.Popen([str(executable)], cwd=ROOT,
                    env=broker_env(executable, dict(env, SPLAV_DATA=str(data), SPLAV_SHARDS=str(count))), stdout=out, stderr=subprocess.STDOUT)
                try:
                    deadline = time.monotonic()+20
                    while time.monotonic() < deadline:
                        require(proc.poll() is None, 'Broker exited during startup')
                        try:
                            with socket.create_connection(('127.0.0.1', port), timeout=.2):
                                break
                        except OSError:
                            time.sleep(.05)
                    else:
                        raise RuntimeError('Broker did not become ready')
                    yield
                finally:
                    if proc.poll() is None:
                        proc.kill()
                    proc.wait(timeout=10)

        def migrate(dest, success, count=COUNT):
            proc = subprocess.run([str(binary), 'migrate-single-to-shards', str(source), str(dest), str(count)],
                                  cwd=ROOT, env=env, capture_output=True, text=True, timeout=60)
            require((proc.returncode == 0) == success, f'Unexpected migration outcome: {proc.stdout} {proc.stderr}')
            if success:
                print(proc.stdout.strip())
            else:
                print('Rejected migration:', proc.stderr.strip()[-200:])

        def rejected(executable, data, count):
            proc = subprocess.Popen([str(executable)], cwd=ROOT, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                env=broker_env(executable, dict(env, SPLAV_DATA=str(data), SPLAV_SHARDS=str(count), SPLAV_BIND=f'127.0.0.1:{free_port()}')))
            try:
                out, _ = proc.communicate(timeout=10)
            except subprocess.TimeoutExpired:
                proc.kill(); proc.communicate()
                raise RuntimeError('Unexpectedly accepted storage layout')
            require(proc.returncode != 0, f'Expected rejection: {out[-400:]!r}')
            print('Rejected startup:', out.decode(errors='replace').strip()[-200:])

        def payload(i):
            return {'i':i, 'padding':'x'*4096}

        def publish(t, i):
            return request('publish', topic=t, idempotency_key=f'key-{i}', payload=payload(i))

        try:
            leases = {}
            with broker(old, source, 1):
                for topic in topics.values():
                    request('create_topic', topic=topic)
                    request('create_subscription', topic=topic, subscription='q', mode='queue', lease_ms=3600000)
                    request('create_subscription', topic=topic, subscription='s', mode='stream')
                    request('create_subscription', topic=topic, subscription='d', mode='queue', max_attempts=1, lease_ms=3600000)
                    for i in range(MESSAGES):
                        result = publish(topic, i)
                        require(result['offset'] == i and not result['duplicate'], 'Invalid publish')
                    first = request('poll', topic=topic, subscription='q')
                    request('ack', topic=topic, subscription='q', offset=0, receipt=first['receipt'])
                    leases[topic] = request('poll', topic=topic, subscription='q')['receipt']
                    dlq = request('poll', topic=topic, subscription='d')
                    request('nack', topic=topic, subscription='d', offset=0, receipt=dlq['receipt'])
                    request('commit', topic=topic, subscription='s', expected=0, next=4)
                request('audit')  # global audit history must also migrate
                migrate(destination, False)  # lock excludes a live source
                require(not destination.exists(), 'Live source created destination')
            before = snapshot(source)
            source_records = count_records(source)
            migrate(destination, True)
            require(snapshot(source) == before, 'Source changed during migration')
            require((destination/'events.wal').read_bytes().startswith(b'NXSHD002\n'), 'Wrong migrated marker')
            recovered = [count_records(destination/'shards'/f'{i:04}') for i in range(COUNT)]
            require(sum(recovered) == source_records, 'Historical frame count mismatch')
            print(f'PASS: source unchanged; {source_records} records imported; per-shard={recovered}')
            migrate(destination, False)
            rejected(old, destination, 1)
            rejected(stage_b, destination, COUNT)
            rejected(binary, destination, 2)
            with broker(binary, destination, COUNT):
                def check_topic(topic):
                    for i in range(MESSAGES):
                        result = publish(topic, i)
                        require(result['duplicate'] and result['offset'] == i, 'Dedup state lost')
                    fetched = request('fetch', topic=topic, subscription='s', limit=4)
                    require(fetched['cursor'] == 4 and [m['payload'] for m in fetched['messages']] == [payload(i) for i in range(4,8)], 'Stream state lost')
                    request('ack', topic=topic, subscription='q', offset=1, receipt=leases[topic])
                    lease = request('poll', topic=topic, subscription='q')
                    require(lease['message']['offset'] == 2 and lease['receipt'] > source_records, 'Queue state or receipt namespace lost')
                    request('ack', topic=topic, subscription='q', offset=2, receipt=lease['receipt'])
                    request('redrive', topic=topic, subscription='d', offset=0)
                    retry = request('poll', topic=topic, subscription='d')
                    require(retry['message']['offset'] == 0 and retry['receipt'] > source_records, 'DLQ state lost')
                    request('ack', topic=topic, subscription='d', offset=0, receipt=retry['receipt'])
                    result = publish(topic, MESSAGES)
                    require(result['offset'] == MESSAGES and not result['duplicate'], 'New publish offset wrong')
                    return lease['receipt']
                with ThreadPoolExecutor(max_workers=COUNT) as pool:
                    receipts = list(pool.map(check_topic, topics.values()))
                require(len(set(receipts)) == COUNT, 'Receipt collision')
            with broker(binary, destination, COUNT):
                for topic in topics.values():
                    require(publish(topic, MESSAGES)['duplicate'], 'Post-migration publish lost')
                    q = request('poll', topic=topic, subscription='q')
                    require(q['message']['offset'] == 3, 'Migrated queue ACK lost')
            require(snapshot(source) == before, 'Source changed after cutover test')
            print('PASS: migrated messages, offsets, deduplication, leases, DLQ, cursors and restart')
            print('PASS: OFFLINE SHARDED MIGRATION')
            print('Scope: offline copy; process restart/SIGKILL after replies; not power-loss or device-failure proof.')
        except Exception:
            if log.exists():
                print(log.read_text(errors='replace')[-4000:])
            raise


if __name__ == '__main__':
    main()
