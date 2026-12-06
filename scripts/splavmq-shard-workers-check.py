#!/usr/bin/env python3
"""Isolated Alpha.2.5-B integration test; no production data or external packages."""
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
import subprocess
import tempfile
import time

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

def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--binary', type=Path, default=ROOT/'target/release/splavmq')
    parser.add_argument('--old', type=Path, default=ROOT.parent/'build-baselines/alpha.2.4/legacy-broker')
    args = parser.parse_args()
    binary, old = args.binary.resolve(), args.old.resolve()
    require(binary.is_file() and old.is_file(), 'Build the candidate and preserve the Alpha.2.4 binary first')
    print('Candidate SHA256:', hashlib.sha256(binary.read_bytes()).hexdigest())
    print('Old SHA256:', hashlib.sha256(old.read_bytes()).hexdigest())
    topics = {}
    for i in range(1000):
        name = f'shard-check-{i}'
        topics.setdefault(owner(name), name)
        if len(topics) == COUNT:
            break
    require(len(topics) == COUNT, 'Could not find one topic per shard')
    print('Topic ownership:', json.dumps(topics, sort_keys=True))
    with tempfile.TemporaryDirectory(prefix='splav-shard-check-') as tmp:
        root = Path(tmp)
        data = root/'data'
        log = root/'broker.log'
        port = free_port()
        env = dict(os.environ, SPLAV_DATA=str(data), SPLAV_BIND=f'127.0.0.1:{port}',
                   SPLAV_PRINCIPALS=str(ROOT/'config/principals.json'), SPLAV_AUDIT='true',
                   SPLAV_SHARDS=str(COUNT), SPLAV_SEGMENT_BYTES='65536', SPLAV_GROUP_MAX_BATCH='32',
                   SPLAV_GROUP_MAX_BYTES='2097152', SPLAV_GROUP_WAIT_US='0')
        env.update({f'SPLAV_{role}_TOKEN': secrets.token_hex(32) for role in ROLES})
        def request(op=None, role='ADMIN', status=200, **fields):
            conn = http.client.HTTPConnection('127.0.0.1', port, timeout=15)
            headers = {'Content-Type': 'application/json'}
            if role is not None:
                headers['Authorization'] = 'Bearer ' + env[f'SPLAV_{role}_TOKEN']
            try:
                conn.request('GET' if op is None else 'POST', '/metrics' if op is None else '/v1/command',
                             None if op is None else json.dumps(dict(op=op, **fields)), headers)
                res = conn.getresponse()
                body = res.read()
                require(res.status == status, f'{op}: expected HTTP {status}, got {res.status}: {body[:250]!r}')
                return body.decode() if op is None else (json.loads(body) if body else None)
            finally:
                conn.close()
        @contextmanager
        def broker(executable=binary, **overrides):
            with log.open('ab') as out:
                proc = subprocess.Popen([str(executable)], cwd=ROOT, env=broker_env(executable, dict(env, **overrides)), stdout=out, stderr=subprocess.STDOUT)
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
                    require(proc.poll() is None, 'Broker exited after readiness')
                    yield proc
                finally:
                    if proc.poll() is None:
                        proc.kill()
                    proc.wait(timeout=10)
        def rejected(executable=binary, **overrides):
            settings = dict(env, SPLAV_BIND=f'127.0.0.1:{free_port()}')
            settings.update(overrides)
            proc = subprocess.Popen([str(executable)], cwd=ROOT, env=broker_env(executable, settings), stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
            try:
                out, _ = proc.communicate(timeout=10)
            except subprocess.TimeoutExpired:
                proc.kill(); proc.communicate()
                raise RuntimeError('Unexpectedly accepted invalid layout or concurrent writer')
            require(proc.returncode != 0, f'Expected startup failure: {out[-500:]!r}')
            print('Rejected startup:', out.decode(errors='replace').strip()[-250:])
        def payload(i):
            return {'i': i, 'padding': 'x'*4096}
        def publish(topic, i, **kwargs):
            return request('publish', topic=topic, idempotency_key=f'key-{i}', payload=payload(i), **kwargs)
        def send_topic(topic):
            for i in range(MESSAGES):
                result = publish(topic, i)
                require(result['offset'] == i and not result['duplicate'], f'Invalid offset for {topic}')
            return topic
        try:
            with broker():
                for topic in topics.values():
                    request('create_topic', topic=topic)
                    request('create_subscription', topic=topic, subscription='q', mode='queue', lease_ms=300000)
                    request('create_subscription', topic=topic, subscription='s', mode='stream')
                with ThreadPoolExecutor(max_workers=COUNT) as pool:
                    list(pool.map(send_topic, topics.values()))
                for topic in topics.values():
                    request('publish', role='PUBLISH', status=403, topic=topic, idempotency_key='unauthorized', payload=0)
                    require(publish(topic, 0)['duplicate'], 'Deduplication failed')
                    request('publish', status=409, topic=topic, idempotency_key='key-0', payload='conflict')
                leases = {t: request('poll', topic=t, subscription='q') for t in topics.values()}
                require(len({r['receipt'] for r in leases.values()}) == COUNT, 'Cross-shard receipt collision')
                a, b = list(topics.values())[:2]
                request('ack', status=409, topic=b, subscription='q', offset=0, receipt=leases[a]['receipt'])
                for t, r in leases.items():
                    require(r['message']['offset'] == 0, 'Queue order failed')
                    request('ack', topic=t, subscription='q', offset=0, receipt=r['receipt'])
                    fetched = request('fetch', topic=t, subscription='s', limit=4)
                    require(fetched['next'] == 4 and [m['payload'] for m in fetched['messages']] == [payload(i) for i in range(4)], 'Stream replay failed')
                    request('commit', topic=t, subscription='s', expected=0, next=4)
                overview = request('overview')
                require(overview['shard_count'] == COUNT, 'Incorrect global topology')
                require({r['topic']: r['shard'] for r in overview['topics']} == {t: i for i,t in topics.items()}, 'Global topic ownership mismatch')
                require(len(overview['subscriptions']) == COUNT*2, 'Missing subscriptions')
                events = request('audit', limit=1000)['events']
                require(len({e['audit_id'] for e in events}) == len(events), 'Duplicate global audit identity')
                require({e['shard'] for e in events} == set(topics), 'Missing audit shard')
                require(sum(e['operation'] == 'overview' for e in events) == 1, 'Global query audit duplicated')
                require(len(request('audit', limit=3)['events']) == 3, 'Global audit limit wrong')
                metrics = request(None, role='METRICS')
                require('splav_shards_configured 4\n' in metrics, 'Missing topology metric')
                require(metrics.count('# TYPE splav_wal_durable_watermark_records ') == 1, 'Duplicate TYPE metadata')
                for i in topics:
                    require(f'splav_wal_durable_watermark_records{{shard="{i}"}} ' in metrics, 'Missing shard watermark')
                    require(f'splav_wal_pending_records{{shard="{i}"}} 0\n' in metrics, 'Pending durable records')
                    require(f'splav_shard_healthy{{shard="{i}"}} 1\n' in metrics, 'Missing health sample')
                request(None, role='PUBLISH', status=403)
                request(None, role=None, status=401)
                print('PASS: global overview, scoped audit and shard-labeled metrics')
                request('overview', role=None, status=401)
                request('audit', role='PUBLISH', status=403)
                rejected()
                require((data/'events.wal').read_bytes().startswith(b'NXSHD001\n'), 'Missing root marker')
                for shard, topic in topics.items():
                    shard_path = data/'shards'/f'{shard:04}'
                    require((shard_path/'events.wal').read_bytes() == b'NXWAL003', 'Unexpected shard WAL guard')
                    require(len(list((shard_path/'segments').glob('*.seg'))) > 1, f'No segment rotation in shard {shard}')
                print('PASS: parallel topic operations, local WALs, authorization, scoped receipts and exclusive root lock')
            # Context manager sends SIGKILL, after all preceding replies completed.
            rejected(old)
            rejected(SPLAV_SHARDS='1')
            rejected(SPLAV_SHARDS='2')
            with broker():
                for t in topics.values():
                    for i in range(MESSAGES):
                        result = publish(t, i)
                        require(result['duplicate'] and result['offset'] == i, 'Confirmed publish lost')
                    leased = request('poll', topic=t, subscription='q')
                    require(leased['message']['offset'] == 1, 'Queue ACK lost')
                    fetched = request('fetch', topic=t, subscription='s', limit=4)
                    require([m['payload'] for m in fetched['messages']] == [payload(i) for i in range(4, 8)], 'Stream cursor or payload lost')
                print(f'PASS: recovered {COUNT*MESSAGES} confirmed publications, queue ACKs and stream cursors')
            legacy = root/'legacy'
            with broker(old, SPLAV_DATA=str(legacy), SPLAV_SHARDS='1'):
                request('create_topic', topic='legacy-topic')
            before = (legacy/'events.wal').read_bytes()
            rejected(SPLAV_DATA=str(legacy))
            require((legacy/'events.wal').read_bytes() == before, 'Legacy guard modified')
            with broker(SPLAV_DATA=str(legacy), SPLAV_SHARDS='1'):
                request('publish', topic='legacy-topic', idempotency_key='k', payload=1)
                require(request('overview')['topics'][0]['messages'] == 1, 'Single-shard compatibility failed')
            print('PASS: legacy layout remains single-shard compatible; implicit migration refused')
            print('PASS: INDEPENDENT ENGINE WORKERS')
            print('Scope: process SIGKILL after confirmed replies; not a power-loss, device-failure or in-flight crash proof.')
        except Exception:
            if log.exists():
                print(log.read_text(errors='replace')[-4000:])
            raise

if __name__ == '__main__':
    main()
