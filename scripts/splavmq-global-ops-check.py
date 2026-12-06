#!/usr/bin/env python3
"""Open real stage-B data with stage D and verify global durable snapshots."""
from splavmq_test_protocol import broker_env
import argparse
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
import runpy

ROOT = Path.cwd()
ROLES = ('ADMIN', 'PUBLISH', 'CONSUME', 'VIEW', 'AUDIT', 'METRICS')
COUNT = 4
MESSAGES = 8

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
    parser.add_argument('--old', type=Path, default=ROOT.parent/'build-baselines/alpha.2.5b/legacy-broker')
    args = parser.parse_args()
    binary, old = args.binary.resolve(), args.old.resolve()
    require(binary.is_file() and old.is_file(), 'Build the candidate and preserve the Alpha.2.5-B binary first')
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
        count_records = runpy.run_path(str(ROOT/'scripts/splavmq-sharded-migration-check.py'))['count_records']
        def metric(text, name, shard):
            prefix = f'{name}{{shard="{shard}"}} '
            samples = [line[len(prefix):] for line in text.splitlines() if line.startswith(prefix)]
            require(len(samples) == 1, f'Missing or duplicate sample: {prefix}')
            return int(samples[0])
        try:
            with broker(old):
                for topic in topics.values():
                    request('create_topic', topic=topic)
                    request('create_subscription', topic=topic, subscription='q', mode='queue', lease_ms=300000)
                    request('create_subscription', topic=topic, subscription='s', mode='stream')
                    for i in range(MESSAGES):
                        request('publish', topic=topic, idempotency_key=f'key-{i}', payload=i)
                    leased = request('poll', topic=topic, subscription='q')
                    request('ack', topic=topic, subscription='q', offset=0, receipt=leased['receipt'])
                    request('commit', topic=topic, subscription='s', expected=0, next=2)
            marker = (data/'events.wal').read_bytes()
            require(marker.startswith(b'NXSHD001\n'), 'Unexpected source marker')
            with broker():
                overview = request('overview', role='VIEW')
                require(overview['snapshot_consistency'] == 'per_shard_durable', 'Missing snapshot contract')
                require(overview['shard_count'] == COUNT, 'Wrong shard count')
                require({r['topic']:r['shard'] for r in overview['topics']} == {t:i for i,t in topics.items()}, 'Ownership mismatch')
                require(all(r['messages'] == MESSAGES for r in overview['topics']), 'Lost messages')
                require(len(overview['subscriptions']) == COUNT*2, 'Lost subscriptions')
                for row in overview['subscriptions']:
                    require(row['lag'] == (MESSAGES-1 if row['subscription']=='q' else MESSAGES-2), 'Incorrect lag')
                request('overview', role=None, status=401)
                request('audit', role='PUBLISH', status=403)
                events = request('audit', role='AUDIT', limit=1000)['events']
                require(len(events) == len({e['audit_id'] for e in events}), 'Audit ID collision')
                require({e['shard'] for e in events} == set(topics), 'Missing audit shard')
                require(sum(e['operation']=='overview' and e['outcome']=='success' for e in events)==1, 'Overview audit duplicated')
                require(sum(e['operation']=='overview' and e['outcome']=='denied_or_failed' for e in events)==1, 'Denied overview not audited')
                require(sum(e['operation']=='audit' and e['outcome']=='denied_or_failed' for e in events)==1, 'Denied audit not audited')
                require(len(request('audit', limit=2)['events'])==2, 'Global limit incorrect')
                request(None, role=None, status=401)
                request(None, role='PUBLISH', status=403)
                metrics = request(None, role='METRICS')
                for shard in topics:
                    local = data/'shards'/f'{shard:04}'
                    records = count_records(local)
                    frame_bytes = sum(p.stat().st_size-32 for p in (local/'segments').glob('*.seg'))
                    for which in ('append','durable'):
                        require(metric(metrics,f'splav_wal_{which}_watermark_records',shard)==records, 'Record watermark mismatch')
                        require(metric(metrics,f'splav_wal_{which}_watermark_bytes',shard)==frame_bytes, 'Byte watermark mismatch')
                    require(metric(metrics,'splav_wal_pending_records',shard)==0, 'Pending records at barrier')
                    require(metric(metrics,'splav_wal_pending_bytes',shard)==0, 'Pending bytes at barrier')
                for line in metrics.splitlines():
                    if line.startswith('# TYPE '):
                        require(metrics.splitlines().count(line)==1, 'Duplicate metric metadata')
                print('PASS: stage-B layout, global authorization, lag, unique audit identities and exact shard watermarks')
            with broker():
                events = request('audit', role='AUDIT', limit=1000)['events']
                require(sum(e['operation']=='overview' and e['outcome']=='success' for e in events)==1, 'Global audit not recovered')
                require((data/'events.wal').read_bytes()==marker, 'Topology marker changed')
                overview = request('overview', role='VIEW')
                require(len(overview['topics'])==COUNT, 'Topic recovery failed')
            print('PASS: GLOBAL OPERATIONS AND OBSERVABILITY')
        except Exception:
            if log.exists():
                print(log.read_text(errors='replace')[-4000:])
            raise

if __name__ == '__main__':
    main()
