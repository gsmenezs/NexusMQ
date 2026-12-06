#!/usr/bin/env python3
"""SplavMQ: isolated cross-version WAL recovery test (old writer, new reader)."""
from splavmq_test_protocol import broker_env
import argparse
import hashlib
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
import time

ROOT = Path.cwd()
TOPIC = 'pagamentos'
ROLES = ('ADMIN', 'PUBLISH', 'CONSUME', 'VIEW', 'AUDIT', 'METRICS')
INITIAL, BURST, DONE = 64, 16, 4


def require(condition, message):
    if not condition:
        raise RuntimeError(message)


class HTTPFailure(RuntimeError):
    def __init__(self, status, body):
        super().__init__(f'HTTP {status}: {body[:300]!r}')
        self.status = status


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--writer-binary', type=Path, required=True, help='Previously released SplavMQ executable')
    parser.add_argument('--reader-binary', type=Path, default=ROOT / 'target/release/splavmq', help='Candidate SplavMQ executable')
    parser.add_argument('--require-segments', action='store_true', help='Verify segmented migration and reject the legacy writer after upgrade')
    args = parser.parse_args()
    writer = args.writer_binary.resolve(strict=True)
    binary = args.reader_binary.resolve(strict=True)
    principals = ROOT / 'config/principals.json'
    require(binary.is_file() and principals.is_file(), 'Run from the SplavMQ project root after cargo build --release --locked')
    require(writer.is_file(), 'Writer binary missing')
    writer_hash = hashlib.sha256(writer.read_bytes()).hexdigest()
    reader_hash = hashlib.sha256(binary.read_bytes()).hexdigest()
    require(writer_hash != reader_hash, 'Writer and reader binaries are identical; cross-version test invalid')
    print(f'Writer: {writer} SHA256={writer_hash}', flush=True)
    print(f'Reader: {binary} SHA256={reader_hash}', flush=True)
    with tempfile.TemporaryDirectory(prefix='splav-wal-compat-') as tmp:
        root = Path(tmp)
        with socket.socket() as sock:
            sock.bind(('127.0.0.1', 0))
            port = sock.getsockname()[1]
        env = dict(os.environ, SPLAV_DATA=str(root / 'data'),
                   SPLAV_BIND=f'127.0.0.1:{port}', SPLAV_AUDIT='true',
                   SPLAV_PRINCIPALS=str(principals), SPLAV_GROUP_MAX_BATCH='32',
                   SPLAV_GROUP_WAIT_US='0')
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

        @contextlib.contextmanager
        def broker(executable):
            with log.open('ab') as output:
                proc = subprocess.Popen([str(executable)], cwd=ROOT, env=broker_env(executable, env),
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
                       idempotency_key=f'crash-{i}', payload={'n': i} if payload is None else payload)

        def poll_ack():
            result = cmd('CONSUME', 'poll', topic=TOPIC, subscription='crash-queue')
            require(result.get('message') is not None, 'Expected a queue message')
            offset = result['message']['offset']
            cmd('CONSUME', 'ack', topic=TOPIC, subscription='crash-queue',
                offset=offset, receipt=result['receipt'])
            return offset

        confirmed = {}
        try:
            with broker(writer) as proc:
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

            with broker(binary):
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
                    require(all(m['payload'] == {'n': by_offset[m['offset']]} for m in batch['messages']), 'Payload mismatch')
                    cmd('CONSUME', 'commit', topic=TOPIC, subscription='crash-stream', expected=cursor, next=end)
                    cursor = end
                overview = cmd('VIEW', 'overview')
                require(overview['topics'][0]['messages'] == INITIAL + BURST, 'Logical message count mismatch')
                require(all(s['lag'] == 0 and s['dlq'] == 0 for s in overview['subscriptions']), 'Pending backlog or DLQ')
            if args.require_segments:
                data = root / 'data'
                with (data / 'events.wal').open('rb') as guard:
                    require(guard.read(8) == b'NXWAL003', 'Missing segmented storage guard')
                require(any((data / 'segments').glob('*.seg')), 'No migrated segments')
                require(not (data / '.segments-staging').exists(), 'Migration staging not finalized')
                rejection_start = log.stat().st_size
                with log.open('ab') as output:
                    old = subprocess.Popen([str(writer)], cwd=ROOT, env=broker_env(writer, env),
                                           stdout=output, stderr=subprocess.STDOUT)
                    try:
                        try:
                            code = old.wait(timeout=5)
                        except subprocess.TimeoutExpired:
                            raise RuntimeError('Legacy broker did not reject migrated storage')
                        require(code != 0, 'Legacy broker accepted migrated storage')
                    finally:
                        if old.poll() is None:
                            old.kill()
                            old.wait(timeout=10)
                rejection = log.read_bytes()[rejection_start:].decode(errors='replace')
                require(any(message in rejection for message in ('invalid WAL version', 'unknown WAL guard')),
                        'Legacy rejection did not report incompatible WAL version')
                with broker(binary):
                    overview = cmd('VIEW', 'overview')
                    require(overview['topics'][0]['messages'] == INITIAL + BURST,
                            'Messages lost after segmented restart')
                    require(all(s['lag'] == 0 and s['dlq'] == 0 for s in overview['subscriptions']),
                            'Delivery state lost after segmented restart')
                    require(pub(0)['duplicate'] is True, 'Deduplication lost after segmented restart')
                print('PASS: SEGMENTED MIGRATION, LEGACY REJECTION AND RESTART')
            print('PASS: CROSS-VERSION WAL RECOVERY')
            print('PASS: confirmed publishes, deduplication, audit, queue ACKs, stream cursor and payload replay')
            print('Scope: process SIGKILL only; no power-loss or storage-device failure guarantee.')
        except Exception:
            if log.exists():
                print(log.read_text(errors='replace')[-4000:])
            raise


if __name__ == '__main__':
    main()
