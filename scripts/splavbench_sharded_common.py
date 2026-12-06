"""Isolated Linux benchmark helpers; standard library only."""
from splavmq_test_protocol import broker_env
import contextlib
import hashlib
import http.client
import json
import math
import os
from pathlib import Path
import secrets
import socket
import struct
import subprocess
import tempfile
import time
import zlib

ROOT = Path(__file__).resolve().parent.parent
ROLES = ('ADMIN', 'PUBLISH', 'CONSUME', 'VIEW', 'AUDIT', 'METRICS')

def require(condition, detail):
    if not condition:
        raise RuntimeError(detail)

def owner(topic, shards):
    h = 14695981039346656037
    for b in topic.encode('utf-8'):
        h = ((h ^ b) * 1099511628211) & ((1 << 64) - 1)
    return h % shards

def balanced_topics(count):
    # For powers of two up to 16, the same names cover equal shard loads.
    require(count in (1, 16), 'Expected one or sixteen topics')
    if count == 1:
        return ['bench-topic-0']
    result = {}
    for i in range(4096):
        name = f'bench-topic-{i}'
        result.setdefault(owner(name, 16), name)
        if len(result) == 16:
            return [result[i] for i in range(16)]
    raise RuntimeError('Unable to balance topics')

def sha(path):
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()

def is_busy(status, raw):
    if status != 503: return False
    try: return json.loads(raw).get("error") == "busy; retry with backoff"
    except (ValueError, AttributeError): return False

def free_port():
    with socket.socket() as sock:
        sock.bind(('127.0.0.1', 0))
        return sock.getsockname()[1]

class Client:
    def __init__(self, port, env):
        self.conn = http.client.HTTPConnection('127.0.0.1', port, timeout=30)
        self.env = env
    def __enter__(self):
        return self
    def __exit__(self, *args):
        self.conn.close()
    def request(self, op, role='ADMIN', on_sent=None, **fields):
        body = None if op is None else json.dumps(dict(op=op, **fields), separators=(',', ':')).encode()
        headers = {'Authorization': 'Bearer '+self.env[f'SPLAV_{role}_TOKEN'], 'Content-Type':'application/json'}
        start = time.perf_counter_ns()
        self.conn.request('GET' if op is None else 'POST', '/metrics' if op is None else '/v1/command', body, headers)
        if on_sent:
            on_sent()
        res = self.conn.getresponse()
        raw = res.read()
        return res.status, raw, (time.perf_counter_ns()-start)/1e6
    def cmd(self, op, role='ADMIN', retry=False, **fields):
        start = time.perf_counter_ns()
        rejected = 0
        while True:
            status, raw, _ = self.request(op, role, **fields)
            if status == 200:
                return (raw.decode() if op is None else json.loads(raw)), (time.perf_counter_ns()-start)/1e6, rejected
            if not is_busy(status, raw) or not retry or rejected >= 100 or time.perf_counter_ns()-start > 60e9:
                raise RuntimeError(f'{op}: HTTP {status}: {raw[:250]!r}')
            rejected += 1
            time.sleep(min(.002 * 2**min(rejected-1,5), .05) + secrets.randbelow(2000)/1e6)

@contextlib.contextmanager
def workspace(parent=None):
    with tempfile.TemporaryDirectory(prefix='splav-sharded-', dir=parent) as directory:
        root = Path(directory)
        # Dedicated wildcard principals only in this isolated process.
        roles = ('admin','publisher','consumer','viewer','auditor','metrics')
        principals = [{'id':f'bench-{name.lower()}','application':'splavbench','platform':'workstation','role':role,
                       'destinations':['*'],'token_env':f'SPLAV_{name}_TOKEN'} for name,role in zip(ROLES,roles)]
        (root/'principals.json').write_text(json.dumps(principals))
        yield root

@contextlib.contextmanager
def broker(root, binary, shards, segment_bytes, group_bytes=2097152, group_wait_us=0):
    port = free_port()
    env = {k:v for k,v in os.environ.items() if not k.startswith('SPLAV_')}
    env.update(SPLAV_DATA=str(root/'data'), SPLAV_BIND=f'127.0.0.1:{port}', SPLAV_AUDIT='true',
               SPLAV_PRINCIPALS=str(root/'principals.json'), SPLAV_SHARDS=str(shards),
               SPLAV_SEGMENT_BYTES=str(segment_bytes), SPLAV_GROUP_MAX_BATCH='32',
               SPLAV_GROUP_MAX_BYTES=str(group_bytes), SPLAV_GROUP_WAIT_US=str(group_wait_us))
    # Identity is stable across restarts; token contents need not be.
    env.update({f'SPLAV_{r}_TOKEN':secrets.token_hex(32) for r in ROLES})
    log = root/'broker.log'
    with log.open('ab') as output:
        proc = subprocess.Popen([str(binary)], cwd=ROOT, env=broker_env(binary, env), stdout=output, stderr=subprocess.STDOUT)
        try:
            deadline = time.monotonic()+30
            while time.monotonic() < deadline:
                require(proc.poll() is None, 'Broker exited before readiness')
                try:
                    with socket.create_connection(('127.0.0.1',port),timeout=.2):
                        break
                except OSError:
                    time.sleep(.05)
            else:
                raise RuntimeError('Broker readiness timeout')
            yield proc, port, env
        except BaseException:
            print(log.read_text(errors='replace')[-4000:])
            raise
        finally:
            if proc.poll() is None:
                proc.kill()
            proc.wait(timeout=10)

def proc_stats(pid):
    fields = Path(f'/proc/{pid}/stat').read_text().rsplit(')',1)[1].split()
    stats = {'cpu_seconds':(int(fields[11])+int(fields[12]))/os.sysconf('SC_CLK_TCK')}
    for line in Path(f'/proc/{pid}/status').read_text().splitlines():
        if line.startswith(('VmRSS:', 'VmHWM:')):
            stats[line.split(':')[0]+'_KiB'] = int(line.split()[1])
    return stats

def latency(samples, elapsed, retries):
    ordered = sorted(samples)
    require(ordered and elapsed>0, 'Empty measurement')
    out = {'messages':len(ordered), 'seconds':elapsed, 'messages_per_second':len(ordered)/elapsed,
           'http_503_retries':retries, 'over_8ms':sum(v>8 for v in ordered), 'max_ms':ordered[-1]}
    for name,q in [('p50',.5),('p95',.95),('p99',.99),('p999',.999),('p9999',.9999)]:
        out[name+'_ms']=ordered[math.ceil(q*len(ordered))-1]
    return out

def metrics(client, shards):
    raw,_,_ = client.cmd(None,'METRICS')
    result = {i:{} for i in range(shards)}
    for line in raw.splitlines():
        if line.startswith('#') or not line:
            continue
        name,value = line.split(' ',1)
        if '{' in name:
            base,labels = name.split('{',1)
            if not labels.startswith('shard="') or ',' in labels:
                continue
            shard = int(labels.split('"')[1])
        else:
            base,shard = name,0
            if shards != 1:
                continue
        if base.startswith(('splav_wal_','splav_group_','splav_shard_')):
            result[shard][base]=float(value) if base.endswith('seconds_total') else int(value)
    for shard, row in result.items():
        for unit in ('records','bytes'):
            require(row[f'splav_wal_pending_{unit}']==0, f'Pending {unit} in shard {shard}')
            require(row[f'splav_wal_append_watermark_{unit}']==row[f'splav_wal_durable_watermark_{unit}'], 'Watermark mismatch')
    return result

def disk_frames(root, shards):
    result={}
    for shard in range(shards):
        directory=root/'data' if shards==1 else root/'data'/'shards'/f'{shard:04}'
        records=frame_bytes=0
        paths=sorted((directory/'segments').glob('*.seg'))
        require(paths, 'Missing WAL segments')
        for index,path in enumerate(paths):
            with path.open('rb') as stream:
                header=stream.read(32)
                require(len(header)==32 and header[:8]==b'NXSEG001','Invalid segment header')
                require(struct.unpack_from('<QQ',header,8)==(index,records),'Invalid segment sequence')
                require(struct.unpack_from('<I',header,24)[0]==zlib.crc32(header[:24]),'Invalid header CRC')
                while True:
                    frame=stream.read(12)
                    if not frame: break
                    require(len(frame)==12,'Incomplete frame')
                    size,inverse,crc=struct.unpack('<III',frame)
                    require(0<size<=16*1024*1024 and inverse==(size^0xffffffff),'Invalid frame size')
                    payload=stream.read(size)
                    require(len(payload)==size and zlib.crc32(payload)==crc,'Invalid frame CRC')
                    records+=1
                    frame_bytes+=12+size
        result[shard]={'records':records,'bytes':frame_bytes,'segments':len(paths)}
    return result

def verify_disk(root, shards, snapshot):
    disk=disk_frames(root,shards)
    for shard,row in disk.items():
        for unit in ('records','bytes'):
            require(row[unit]==snapshot[shard][f'splav_wal_durable_watermark_{unit}'], f'Shard {shard} disk {unit} mismatch')
    return disk
