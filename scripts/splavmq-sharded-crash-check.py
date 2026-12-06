#!/usr/bin/env python3
"""SIGKILL during concurrent publications; replay before retrying uncertain keys."""
import argparse
from concurrent.futures import ThreadPoolExecutor
import http.client
import json
from pathlib import Path
import sys
import threading
import time
sys.dont_write_bytecode = True
from splavbench_sharded_common import (ROOT, Client, balanced_topics, broker, metrics, owner,
                                      require, sha, verify_disk, workspace, is_busy)

SHARDS=4
WORKERS=16

def run(args):
    topics={}
    for t in balanced_topics(16): topics.setdefault(owner(t,SHARDS),t)
    confirmed={}; attempted={}; rejected=set(); sent=set(); active=set(); failures=[]
    condition=threading.Condition(); stop=threading.Event(); gate=threading.Barrier(WORKERS+1)
    def payload(key): return {'key':key,'padding':'x'*4096}
    def publish(client,topic,key):
        row,_,_=client.cmd('publish','PUBLISH',topic=topic,idempotency_key=key,payload=payload(key))
        return row
    with workspace(args.data_root) as root:
        with broker(root,args.binary,SHARDS,65536,args.group_bytes) as (proc,port,env):
            with Client(port,env) as client:
                for topic in topics.values():
                    client.cmd('create_topic',topic=topic)
                    client.cmd('create_subscription',topic=topic,subscription='s',mode='stream')
                    for i in range(16):
                        key=f'warm-{topic}-{i}'; row=publish(client,topic,key)
                        require(row['offset']==i and not row['duplicate'],'Warm publication mismatch')
                        attempted[key]=topic; confirmed[key]=row['offset']
            def producer(w):
                topic=topics[w%SHARDS]
                try:
                    with Client(port,env) as client:
                        gate.wait(timeout=20)
                        for i in range(512):
                            key=f'flight-{w}-{i}'
                            with condition:
                                if stop.is_set(): return
                                attempted[key]=topic
                            def on_sent():
                                with condition:
                                    sent.add(key); active.add(key); condition.notify_all()
                            try:
                                status,raw,_=client.request('publish','PUBLISH',on_sent=on_sent,topic=topic,idempotency_key=key,payload=payload(key))
                                with condition:
                                    if status==200:
                                        row=json.loads(raw)
                                        require(not row['duplicate'] and row['id']==f'{topic}:{row["offset"]}','Invalid successful reply')
                                        confirmed[key]=row['offset']
                                    elif is_busy(status,raw): rejected.add(key)
                                    elif status==503 and stop.is_set(): return
                                    else: raise RuntimeError(f'Unexpected HTTP {status}: {raw[:250]!r}')
                            except (OSError,http.client.HTTPException) as e:
                                if not stop.is_set(): raise RuntimeError('Transport failure before SIGKILL') from e
                                return
                            finally:
                                with condition:
                                    active.discard(key); condition.notify_all()
                except BaseException as e:
                    with condition:
                        failures.append(repr(e)); condition.notify_all()
            with ThreadPoolExecutor(max_workers=WORKERS) as pool:
                futures=[pool.submit(producer,w) for w in range(WORKERS)]
                try:
                    gate.wait(timeout=20)
                    with condition:
                        deadline=time.monotonic()+30
                        while not failures:
                            if len(sent)>=32 and len(confirmed)>=80 and len({attempted[k] for k in active})>=2:
                                break
                            remaining=deadline-time.monotonic()
                            if remaining<=0: raise RuntimeError('Did not observe concurrent outstanding sends on at least two shards')
                            condition.wait(timeout=remaining)
                        require(not failures, f'Producer failed: {failures}')
                        outstanding=set(active)
                        stop.set()
                        proc.kill() # SIGKILL, not a graceful shutdown.
                    proc.wait(timeout=10)
                    require(proc.returncode==-9,'Expected SIGKILL')
                finally:
                    stop.set()
                    if proc.poll() is None: proc.kill()
                for f in futures: f.result(timeout=35)
            require(not failures, f'Producer errors: {failures}')
        uncertain=set(attempted)-set(confirmed)-rejected
        require(uncertain and outstanding & uncertain,'No observed unresolved outstanding request; rerun')
        print(f'SIGKILL: confirmed={len(confirmed)} uncertain={len(uncertain)} HTTP503={len(rejected)} outstanding_sent={len(outstanding)}',flush=True)
        with broker(root,args.binary,SHARDS,65536,args.group_bytes) as (_,port,env):
            with Client(port,env) as client:
                before=metrics(client,SHARDS); disk=verify_disk(root,SHARDS,before)
                overview,_,_=client.cmd('overview','VIEW')
                counts={r['topic']:r['messages'] for r in overview['topics']}
                require(set(counts)==set(topics.values()),'Lost or extra topic')
                recovered={}
                for topic,count in counts.items():
                    cursor=0
                    while cursor<count:
                        row,_,_=client.cmd('fetch','CONSUME',topic=topic,subscription='s',limit=50)
                        nxt=row['next']; msgs=row['messages']
                        require(nxt>cursor and len(msgs)==nxt-cursor,'Replay gap')
                        for offset,msg in enumerate(msgs,cursor):
                            key=msg['key']
                            require(key not in recovered and attempted.get(key)==topic and key not in rejected,'Unexpected or duplicate recovered key')
                            require(msg['offset']==offset and msg['id']==f'{topic}:{offset}' and msg['payload']==payload(key),'Replay corruption')
                            recovered[key]=offset
                        client.cmd('commit','CONSUME',topic=topic,subscription='s',expected=cursor,next=nxt)
                        cursor=nxt
                require(all(recovered.get(k)==v for k,v in confirmed.items()),'Confirmed publication lost or offset changed')
                print(f'PASS: pre-retry replay; confirmed={len(confirmed)} uncertain_durable={len(uncertain & set(recovered))}; disk={json.dumps(disk)}',flush=True)
                # Retry only unconfirmed/rejected keys, then verify dedup for every key.
                expected=dict(recovered)
                for key in sorted(set(attempted)-set(confirmed)):
                    row=publish(client,attempted[key],key)
                    require(row['duplicate']==(key in recovered),'Incorrect retry dedup classification')
                    if key in recovered: require(row['offset']==recovered[key],'Recovered receipt offset changed')
                    expected[key]=row['offset']
                for key,topic in attempted.items():
                    row=publish(client,topic,key)
                    require(row['duplicate'] and row['offset']==expected[key],'Idempotency mismatch after retry')
                overview,_,_=client.cmd('overview','VIEW')
                for row in overview['topics']:
                    values=[expected[k] for k,t in attempted.items() if t==row['topic']]
                    require(row['messages']==len(values) and sorted(values)==list(range(len(values))),'Post-retry offset gap')
                verify_disk(root,SHARDS,metrics(client,SHARDS))
        print('PASS: MULTISHARD IN-FLIGHT CRASH RECOVERY')
        print('Scope: client-observed outstanding sends at SIGKILL; not proof of precise WAL crash point or power-loss durability.')

def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--binary',type=Path,default=ROOT/'target/release/splavmq')
    p.add_argument('--group-bytes',type=int,choices=[1,4096,131072,2097152],default=2097152)
    p.add_argument('--data-root',type=Path)
    args=p.parse_args(); args.binary=args.binary.resolve()
    require(args.binary.is_file(),'Missing broker binary')
    print(f'Candidate SHA256: {sha(args.binary)}; shards={SHARDS}; group_bytes={args.group_bytes}',flush=True)
    run(args)

if __name__=='__main__': main()
