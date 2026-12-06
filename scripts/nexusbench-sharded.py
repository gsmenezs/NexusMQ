#!/usr/bin/env python3
"""Controlled multi-topic publish benchmark (Linux/WSL, Python stdlib)."""
import argparse
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
import json
import os
from pathlib import Path
import platform
import sys
import threading
import time
sys.dont_write_bytecode = True
from nexusbench_sharded_common import (ROOT, Client, balanced_topics, broker, latency, metrics,
                                      owner, proc_stats, require, sha, verify_disk, workspace)

def run(args):
    topics=balanced_topics(args.topics)
    require(args.messages % args.topics == 0 and args.workers % args.topics == 0,
            'Messages must divide evenly among topics; workers must be divisible by topics')
    require(args.messages//args.topics <= 100000, 'Per-topic message limit exceeded')
    expected=Counter({t:args.messages//args.topics for t in topics})
    load={i:0 for i in range(args.shards)}
    for topic,n in expected.items(): load[owner(topic,args.shards)]+=n
    with workspace(args.data_root) as root, broker(root,args.binary,args.shards,args.segment_bytes,group_wait_us=args.group_wait_us) as (proc,port,env):
        with Client(port,env) as admin:
            for topic in topics:
                admin.cmd('create_topic',topic=topic)
                for sub,mode in [('q','queue'),('s','stream')]:
                    admin.cmd('create_subscription',topic=topic,subscription=sub,mode=mode,lease_ms=300000)
            before=metrics(admin,args.shards)
            initial=proc_stats(proc.pid)
            gate=threading.Barrier(args.workers+1)
            payload='x'*(args.payload_bytes-2)
            def producer(w):
                topic=topics[w%len(topics)]
                samples,offsets,retries=[],[],0
                with Client(port,env) as client:
                    gate.wait(timeout=30)
                    for i in range(w,args.messages,args.workers):
                        row,ms,retry=client.cmd('publish','PUBLISH',retry=True,topic=topic,idempotency_key=f'bench-{i}',payload=payload)
                        require(row['duplicate'] is False,'Unexpected duplicate')
                        require(row['id']==f'{topic}:{row["offset"]}','Unexpected message identity')
                        offsets.append((i,row['offset'])); samples.append(ms); retries+=retry
                return topic,samples,offsets,retries
            with ThreadPoolExecutor(max_workers=args.workers) as pool:
                futures=[pool.submit(producer,w) for w in range(args.workers)]
                start=time.perf_counter(); gate.wait(timeout=30)
                results=[f.result() for f in futures]; elapsed=time.perf_counter()-start
            final=proc_stats(proc.pid)
            after=metrics(admin,args.shards)
            disk=verify_disk(root,args.shards,after)
            samples=[]; retries=0; offsets={t:[] for t in topics}; by_key={}
            for topic,times,ids,r in results:
                samples.extend(times); retries+=r
                offsets[topic].extend(offset for _,offset in ids)
                by_key.update({key:(topic,offset) for key,offset in ids})
            require(len(by_key)==args.messages,'Missing producer keys')
            for topic,values in offsets.items():
                require(sorted(values)==list(range(expected[topic])), f'Offset gap or duplicate: {topic}')
            overview,_,_=admin.cmd('overview','VIEW')
            require({r['topic']:r['messages'] for r in overview['topics']}==dict(expected),'Overview count mismatch')
            if args.shards>1:
                require({r['topic']:r['shard'] for r in overview['topics']}=={t:owner(t,args.shards) for t in topics},'Wrong ownership')
            for i in range(args.workers):
                topic,offset=by_key[i]
                row,_,_=admin.cmd('publish','PUBLISH',topic=topic,idempotency_key=f'bench-{i}',payload=payload)
                require(row['duplicate'] and row['offset']==offset,'Deduplication failed')
            delta={}
            for shard in range(args.shards):
                a,b=before[shard],after[shard]
                fields=('nexus_wal_syncs_total','nexus_wal_synced_events_total','nexus_wal_sync_duration_seconds_total','nexus_wal_durable_watermark_bytes','nexus_wal_durable_watermark_records','nexus_shard_admission_rejected_total')
                d={k:b[k]-a[k] for k in fields if k in a and k in b}
                syncs=d['nexus_wal_syncs_total']
                d['events_per_sync']=d['nexus_wal_synced_events_total']/syncs if syncs else None
                d['mean_sync_ms']=1000*d['nexus_wal_sync_duration_seconds_total']/syncs if syncs else None
                d['expected_publications']=load[shard]
                require(d['nexus_wal_durable_watermark_records']==load[shard], 'Unexpected durable event count during publish phase')
                delta[shard]=d
            result={'status':'PASS','binary_sha256':sha(args.binary),'shards':args.shards,'topics':topics,'workers':args.workers,
                    'payload_bytes_json':args.payload_bytes,'audit':True,'segment_bytes':args.segment_bytes,'group_max_bytes':2097152,
                    'group_max_batch':32,'group_wait_us':args.group_wait_us,'publish':latency(samples,elapsed,retries),
                    'broker_cpu_seconds_publish':final['cpu_seconds']-initial['cpu_seconds'],'broker_rss_KiB_after_publish':final['VmRSS_KiB'],
                    'broker_hwm_KiB_through_publish':final['VmHWM_KiB'],'publish_wal_delta_by_shard':delta,
                    'disk_at_publish_barrier':disk,'before_publish_metrics':before,'after_publish_metrics':after,
                    'host':{'platform':platform.platform(),'logical_cpus':os.cpu_count()},'verification':'all offsets, all topic counts, one duplicate per producer, full frame CRC and exact watermark match'}
            if args.consume:
                # Independent queue and stream phases, one consumer per topic.
                def consume_topic(topic,mode):
                    times=[]; retry_count=0
                    with Client(port,env) as client:
                        if mode=='queue':
                            for i in range(expected[topic]):
                                started=time.perf_counter_ns()
                                row,_,r=client.cmd('poll','CONSUME',retry=True,topic=topic,subscription='q'); retry_count+=r
                                msg=row['message']; require(msg['offset']==i and msg['payload']==payload,'Queue replay mismatch')
                                _,_,r=client.cmd('ack','CONSUME',retry=True,topic=topic,subscription='q',offset=i,receipt=row['receipt']); retry_count+=r
                                times.append((time.perf_counter_ns()-started)/1e6)
                        else:
                            cursor=0
                            while cursor<expected[topic]:
                                started=time.perf_counter_ns()
                                row,_,r=client.cmd('fetch','CONSUME',retry=True,topic=topic,subscription='s',limit=50); retry_count+=r
                                n=row['next']; msgs=row['messages']
                                require(n>cursor and len(msgs)==n-cursor and all(m['offset']==i and m['payload']==payload for i,m in enumerate(msgs,cursor)), 'Stream replay mismatch')
                                _,_,r=client.cmd('commit','CONSUME',retry=True,topic=topic,subscription='s',expected=cursor,next=n); retry_count+=r
                                times.append(((time.perf_counter_ns()-started)/1e6,n-cursor)); cursor=n
                    return times,retry_count
                for mode in ('queue','stream'):
                    started=time.perf_counter()
                    with ThreadPoolExecutor(max_workers=len(topics)) as pool:
                        rows=list(pool.map(lambda t:consume_topic(t,mode),topics))
                    seconds=time.perf_counter()-started
                    retry_count=sum(r for _,r in rows)
                    if mode=='queue': result['queue_poll_ack']=latency([v for ts,_ in rows for v in ts],seconds,retry_count)
                    else:
                        batches=[v for ts,_ in rows for v in ts]
                        require(sum(n for _,n in batches)==args.messages,'Stream count mismatch')
                        result['stream_fetch_commit']={'batch_latency':latency([ms for ms,_ in batches],seconds,retry_count),'messages':args.messages,'messages_per_second':args.messages/seconds}
                overview,_,_=admin.cmd('overview','VIEW')
                require(all(r['lag']==0 for r in overview['subscriptions']),'Nonzero final lag')
                result['final_disk']=verify_disk(root,args.shards,metrics(admin,args.shards))
            return result

def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--binary',type=Path,default=ROOT/'target/release/splavmq')
    p.add_argument('--shards',type=int,choices=[1,2,4,8,16],default=4)
    p.add_argument('--topics',type=int,choices=[1,16],default=16)
    p.add_argument('--workers',type=int,choices=[16,32,64],default=16)
    p.add_argument('--messages',type=int,default=16000)
    p.add_argument('--payload-bytes',type=int,default=1024)
    p.add_argument('--segment-bytes',type=int,default=67108864)
    p.add_argument('--data-root',type=Path)
    p.add_argument('--group-wait-us',type=int,choices=range(0,2001),default=0,metavar='0..2000')
    p.add_argument('--consume',action='store_true')
    p.add_argument('--output',type=Path,required=True)
    args=p.parse_args(); args.binary=args.binary.resolve()
    require(args.binary.is_file() and 1<=args.messages<=100000 and 2<=args.payload_bytes<=65536,'Invalid benchmark parameters')
    require(not args.output.exists(),'Output already exists; use a fresh path')
    require(args.data_root is None or args.data_root.is_dir(),'Data root must exist')
    print(f'Running {args.shards} shards, {args.topics} topics, {args.workers} producers, {args.messages} messages',flush=True)
    result=run(args)
    args.output.parent.mkdir(parents=True,exist_ok=True)
    with args.output.open('x') as f: json.dump(result,f,indent=2,sort_keys=True); f.write('\n')
    print(json.dumps({k:result[k] for k in ('shards','workers','publish','broker_cpu_seconds_publish','broker_rss_KiB_after_publish')},indent=2))
    if args.consume: print(json.dumps({k:result[k] for k in ('queue_poll_ack','stream_fetch_commit')},indent=2))
    print('PASS: SHARDED BENCHMARK',args.output)

if __name__=='__main__': main()
