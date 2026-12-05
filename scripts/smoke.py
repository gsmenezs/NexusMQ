#!/usr/bin/env python3
"""Run against a fresh local alpha instance, with dev-env.sh sourced."""
import json, os, urllib.request, urllib.error, time
URL='http://127.0.0.1:8080/v1/command'
def cmd(role, op, http_status=200, **args):
    req=urllib.request.Request(URL, data=json.dumps(dict(op=op,**args)).encode(), headers={'Content-Type':'application/json','Authorization':'Bearer '+os.environ['NEXUS_'+role+'_TOKEN']})
    try:
        with urllib.request.urlopen(req, timeout=10) as res: status,body=res.status,json.load(res)
    except urllib.error.HTTPError as e: status,body=e.code,json.load(e)
    assert status==http_status,(op,status,body)
    return body
T='pagamentos'
cmd('ADMIN','create_topic',topic=T)
for s,m in [('financeiro','queue'),('auditoria','stream')]:
    cmd('ADMIN','create_subscription',topic=T,subscription=s,mode=m,max_attempts=2,retry_ms=100,lease_ms=30000)
a=cmd('PUBLISH','publish',topic=T,idempotency_key='payment-1',payload={'value':1500})
b=cmd('PUBLISH','publish',topic=T,idempotency_key='payment-1',payload={'value':1500})
assert a['id']==b['id'] and b['duplicate']
cmd('PUBLISH','publish',http_status=409,topic=T,idempotency_key='payment-1',payload={'value':1501})
for i in range(2):
    d=cmd('CONSUME','poll',topic=T,subscription='financeiro')
    assert d['attempt']==i+1
    cmd('CONSUME','nack',topic=T,subscription='financeiro',offset=d['message']['offset'],receipt=d['receipt'])
    time.sleep(.15)
s=cmd('VIEW','overview');assert any(x['dlq']==1 for x in s['subscriptions'])
cmd('ADMIN','redrive',topic=T,subscription='financeiro',offset=0)
d=cmd('CONSUME','poll',topic=T,subscription='financeiro')
cmd('CONSUME','ack',topic=T,subscription='financeiro',offset=0,receipt=d['receipt'])
d=cmd('CONSUME','fetch',topic=T,subscription='auditoria');assert len(d['messages'])==1
cmd('CONSUME','commit',topic=T,subscription='auditoria',expected=0,next=1)
# 'expected' is an API field too; use raw request for offset-reset authorization.
req=urllib.request.Request(URL,data=json.dumps({'op':'reset_offset','topic':T,'subscription':'auditoria','expected':1,'next':0}).encode(),headers={'Content-Type':'application/json','Authorization':'Bearer '+os.environ['NEXUS_VIEW_TOKEN']})
try:
    urllib.request.urlopen(req,timeout=10);raise AssertionError('viewer may reset offset')
except urllib.error.HTTPError as e: assert e.code==403
assert cmd('AUDIT','audit')['events']
req=urllib.request.Request('http://127.0.0.1:8080/metrics',headers={'Authorization':'Bearer '+os.environ['NEXUS_METRICS_TOKEN']})
with urllib.request.urlopen(req,timeout=10) as res: assert b'nexus_subscription_pending_messages' in res.read()
print('Smoke test: OK')
