#!/usr/bin/env python3
"""Check the current environment and metric namespace on a fresh broker."""
from splavbench_sharded_common import ROOT, Client, broker, metrics, require, sha, verify_disk, workspace


def main():
    binary = ROOT / 'target/release/splavmq'
    print('Candidate SHA256:', sha(binary))
    with workspace() as root:
        with broker(root, binary, 4, 65536, 131072, 1000) as (_, port, env):
            with Client(port, env) as client:
                client.cmd('create_topic', topic='identity-check')
                client.cmd('create_subscription', topic='identity-check', subscription='stream', mode='stream')
                client.cmd('publish', role='PUBLISH', topic='identity-check', idempotency_key='one', payload={'value': 1})
                overview, _, _ = client.cmd('overview', role='VIEW')
                require(overview['shard_count'] == 4, 'Shard setting not applied')
                raw, _, _ = client.cmd(None, role='METRICS')
                families = set()
                for line in raw.splitlines():
                    if line.startswith(('# TYPE ', '# HELP ')):
                        families.add(line.split()[2])
                    elif line and not line.startswith('#'):
                        families.add(line.split('{',1)[0].split()[0])
                require(families and all(x.startswith('splav_') for x in families), 'Unexpected metric namespace')
                require('splav_shards_configured' in families, 'Missing topology metric')
                require('splav_subscription_pending_messages' in families, 'Missing subscription metric')
                snapshot = metrics(client, 4)
                require(all(x['splav_group_target_bytes']==131072 for x in snapshot.values()), 'Group byte setting not applied')
                verify_disk(root, 4, snapshot)
                print(f'PASS: current configuration, {len(families)} metric families and exact disk watermarks')
    print('PASS: SPLAVMQ IDENTITY CONTRACT')

if __name__ == '__main__':
    main()
