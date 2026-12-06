"""Test-only compatibility for preserved executables, keyed by binary SHA-256.
No server-side aliases. The optional protocol registry lives outside the checkout.
"""
import hashlib
import json
from pathlib import Path
import re

ROOT = Path(__file__).resolve().parent.parent
REGISTRY = ROOT.parent / 'build-baselines/legacy-protocols.json'


def registry():
    rows = json.loads(REGISTRY.read_text()) if REGISTRY.exists() else {}
    for digest, row in rows.items():
        if (not re.fullmatch(r'[0-9a-f]{64}', digest)
                or set(row) != {'env_prefix', 'metric_prefix'}
                or not re.fullmatch(r'[A-Z][A-Z0-9]*', row['env_prefix'])
                or not re.fullmatch(r'[a-z][a-z0-9]*', row['metric_prefix'])):
            raise RuntimeError('Invalid test protocol registry')
    return rows


def protocol(binary):
    digest = hashlib.sha256(Path(binary).read_bytes()).hexdigest()
    rows = registry()
    if digest in rows:
        return rows[digest]
    current = ROOT / 'target/release/splavmq'
    if current.is_file() and digest == hashlib.sha256(current.read_bytes()).hexdigest():
        return {'env_prefix': 'SPLAV', 'metric_prefix': 'splav'}
    raise RuntimeError('Unregistered test executable; register its SHA-256 and protocol before running it')


def broker_env(binary, env):
    # Refuse to start a test broker without explicit isolated configuration.
    for key in ('SPLAV_DATA', 'SPLAV_BIND', 'SPLAV_PRINCIPALS'):
        if not env.get(key):
            raise RuntimeError(f'Missing isolated test setting: {key}')
    row = protocol(binary)
    prefixes = {r['env_prefix'] + '_' for r in registry().values()} - {'SPLAV_'}
    result = {k:v for k,v in env.items() if not any(k.startswith(p) for p in prefixes)}
    prefix = row['env_prefix'] + '_'
    if prefix != 'SPLAV_':
        # Keep current token variables: the explicit principals JSON names them.
        result.update({prefix+k[len('SPLAV_'):]:v for k,v in result.items() if k.startswith('SPLAV_')})
    return result


def metric_prefix(binary):
    return protocol(binary)['metric_prefix'] + '_'
