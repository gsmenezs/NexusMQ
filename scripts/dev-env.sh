#!/usr/bin/env bash
# Use: source scripts/dev-env.sh
# Gera tokens efêmeros para esta sessão; não imprime tokens.
for name in ADMIN PUBLISH CONSUME VIEW AUDIT METRICS; do
  var="NEXUS_${name}_TOKEN"
  if [[ -z "${!var:-}" ]]; then
    export "$var=$(openssl rand -hex 32)"
  fi
done
export NEXUS_AUDIT=true
export NEXUS_BIND=127.0.0.1:8080
