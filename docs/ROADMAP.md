# Roadmap de engenharia

| Fase | Entrega | Gate |
|---|---|---|
| 0 — alpha local | Código inicial desta entrega, WAL, filas e streams, idempotência, retry/DLQ, auditoria, console e métricas | Compilação, testes e smoke test em Linux/WSL; ainda pendente |
| 1 — core robusto | Formato binário, segmentos, índices, limites, scheduler, clocks, GC, testes de crash, dedup por sequência | Integridade e teste de recuperação, nenhuma corrupção/perda no modelo local |
| 2 — HA local | Biblioteca Raft selecionada, multi-Raft, snapshots, metadata, fencing, placement zona/rack | RF3, perda de nó e zona, invariantes verificadas |
| 3 — segurança/telemetria | TLS/mTLS, ACL granular, isolamento canal, SSO, tracing, audit WORM, OTLP, console RBAC | Testes adversariais, zero findings conhecidos no release hardened |
| 4 — protocolos | Kafka, Connect, MM2, AMQP 0-9-1 e 1.0, depois MQTT/STOMP | Matriz por versão, testes contra clientes existentes |
| 5 — cloud e performance | Operator, KEDA, tiered storage, adaptive sharding, quota, CLL8 | Benchmark equivalente e testes prolongados |
| 6 — geo | Federation gateway, namespace, ownership, active-active/standby, witness | Fault injection multi-site e RPO/RTO por política |
| 7 — enterprise | z/OS bridges, XA, SDKs, schema registry, s390x/POWER, portabilidade e compliance | Certificação por plataforma e contrato |

Prioridade imediata: executar cargo test, ajustar compilação e lint, gerar lockfile, validar o contrato de WAL com testes de crash e corrupção. Não implementar cinco protocolos sobre um core sem invariantes de persistência verificadas. Segurança e testes acompanham todas as fases; a fase 3 amplia o protótipo para exposição real, não autoriza acesso remoto antes disso.

## Nexus Adaptive Log Engine (NALE)

| Milestone | Component |
|---|---|
| Alpha.2.1 | Opportunistic Group Commit |
| Alpha.2.2 | Indexed Queue Engine |
| Alpha.2.3 | Binary Segmented Log |
| Alpha.2.4 | Byte-Aware Batching and Commit Watermarks |
| Alpha.2.5 | Parallel Shard Engine |
| Alpha.2.6 | Batch Poll, Batch ACK and Prefetch |
| Alpha.2.7 | Checkpoints and Bounded Cache |
| Alpha.2.8 | Adaptive Compression |
| Alpha.3 | Multi-Raft and Durable Quorum Replication |

### Architectural invariants

- Never acknowledge an uncommitted durable operation.
- Never require a full segment before message delivery.
- Preserve message ordering within its ordering domain.
- Preserve idempotency across recovery.
- Protect messages referenced by pending deliveries.
- Bound memory consumption and apply backpressure.
- Expose operational metrics and durable audit events.
- Validate performance improvements through reproducible
  benchmarks.
- Never trade message integrity for benchmark results.
