# SplavMQ • 0.1.0-alpha.1

> **SplavMQ (formerly NexusMQ)** — experimental local broker. The current executable is `target/release/splavmq`. Existing `NEXUS_*` environment variables, `nexus_*` Prometheus metrics, script filenames and on-disk identifiers remain compatible. The source tree and remote retain their existing names until the repository rename is approved. See [the identity transition](docs/REBRANDING.md).

Primeiro código-fonte do projeto. **Protótipo local, não compilado neste ambiente, não homologado e proibido para produção.** Rust é a linguagem definitiva proposta para o core. O serviço usa HTTP somente em loopback; não é ainda o protocolo nativo definitivo. Não há Raft, TLS, federação, Kafka/AMQP nem suporte real a z/OS nesta versão. O rótulo de plataforma nos exemplos é cadastral.

## Pré-requisitos e execução local (Linux/WSL)

Instale Rust estável por https://rustup.rs/ e OpenSSL, Python 3. Em uma máquina de desenvolvimento, com acesso a crates.io:

```bash
cd nexusmq
source scripts/dev-env.sh
cargo test --all-targets
cargo run
```

Em outro terminal, use os mesmos tokens de desenvolvimento (por exemplo, inicie o broker em background a partir do mesmo shell antes de chamar o smoke test):

```bash
# Com o broker iniciado e os tokens exportados no mesmo ambiente:
python3 scripts/smoke.py
```

O smoke test exige um diretório de dados novo. Não execute sobre dados reais. Para acessar a console: http://127.0.0.1:8080/ ; use o token `NEXUS_VIEW_TOKEN` para visão operacional, ou `NEXUS_AUDIT_TOKEN` para auditoria. A sessão fica em memória da página, não em localStorage. Não copie tokens para tickets ou logs. Para desenvolvimento em um único shell: `cargo run &`, aguarde a porta estar aberta, depois execute o smoke test. `NEXUS_DATA` seleciona o diretório de dados (padrão `data/`). Não compartilhe um WAL entre processos; há lock exclusivo.

## APIs

`POST /v1/command` recebe JSON com `op`, autenticado por `Authorization: Bearer ...`. `GET /metrics` exige papel metrics ou admin.

```bash
curl -fsS http://127.0.0.1:8080/v1/command \
  -H "Authorization: Bearer $NEXUS_ADMIN_TOKEN" -H 'Content-Type: application/json' \
  -d '{"op":"create_topic","topic":"pagamentos"}'
```

| Operação | Campos adicionais |
|---|---|
| create_topic | topic |
| create_subscription | topic, subscription, mode (`queue`/`stream`), max_attempts, lease_ms, retry_ms |
| publish | topic, idempotency_key, payload JSON |
| poll | topic, subscription; resposta com message, receipt, attempt e prazo de lease |
| ack / nack | topic, subscription, offset, receipt |
| fetch | topic, subscription, limit (1–50); sem commit automático |
| commit / reset_offset | topic, subscription, expected (cursor atual), next |
| redrive | topic, subscription, offset (DLQ) |
| overview | nenhum |
| audit | limit (1–1000) |

O mesmo tópico alimenta assinaturas queue e stream, sem duplicar payloads por assinatura. As assinaturas começam no offset zero. A chave de deduplicação tem escopo por tópico e duração de todo o log local; mesma chave e conteúdo retorna identidade anterior; conteúdo diferente retorna 409. A configuração de identidade usa nomes de variáveis de ambiente, não tokens armazenados no JSON. A autorização do alpha é por papel e tópico, não por assinatura. Admin é amplo neste protótipo; segregação fina de administração, payload e auditoria será necessária antes de produção.

Retry tem backoff exponencial e DLQ lógica por assinatura. Expiração de lease é processada ao chamar poll, não por scheduler de fundo; uma chamada pode retornar `maintenance:true` sem mensagem. Redrive preserva a mensagem e reinicia as tentativas. ACK/NACK verificam proprietário, receipt e prazo. O modo stream usa compare-and-set no cursor, mas **não** implementa coordenação de consumer group ou fencing de stream. Commit pode avançar posições; reset administrativo pode retroceder. O relógio usado é de parede, sem proteção contra saltos.

WAL local: frame de tamanho + CRC32 + JSON, sync_all antes de responder, replay no reinício, truncamento de cauda incompleta; falha de checksum interrompe recuperação. WAL não é backup, replicação ou garantia contra perda física de disco. Não há compactação, paginação, retenção nem proteção suficiente contra esgotamento de memória/disco. O alpha serializa operações em um mutex, não representa arquitetura final de performance. Auditoria opcional no WAL (NEXUS_AUDIT=true/false), sem payload, tokens ou cabeçalhos; IP do socket observado, não IP original atrás de proxy. Só comandos JSON válidos chegam à auditoria; autenticação inválida no endpoint de métricas, rejeições HTTP e falhas de parser não são auditadas ainda. Dados de auditoria ainda não são imutáveis externamente nem sujeitos a política de retenção. Contadores de aplicação são históricos, não lista de sessões ativas.

## Observabilidade

`config/prometheus.yml` e `config/otel-collector.yml` demonstram coleta a partir da mesma fonte `/metrics`. O segundo usa receiver Prometheus do Collector Contrib e exportação OTLP. Configure os tokens via arquivo protegido, endpoint do backend e TLS. Ambos são exemplos não executados aqui. Métricas de mensagens pendentes incluem retry/inflight; DLQ é separada. Labels de principal/tópico são limitados por cadastro, ainda exigem orçamento de cardinalidade para escala. Não há tracing distribuído OTLP nativo no alpha.

## Verificação e segurança

A suíte Rust e o smoke test foram escritos, mas não executados contra a engine: Rust/cargo e acesso a crates.io não estavam disponíveis. Somente a sintaxe JS, Python, shell e JSON foi verificada. `Cargo.lock` não foi gerado; CI inicial não é um gate de release. Antes de publicar imagens oficiais: compilar, corrigir warnings, gerar lockfile, executar testes e auditorias, fixar dependências e actions, analisar vulnerabilidades por arquitetura, gerar SBOM e assinar imagens. Nenhuma afirmação de zero CVEs, desempenho ou HA é feita.

Consulte `docs/RFC-0001.md` para o contrato de arquitetura e `docs/ROADMAP.md` para a sequência de entregas. Nome, licença comercial e dependências finais ainda sujeitos à decisão.

## Alpha.2.1 - Opportunistic Group Commit

The SplavMQ storage engine now supports opportunistic
group commit with durable synchronization before
acknowledgement.

In the reference WSL2 benchmark with 16 concurrent
producers, publish throughput increased from 856.79
to 4072.79 messages per second, while p99 publish
latency decreased from 22.78 ms to 6.72 ms.

These are experimental single-node benchmark results,
not production performance guarantees.

- [Alpha.2.1 release notes](docs/releases/alpha.2.1.md)
- [Group Commit RFC](docs/RFC-0003-group-commit.md)
- [Benchmark reports](benchmarks/alpha.2.1/)
- [Development roadmap](docs/ROADMAP.md)

## Alpha.2.2 - Indexed Queue Engine

The indexed queue engine replaces repetitive linear
message scans with an offset frontier and sparse
deadline tree.

In a comparative 10,000-message benchmark, broker
CPU time decreased by 32.20%, while queue throughput
increased by 9.41%.

These are experimental measurements, not production
performance guarantees.

- [Release notes](docs/releases/alpha.2.2.md)
- [Indexed Queue RFC](docs/RFC-0006-indexed-queue.md)
- [Benchmark reports](benchmarks/alpha.2.2/)

## Alpha.2.3 - Binary Segmented Log

SplavMQ introduces versioned binary storage, configurable
segments, automatic rotation, integrity verification,
legacy WAL migration and multi-segment crash recovery.

Experimental validation includes:

- 100000 messages per topic.
- 104 segments in a forced rotation benchmark.
- 16 passing unit tests.
- Five passing multi-segment recovery tests.
- Cross-version WAL migration.
- No additional Rust dependencies.

In a comparative 10000-message benchmark:

- Publish throughput increased by 6.62%.
- Queue throughput increased by 6.99%.
- Broker CPU time decreased by 11.11%.
- WAL storage size increased by 10.39%.

These are individual experimental measurements,
not production performance guarantees.

- [Release notes](docs/releases/alpha.2.3.md)
- [Storage RFC](docs/RFC-0003-binary-segmented-log.md)
- [Benchmark reports](benchmarks/alpha.2.3/)

## Alpha.2.4 - Compact WAL, Byte-Aware Batching & Commit Watermarks

The Nexus Adaptive Log Engine (Splav Engine) introduces:

- Compact Binary V2 event encoding with variable-length integers and field dictionaries.
- Byte-aware group commit with an experimental default target of 2 MiB.
- Explicit append and durable commit watermarks.
- Fail-closed behavior on persistence and accounting failures.
- Backward-compatible WAL recovery and supported storage upgrades.
- Extended Prometheus metrics and recovery validation.
- Publish-only ABBA benchmarking.

### Validation highlights

- 40.28% WAL footprint reduction with 100,000 messages compared with Alpha.2.3.
- Four cross-version recovery paths validated.
- Five dedicated watermark crash recovery tests passed.
- Exact frame-byte accounting across segment rotations.
- Integrated 100,000-message workload passed.
- No new Rust dependencies.

Performance remains sensitive to storage synchronization latency.
No causal throughput improvement or production latency SLO is claimed.

This development preview remains a single-node broker.
Production HA and distributed consensus are not yet implemented.

### References

- [Release notes](docs/releases/alpha.2.4.md)
- [Compact Event Codec](docs/RFC-0003-compact-event-codec.md)
- [Byte-Aware Batching](docs/RFC-0003-byte-aware-batching.md)
- [Commit Watermarks](docs/RFC-0003-commit-watermarks.md)
- [Benchmark reports](benchmarks/alpha.2.4/)
