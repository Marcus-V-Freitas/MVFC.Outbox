# PostgreSQL load results / Resultados de carga PostgreSQL

[English documentation](../../README.md) | [Documentação em português](../../README.pt-BR.md)

## Final run — 2026-12-01 23:55 UTC

[Environment and source fingerprint](20261201-235510/environment.json). Windows host, .NET 11.0.0, 20 logical processors visible to the process; PostgreSQL 18.3 and Pub/Sub emulator in local Docker. Three trials of 1,000 messages for each replica count; four slots per process. All processes share the database and topic. The table shows the range across trials, not a confidence interval.

| Replicas / Réplicas | Total slots | Confirmed messages/s | Created-to-processed p99 (ms) | Optimistic conflicts per trial |
|---|---:|---:|---:|---:|
| 1 | 4 | 139.82–149.40 | 7,127.80–9,278.93 | 199–247 |
| 2 | 8 | 142.73–165.08 | 6,492.41–7,568.33 | 790–838 |
| 4 | 16 | 158.58–162.35 | 6,540.22–6,765.40 | 1,927–1,967 |

All nine trials confirmed their 1,000 rows, and the sum of per-worker processed counters matched the row count in each trial. No retries, lost leases, persisted failure attempts or database deadlocks were observed. These checks do not establish absence of broker duplicates or successful subscriber processing.

Only four monitoring samples across the nine trials observed any session waiting on a database lock. EF optimistic conflicts were much more frequent, including conflicts among the four slots of a single replica. Sampling locks alone would therefore miss much of the observed competition for message ownership.

The small throughput increase does **not** demonstrate linear scaling. This short fixed-backlog experiment includes worker startup and runs all replicas and containers on one host. JIT, caches, shared CPU, monitoring overhead and acquisition conflicts can affect it; no single cause of the throughput limit has been isolated. It does not measure steady-state production capacity or managed Pub/Sub performance.

Todas as nove rodadas confirmaram suas mil mensagens. A soma dos contadores de processamento por worker correspondeu à quantidade de registros de cada rodada. Não foram observados retries, perdas de lease, tentativas persistidas com falha ou deadlocks. Essas verificações não comprovam ausência de duplicatas no broker ou processamento pelo assinante.

O ganho de vazão foi pequeno e os conflitos otimistas cresceram com o número de réplicas. Isso **não** comprova escalabilidade linear nem identifica sozinho o gargalo. O teste inclui inicialização dos workers, usa backlog curto e compartilha máquina, CPU e infraestrutura local. A medição não representa capacidade sustentada em produção ou desempenho do Pub/Sub gerenciado.

### Raw trials / Rodadas completas

| Replicas | Trial 1 | Trial 2 | Trial 3 |
|---|---|---|---|
| 1 | [JSON](20261201-235510/replicas-1-trial-1.json) | [JSON](20261201-235510/replicas-1-trial-2.json) | [JSON](20261201-235510/replicas-1-trial-3.json) |
| 2 | [JSON](20261201-235510/replicas-2-trial-1.json) | [JSON](20261201-235510/replicas-2-trial-2.json) | [JSON](20261201-235510/replicas-2-trial-3.json) |
| 4 | [JSON](20261201-235510/replicas-4-trial-1.json) | [JSON](20261201-235510/replicas-4-trial-2.json) | [JSON](20261201-235510/replicas-4-trial-3.json) |

## Preliminary validation run

The directory `20261201-235157` records an earlier nine-trial validation of the process harness. It predates the EF optimistic-conflict counter and source fingerprint. Keep it separate from the final dataset; missing conflict counts do not mean zero conflicts.

O diretório `20261201-235157` registra a validação inicial do cenário. Não contém o contador de conflitos otimistas nem o hash dos fontes. A ausência dessa métrica não significa ausência de conflitos; não misture essa execução com a rodada final.
