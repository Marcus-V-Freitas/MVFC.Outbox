# Provider load diagnosis / Diagnóstico de carga por provider

Este documento preserva o baseline anterior às otimizações. Consulte a [implementação e comparação posterior](atomic-reservations.md) para os providers atualizados e os planos de consulta MongoDB.

[Português](../../README.pt-BR.md) | [English](../../README.md) | [Métricas consolidadas / Consolidated metrics](summary.json)

## Objetivo e condições

Identificar por que aumentar réplicas não melhora proporcionalmente o escoamento do outbox, comparando **os quatro caminhos implementados**: PostgreSQL, MySQL, MongoDB Driver e MongoDB EF Core. A experiência não altera os providers da biblioteca.

Execução em **02/12/2026**, Windows, .NET 11.0.0, 20 processadores lógicos visíveis e containers Linux locais. Foram três rodadas de mil mensagens por combinação de provider e 1/2/4 processos independentes: **36 rodadas e 36.000 mensagens**. Cada processo teve quatro slots, polling de 20 ms, renovação de lease habilitada e o mesmo transporte Wolverine/Pub/Sub para um emulador. Cada mensagem continha um campo de 256 caracteres.

Imagens: PostgreSQL `18.3`, MySQL `8.0` e MongoDB `8.0`. MongoDB usou replica set com um nó. Configurações padrão de persistência, isolamento, journaling e durabilidade não foram equiparadas entre engines. Os providers foram executados sequencialmente em containers próprios; caches, JIT, escalonamento e I/O podem variar entre rodadas.

Todos os grupos registraram o mesmo fingerprint de fontes: `DB7E7EB37B8685383C1DE39FBBD130AAE6D499C465AA50EB4D8037DFAB9FB244`.

O cronômetro de vazão começa ao liberar os workers e inclui inicialização do host, processamento e confirmação, até o monitor observar o backlog completo. Não inclui preparação dos containers ou seeding. A latência `CreatedToProcessedMs` também inclui seeding e espera anterior à liberação dos workers; portanto, não é tempo de serviço por mensagem nem latência do assinante. Os hosts iniciaram em menos de 290 ms nesta execução, enquanto o backlog levou vários segundos para terminar. A inicialização não explica sozinha o resultado, mas aquecimento e primeira consulta ainda influenciam rodadas curtas.

## Resultados observados

Vazão consolidada = 3.000 mensagens divididas pela soma dos tempos das três rodadas de cada célula. Os valores não são capacidade sustentada de produção nem comparação de SLA dos bancos.

| Provider | 1 réplica, 4 slots | 2 réplicas, 8 slots | 4 réplicas, 16 slots |
|---|---:|---:|---:|
| PostgreSQL | 150,40 msg/s | 163,52 msg/s | 158,34 msg/s |
| MySQL | 72,94 msg/s | 73,46 msg/s | 72,42 msg/s |
| MongoDB Driver | 175,43 msg/s | 149,08 msg/s | 67,78 msg/s |
| MongoDB EF Core | 76,81 msg/s | 74,61 msg/s | 77,22 msg/s |

Não houve crescimento consistente com mais réplicas. MongoDB EF Core permaneceu aproximadamente estável; o Driver teve queda acentuada. Mais processos também aumentaram a concorrência total, de 4 para 16 slots.

| Provider e réplicas | Trabalho de aquisição por mensagem confirmada | Confirmação média | Entrega média | Eventos de comandos por mensagem |
|---|---:|---:|---:|---:|
| PostgreSQL, 1 | 6,29 ms | 8,53 ms | 2,53 ms | 7,43 |
| PostgreSQL, 4 | 24,25 ms | 10,43 ms | 3,27 ms | 11,21 |
| MySQL, 1 | 15,44 ms | 21,35 ms | 2,31 ms | 7,95 |
| MySQL, 4 | 74,58 ms | 26,91 ms | 3,09 ms | 14,71 |
| MongoDB Driver, 1 | 8,12 ms | 9,85 ms | 2,98 ms | 4,02 |
| MongoDB Driver, 4 | 214,30 ms | 12,39 ms | 4,25 ms | 4,28 |
| MongoDB EF Core, 1 | 16,26 ms | 19,21 ms | 3,23 ms | 7,70 |
| MongoDB EF Core, 4 | 74,33 ms | 19,24 ms | 4,02 ms | 14,29 |

**Como ler:** trabalho de aquisição soma todas as chamadas de claim, inclusive vazias ou sem reserva, e divide pelas mensagens confirmadas. Não é latência de uma chamada nem tempo de relógio da rodada. Tempos se sobrepõem entre slots e há medições aninhadas: não some atividade, histograma e SQL como custos independentes. Eventos SQL e MongoDB têm limites diferentes e não representam a mesma quantidade de trabalho no servidor. Os eventos MongoDB também incluem autenticação inicial e manutenção.

O p99 de criação até processamento ficou entre 7,41–9,22 s no PostgreSQL com uma réplica e 6,42–6,90 s com quatro. No MySQL, entre 13,46–14,94 s e 13,68–14,81 s; no Driver MongoDB, entre 5,91–6,32 s e 13,92–15,67 s; no MongoDB EF Core, entre 13,86–14,79 s e 12,50–13,91 s. São faixas entre rodadas, não intervalos de confiança nem percentis agregados.

## Evidências por provider

### PostgreSQL

**Observado:** os eventos de exceção de concorrência do EF cresceram de 617 para 5.890, somando as três rodadas de uma e quatro réplicas. Os comandos por mensagem subiram de 7,43 para 11,21 e o trabalho de aquisição aumentou quase quatro vezes, enquanto a vazão ficou próxima da inicial.

**Explicação sustentada pelo código:** [a aquisição EF](../../../src/MVFC.Outbox.EntityFrameworkCore/EntityFrameworkOutboxPersistence.cs) consulta os candidatos ordenados e tenta salvá-los por versão. Slots e réplicas podem selecionar os mesmos candidatos. Tentativas rejeitadas consomem consultas e gravações sem reservar outra mensagem. A confirmação ainda faz leitura de reconciliação, renovação e conclusão; as duas últimas também consultam antes de salvar.

**Melhoria prioritária:** experimentar aquisição atômica específica para PostgreSQL, com seleção usando `FOR UPDATE SKIP LOCKED` e atualização com `RETURNING` dentro de uma operação/transação curta. Manter a ordem configurada na seleção e a validação do lease. A documentação trata `SKIP LOCKED` como adequado a consumidores de filas, com a ressalva de que registros bloqueados são pulados; a proposta precisa validar a política de ordenação concorrente. [PostgreSQL 18](https://www.postgresql.org/docs/18/sql-select.html#SQL-FOR-UPDATE-SHARE).

### MySQL

**Observado:** a vazão permaneceu em aproximadamente 73 msg/s. Os eventos de concorrência do EF cresceram de 1.409 para 11.167, e os comandos por mensagem de 7,95 para 14,71. Confirmação e aquisição custaram mais que a entrega neste ambiente. Houve amostras de espera por locks de linha InnoDB; isso não quantifica sozinho a causa do custo maior.

**Melhoria prioritária:** evitar a disputa por candidatos já selecionados por outros workers e reduzir consultas anteriores às atualizações condicionais. A aquisição pode ser testada com uma transação curta usando `SELECT … FOR UPDATE SKIP LOCKED`, seguida da reserva das linhas selecionadas. **Não copiar `UPDATE … RETURNING` do PostgreSQL para MySQL 8.0.** O mecanismo, as operações e os testes precisam respeitar o provider. [MySQL 8.0: locking reads](https://dev.mysql.com/doc/refman/8.0/en/innodb-locking-reads.html).

O contador de deadlocks consultado não retornou uma medida utilizável nesta execução e ficou nulo. Não interpretar esse resultado como zero deadlocks.

### MongoDB Driver

**Observado:** já há aquisição atômica por [FindOneAndUpdate](../../../src/MVFC.Outbox.MongoDB/MongoOutboxPersistence.cs), e a contagem de comandos por mensagem ficou próxima de quatro. Mesmo assim, a vazão caiu de 175,43 para 67,78 msg/s e o trabalho de aquisição subiu de 8,12 para 214,30 ms por mensagem confirmada.

Nas três rodadas com quatro réplicas, foram observados 3.670 comandos `findAndModify` concluídos, somando cerca de 638.328 ms de duração concorrente. Isso corresponde a aproximadamente 174 ms por comando e 212,78 ms por mensagem confirmada, acompanhando quase todo o trabalho de aquisição medido. **O ponto caro observado é a chamada de aquisição ordenada sob maior concorrência**, não a quantidade de comandos ou um conflito do EF.

Foram observados 31 comandos `findAndModify` com falha nas nove rodadas, sem tentativas com falha persistidas nas mensagens. O benchmark não capturou seus códigos de erro nem quantificou retries internos do servidor/driver; não é possível atribuir todas essas ocorrências a write conflicts, rede ou ao worker. Zero eventos de concorrência do EF no Driver é esperado e não demonstra ausência de contenção no MongoDB.

**Melhoria prioritária:** antes de trocar operações ou acrescentar índices, medir `explain("executionStats")` da seleção elegível e ordenada com backlog, chaves/documentos examinados, ordenação e write conflicts do servidor. Conferir o índice em relação a status, prioridade, datas, desempate por ID e filtro de lease. Também comparar a mesma concorrência total distribuída em réplicas, sem aumentar automaticamente de 4 para 16 slots. Não há evidência suficiente para prescrever um índice específico ou introduzir particionamento.

Renovação e conclusão nativas já são atualizações condicionais de um documento. Preservar esses filtros; duplicar o algoritmo SQL ou adicionar locks na aplicação não resolve o ponto medido. A atomicidade por documento com condição no filtro é suportada pelo MongoDB. [Atomicity and transactions](https://www.mongodb.com/docs/manual/core/write-operations-atomicity/).

### MongoDB EF Core

**Observado:** a vazão ficou próxima de 77 msg/s. Os comandos por mensagem cresceram de 7,70 para 14,29, e o trabalho de aquisição de 16,26 para 74,33 ms. Nas três rodadas com quatro réplicas foram observados 23.236 comandos `aggregate` e 19.551 comandos `update` dos workers. A confirmação permaneceu em cerca de 19,2 ms, acima da entrega.

O observador do EF não registrou eventos de concorrência nesse provider. Isso limita a quantificação de conflitos, não prova que não ocorram. O crescimento de leituras e atualizações é compatível com tentativas rejeitadas na aquisição compartilhada por versão; a resposta de cada atualização precisaria ser observada para contar rejeições exatamente. Nesta carga curta também não se deve atribuir o custo a transações adicionais: não foram registrados comandos `commitTransaction` dos workers.

**Melhoria prioritária:** reduzir consultas e gravações repetidas no caminho de execução, preservando a publicação transacional com o contexto da aplicação. Operações nativas condicionais para o worker são uma alternativa a comparar, mas **não uma melhoria comprovada**: o Driver também apresentou contenção e terminou abaixo do EF com quatro réplicas. Validar mapeamento BSON, versão, sessão, validade do lease e contrato de concorrência antes de compartilhar implementações.

Não desabilitar transações de `SaveChanges` como atalho de desempenho. O provider suporta gravação transacional e sua documentação alerta para inconsistência ao desabilitar essa proteção. [MongoDB EF Core: write data](https://www.mongodb.com/docs/entity-framework/current/interact-data/write-data/).

## Validação e limites

- As 36 rodadas confirmaram seus mil registros e a soma de confirmações por worker correspondeu ao backlog. Nenhuma rodada inválida foi aceita.
- Não foram observados retries de mensagem, perdas de lease ou tentativas persistidas com falha. Isso não exclui retries de infraestrutura, comandos ou do driver. Os comandos MongoDB com falha estão registrados separadamente.
- PostgreSQL reportou zero deadlocks. O MySQL não forneceu uma medida utilizável desse contador; MongoDB não teve amostragem equivalente implementada. Não apresentar os campos nulos como ausência de contenção.
- Eventos do EF podem representar mais de um diagnóstico para a mesma falha. O resumo usa `ObservedEfConcurrencyEvents` como contagem de eventos observados, não como quantidade de mensagens distintas em conflito. Não extrapolar esse contador para o Driver ou interpretar o zero do MongoDB EF Core como ausência de conflitos.
- A confirmação atesta o caminho de publicação reconhecida pelo transporte e persistência do resultado. Não houve consumidor verificando entrega final ou deduplicação de IDs no broker.
- Não houve teste de chegada contínua, múltiplas máquinas ou Pub/Sub gerenciado. Não foram isolados CPU, latência de storage, fsync, saturação de pools ou planos de consulta. O custo medido em uma etapa não identifica sozinho seu gargalo físico.

## Ordem recomendada para melhoria

1. **Relacionais:** aquisições específicas por banco e atualizações condicionais que evitem leituras repetidas, mantendo reconciliação, validade e posse do lease, versão e recuperação de resultado incerto. Validar linhas afetadas e falhas concorrentes antes de aceitar a mudança. `ExecuteUpdate` não aplica automaticamente controle de concorrência: as condições precisam ser explícitas. [EF Core](https://learn.microsoft.com/en-us/ef/core/saving/execute-insert-update-delete#concurrency-control-and-rows-affected).
2. **MongoDB Driver:** investigar o custo do `findAndModify` ordenado e a concorrência total antes de substituir a operação ou criar índices. É o ponto com maior degradação observada nesta matriz.
3. **MongoDB EF Core:** reduzir a repetição de operações no worker e comparar qualquer caminho nativo contra o EF atual com a mesma concorrência, preservando o contexto e a transação do produtor.
4. **Todos:** repetir o cenário após cada mudança com as mesmas condições e verificações. Ganho só deve ser aceito se também preservar os contratos de lease, cancelamento, confirmação e retenção. Não remover renovação, reconciliação ou durabilidade para produzir um número melhor.

Essas são propostas de correção e medições decisivas; **nenhuma otimização da biblioteca foi implementada nesta tarefa**. O projeto de carga compilou sem avisos. Foram executados benchmarks reais com os quatro providers; a suíte de testes/Cake e cobertura não foi reexecutada porque as alterações ficaram no benchmark e documentação.

## Artefatos completos

| Provider | Ambiente e fingerprint | Nove rodadas JSON |
|---|---|---|
| PostgreSQL | [Ambiente](../load/20261202-162129/environment.json) | [Resultados](../load/20261202-162129/) |
| MySQL | [Ambiente](../load/20261202-162300/environment.json) | [Resultados](../load/20261202-162300/) |
| MongoDB Driver | [Ambiente](../load/20261202-162528/environment.json) | [Resultados](../load/20261202-162528/) |
| MongoDB EF Core | [Ambiente](../load/20261202-162712/environment.json) | [Resultados](../load/20261202-162712/) |

O [resumo JSON](summary.json) contém todos os grupos, faixas de vazão e p95/p99 por rodada, tempos médios por etapa, eventos e validações. As faixas de percentis não são percentis combinados nem intervalos de confiança.

## English reading guide

The tables compare four real persistence-provider paths with the same local Pub/Sub emulator, workload and 1/2/4 independent worker processes. All 36 trials confirmed their 1,000 rows, with matching worker counters. Throughput is pooled across three trials per cell; acquisition work is summed across concurrent calls and divided by confirmed messages, not wall-clock latency.

PostgreSQL and MySQL showed flat scaling with increasing EF concurrency diagnostics and database command counts. MongoDB Driver used fewer commands but regressed sharply with more replicas: the sorted `findAndModify` acquisition dominated measured acquisition work. MongoDB EF Core stayed near 77 messages/s while aggregate and update command counts grew; its observer did not quantify concurrency failures. Missing diagnostic events do not prove absence of contention.

Recommended next changes are provider-specific: atomic acquisition and conditional updates for relational providers; execution-plan, index and server-contention investigation for native MongoDB; and fewer repeated worker operations for MongoDB EF Core, preserving transactional publication. A native path is a hypothesis to benchmark, not a proven improvement. Keep lease fencing, renewal, reconciliation, cancellation and durability intact. No library optimizations were implemented.

These are short fixed-backlog, startup-inclusive, single-host measurements with different database defaults. They do not establish managed Pub/Sub performance, cross-host scalability, subscriber correctness, absence of broker duplicates or sustained production capacity. Only PostgreSQL supplied a usable deadlock counter; null/unsupported fields for other providers must not be interpreted as zero.
