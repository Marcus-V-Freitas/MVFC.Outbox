# Benchmarks de processamento

[English](README.md) | [Português (Brasil)](README.pt-BR.md)

Dois cenários medem custos diferentes: o **microbenchmark** mede o custo interno e as alocações da biblioteca; a **carga** usa bancos reais, emulador Pub/Sub e workers em processos separados.

## Resultados

As medições publicadas são anteriores à configuração 5.0.0. Elas não medem os novos padrões de concorrência, cálculo de lease ou recuperação da persistência; preserve o fingerprint ao comparar revisões.

A comparação mais recente confirmou **36.000 mensagens em 36 rodadas**, com PostgreSQL, MySQL, MongoDB Driver e MongoDB EF Core. Cada configuração teve três rodadas de mil mensagens, com 1, 2 ou 4 réplicas e quatro slots por processo.

Vazão agregada das três rodadas com **quatro réplicas**, em mensagens confirmadas por segundo:

| Provider | Antes | Depois |
|---|---:|---:|
| PostgreSQL | 158,34 | 473,54 |
| MySQL | 72,42 | 159,39 |
| MongoDB Driver | 67,78 | 378,01 |
| MongoDB EF Core | 77,22 | 284,23 |

Todos melhoraram em relação ao baseline. Ainda há limite de escala: de duas para quatro réplicas, o Driver ficou quase estável e MongoDB EF perdeu cerca de 9,8% de vazão. Não houve retries de mensagens, perda de leases ou tentativas com falha persistidas; houve eventos de falha em comandos MongoDB. Isso não significa ausência de contenção.

- **Dados atuais:** [JSON consolidado](results/providers/atomic-reservations.json) e [comparação detalhada, condições e planos MongoDB](results/providers/atomic-reservations.md). Os resultados medem o mapeamento padrão.
- **Baseline:** [diagnóstico dos quatro providers](results/providers/README.md) e [primeira carga PostgreSQL](results/load/README.md). São históricos, anteriores às otimizações.
- **Microbenchmark histórico:** [.NET 10](results/before/results/MVFC.Outbox.Benchmarks.DispatchBenchmarks-report-github.md) (`Dry`, uma medição) e [.NET 11](results/net11/results/MVFC.Outbox.Benchmarks.DispatchBenchmarks-report-github.md) (`ShortRun`, três aquecimentos e três medições). Anteriores à pipeline 4.0.0; arquivos preservados.
- **Microbenchmark da pipeline 4.0.0:** [.NET 11](results/v4-net11/results/MVFC.Outbox.Benchmarks.DispatchBenchmarks-report-github.md), executado em 01/12/2026 com `ShortRun` e `InProcessEmitToolchain`. Lotes de 10/100: 75,93/344,69 µs e 46,85/482,74 KB por lote. Apenas três medições, com intervalos de confiança amplos.

O microbenchmark usa persistência e transporte em memória. Inclui criação de mensagens, escopos, entrega e confirmação, sem banco ou rede. Jobs e revisões diferentes não permitem concluir qual runtime é mais rápido.

## Reproduzir a execução em .NET 11

Execute na raiz do repositório:

```shell
dotnet run --project benchmarks/MVFC.Outbox.Benchmarks/MVFC.Outbox.Benchmarks.csproj --configuration Release --framework net11.0 -- --filter '*' --job short --inProcess --artifacts benchmarks/results/v4-net11
```

O BenchmarkDotNet 0.15.8 não reconhece o SDK .NET 11 no validador externo (`GetRuntimeVersion not implemented for NotRecognized`). `--inProcess` evita esse validador. O comando não altera os resultados do .NET 10.

## Carga com bancos e réplicas concorrentes

Requisitos: SDK .NET 11, Docker com containers Linux, acesso às imagens e memória para banco, emulador e workers. Execute na raiz:

```powershell
$env:OUTBOX_LOAD_PROVIDER = "mongoef" # postgres (padrão), mysql, mongo, mongoef
dotnet run --project benchmarks/MVFC.Outbox.LoadBenchmarks/MVFC.Outbox.LoadBenchmarks.csproj --configuration Release -- 1000 3
```

Os argumentos são mensagens por rodada e repetições por quantidade de réplicas. O padrão acima gera nove rodadas: três com 1, 2 e 4 processos, compartilhando banco e tópico. Cada réplica tem quatro slots; a concorrência total cresce para 4/8/16.

O [cenário](MVFC.Outbox.LoadBenchmarks/Program.cs) usa o worker da biblioteca e Wolverine/Pub/Sub. Cada execução cria banco e emulador temporários; limpa apenas os dados temporários e encerra processos e containers ao sair. Ctrl+C cancela. Limites: dois minutos por rodada e 15 minutos por execução.

| Configuração | Valor |
|---|---|
| Imagens de banco | `postgres:18.3`, `mysql:8.0`, `mongo:8.0`; MongoDB em replica set de um nó. |
| Carga | Backlog fixo, sem novas entradas; campo de conteúdo com 256 caracteres. |
| Worker | Quatro slots por processo, `BatchSize = 100`, polling de 20 ms. Cada slot reserva uma mensagem por vez. |
| Arquivos | `results/load/<data UTC>/`: ambiente, hash dos fontes e JSON por rodada. |

Os providers usam a mesma carga e configuração do worker. Os padrões de durabilidade e isolamento dos bancos diferem; os resultados comparam os caminhos da biblioteca neste ambiente, sem estabelecer um ranking dos bancos.

| Métrica | Leitura |
|---|---|
| `ConfirmedPerSecond` | Confirmações divididas pelo tempo desde a liberação das réplicas até observar o backlog concluído. Inclui inicialização dos hosts e até um intervalo extra do monitor. |
| `CreatedToProcessedMs` | p50/p95/p99 entre criação e processamento: inclui preparação, espera antes dos workers, fila e entrega. Não mede latência do assinante. |
| `WorkerMetrics` | Processados, perdas de lease, retries e conflitos otimistas do EF por processo, inclusive na aquisição. |
| `SamplesWithLockWait` / `PeakWaitingSessions` | Sessões PostgreSQL ou esperas de linha InnoDB, amostradas a cada ~100 ms mais o tempo das consultas. Esperas curtas podem escapar. MongoDB não fornece esses campos. |
| `Deadlocks` | Variação do contador quando suportado; estatísticas podem atrasar. Nulo significa indisponível, não zero. |
| `PersistedFailureAttempts` | Soma das tentativas com falha gravadas, não do total de entregas. |

No cenário Pub/Sub, confirmar significa aceite do broker e gravação do resultado na Outbox. Não verifica consumo nem duplicatas no broker. A limpeza mantém os índices.

## Controles de diagnóstico

Estas variáveis afetam apenas o executável, sem mudar os padrões da biblioteca:

| Variável | Padrão | Uso |
|---|---|---|
| `OUTBOX_LOAD_CASE` | `default` | Nome do cenário no relatório. |
| `OUTBOX_LOAD_SLOTS` | `4` | Slots positivos por processo. Use `1` para comparar distribuições com a mesma concorrência total. |
| `OUTBOX_LOAD_TRANSPORT` | `pubsub` | `noop` remove a entrega externa; nesse controle, processado não comprova publicação. |
| `OUTBOX_LOAD_RENEWAL` | `true` | `false` mede o lease fixo. Não é recomendação para produção. |
| `OUTBOX_LOAD_EXPLAIN` | `false` | Salva planos MongoDB antes das rodadas. Use separado da comparação histórica. |

Os relatórios incluem `HostStartMs` e `Stages` (contagem, total, média, p95 e máximo em ms) para aquisição, execução, confirmação e comandos SQL. A aquisição inclui polling vazio ou malsucedido. Tempos concorrentes e aninhados se sobrepõem; não os some como tempo de relógio. SQL não inclui toda a materialização dos resultados; comandos MongoDB e SQL têm limites de medição diferentes.

`SaveConcurrencyFailures` e `OptimisticConflicts` podem contar a mesma disputa: não os some. O Driver nativo não gera eventos EF; zero nesses eventos não prova ausência de contenção. Falhas de comando e falhas de mensagem são contadores distintos.

Os controles preservam schema, provider, validação de lease e confirmação. Compare a mesma instrumentação: ela também tem custo.

## Limites de interpretação

- **Ambiente local:** processos na mesma máquina, banco no Docker e emulador. Não mede capacidade em nuvem nem reproduz latência, cotas, autenticação, durabilidade ou entrega do Pub/Sub gerenciado.
- **Rodadas curtas e sequenciais:** inicialização, JIT, caches, logs, monitor e I/O afetam a vazão. Baseline e otimizações não foram intercalados; os dados não isolam cada causa do ganho.
- **Escopo:** resultados valem para o provider e o mapeamento registrados. Não extrapole a carga histórica PostgreSQL para outros providers nem o mapeamento padrão para modelos personalizados.
- **Próxima medição:** homologação isolada, Pub/Sub gerenciado, payload real, entrada contínua e rede representativa. Medir p95/p99 no assinante, IDs duplicados, CPU/I/O, pool de conexões e limites de recursos.

## Cobertura e execução

Os dois projetos não geram pacotes, têm `ExcludeFromCodeCoverage` e ficam fora da solução e do Cake. Os filtros de cobertura e o Codecov também excluem `benchmarks`.
