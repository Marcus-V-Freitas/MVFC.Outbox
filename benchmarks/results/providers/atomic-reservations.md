# Reservas por provider: implementação e comparação

[English summary](#english-summary) | [Baseline](README.md) | [Resumo JSON](atomic-reservations.json)

## Condições da comparação

Medições locais em 2026-12-02, com .NET 11, PostgreSQL 18.3, MySQL 8.0, MongoDB 8.0 e Pub/Sub emulator. Cada célula contém três rodadas de 1.000 mensagens, com 1/2/4 processos e quatro slots por processo. O relógio inclui inicialização do worker, polling e confirmação; exclui containers e preparação do backlog. A captura de planos ficou desativada nas 36 rodadas comparativas e foi executada separadamente.

A coluna anterior usa o baseline publicado no mesmo dia. A coluna atual usa a revisão final dos providers, com o mesmo fingerprint nos quatro ambientes:

`52F1F4A5CDE78996B753FCDC39B6A7D9C0C327F75B12CCBFA17947B460D7C050`

São execuções sequenciais em um único host, sem normalização de durabilidade entre bancos ou isolamento de CPU/I/O. Os números mostram o resultado observado neste ambiente; não estimam capacidade de produção nem isolam o efeito de cada alteração individual.

## Vazão confirmada

Vazão combinada = 3.000 mensagens divididas pela soma do tempo das três rodadas. Não é uma média dos percentis nem uma estimativa de entrega ao consumidor.

| Provider | Réplicas | Antes (msg/s) | Depois (msg/s) | Variação | Faixa atual (msg/s) |
|---|---:|---:|---:|---:|---:|
| PostgreSQL | 1 | 150,40 | 296,64 | +97,23% | 285,45–307,95 |
| PostgreSQL | 2 | 163,52 | 430,72 | +163,40% | 416,91–438,50 |
| PostgreSQL | 4 | 158,34 | 473,54 | +199,06% | 456,50–483,87 |
| MySQL | 1 | 72,94 | 104,27 | +42,95% | 102,79–106,25 |
| MySQL | 2 | 73,46 | 127,39 | +73,41% | 125,30–128,45 |
| MySQL | 4 | 72,42 | 159,39 | +120,10% | 156,87–164,63 |
| MongoDB Driver | 1 | 175,43 | 232,26 | +32,39% | 217,32–243,47 |
| MongoDB Driver | 2 | 149,08 | 379,21 | +154,36% | 370,11–384,69 |
| MongoDB Driver | 4 | 67,78 | 378,01 | +457,70% | 353,52–399,02 |
| MongoDB EF Core | 1 | 76,81 | 150,44 | +95,87% | 135,18–175,60 |
| MongoDB EF Core | 2 | 74,61 | 315,20 | +322,46% | 298,64–329,73 |
| MongoDB EF Core | 4 | 77,22 | 284,23 | +268,07% | 277,74–287,73 |

## Trabalho no banco com quatro réplicas

O trabalho de aquisição soma as durações das chamadas concorrentes, incluindo tentativas vazias, e divide por mensagens confirmadas. Não representa latência de uma chamada nem tempo decorrido. Eventos de comandos incluem manutenção e polling; não equivalem a mensagens distintas.

| Provider | Aquisição antes → depois (ms/mensagem) | Comandos antes → depois (eventos/mensagem) | Eventos EF antes → depois |
|---|---:|---:|---:|
| PostgreSQL | 24,25 → 5,24 | 11,21 → 4,17 | 5890 → 0 |
| MySQL | 74,58 → 27,14 | 14,71 → 6,68 | 11167 → 0 |
| MongoDB Driver | 214,30 → 19,95 | 4,28 → 4,21 | 0 → 0 |
| MongoDB EF Core | 74,33 → 23,04 | 14,29 → 4,22 | 0 → 0 |

Zero eventos EF no Driver é esperado; o observador do MongoDB EF também não quantificava todos os conflitos. Esse contador não prova ausência de contenção ou de retries internos do servidor/driver. Eventos SQL do EF não incluem necessariamente os comandos de abertura e commit da transação executados pelo driver; a duração da aquisição inclui essa transação.

## O que mudou

- **PostgreSQL:** reserva e retorno em uma instrução com `SKIP LOCKED` e `UPDATE ... RETURNING`. As transições do worker usam atualizações condicionais por ID, token e lease válido. A leitura de reconciliação e a renovação anterior à confirmação continuam no protocolo. Modelos com filtros globais ou conversores próprios preservam a aquisição EF.
- **MySQL:** reserva em transação curta `READ COMMITTED`, com `SKIP LOCKED`, seguida da atualização dos leases e commit antes da entrega. A transação usa a estratégia de retry configurada no EF e recebe o token de cancelamento. Conclusão, renovação e falha não carregam entidades antes de atualizar. Filtros globais e conversores próprios preservam a aquisição EF.
- **MongoDB Driver:** mantém `FindOneAndUpdate` atômico e os mesmos filtros. Os índices começam pelas chaves completas de ordenação; `IsTerminal` fica depois delas. Não foi necessário introduzir comandos exclusivos do MongoDB 8, particionamento ou locks na aplicação.
- **MongoDB EF Core:** mantém o staging e o commit no contexto da aplicação. Com o mapeamento compartilhado, o worker usa as operações nativas e os índices corrigidos. Modelos com nomes, conversores, representações BSON, propriedades shadow ou filtros globais personalizados mantêm o adaptador EF; esse caso não recebe a otimização nativa medida aqui.

A primeira tentativa de índice Mongo ainda tinha `IsTerminal` como prefixo. O filtro existente é traduzido como diferente de `true`, incluindo campo ausente; portanto, esse prefixo não era uma igualdade. O plano continuava usando `SORT` e examinava 1.000 documentos para retornar um. A versão corrigida usa `LIMIT → FETCH → IXSCAN`, com `ix_outbox_ready` ou `ix_outbox_retry`, e examinou um documento nas capturas de backlog disponível. Isso confirma a mudança de seleção, sem garantir o mesmo custo para filas cheias de mensagens adiadas ou leases ativos.

## Validação e limites

- `dotnet cake`: 432 testes aprovados e 100% de linhas e branches nos oito pacotes. Build de .NET 10 e .NET 11 sem avisos. Cake, versões de dependências e filtros de cobertura permanecem inalterados.
- As 36 rodadas comparativas confirmaram 36.000 mensagens com contadores dos workers iguais ao backlog. Consulte o JSON para retries, leases perdidos, falhas persistidas e comandos Mongo com falha; falhas de comando são distintas de retries de mensagem.
- Os testes cobrem reserva de linhas disponíveis enquanto outra linha está bloqueada, isolamento de alterações pendentes da aplicação, mapeamentos SQL personalizados, compatibilidade de mapeamentos BSON, transação, recuperação de lease, reconciliação e retenção.
- A seleção mantém prioridade e antiguidade entre mensagens disponíveis. Execução concorrente não garante ordem global de conclusão. Nenhuma transação de reserva permanece aberta durante publicação ou handler.
- A escalabilidade continua não linear. Compare duas e quatro réplicas na tabela: mais processos podem dar pouco ganho ou até reduzir a vazão. Os custos residuais de storage, confirmação, broker, pools e recursos do host não foram isolados; não é possível atribuir o próximo limite a uma causa específica.
- Comandos Mongo com falha: 43 eventos no Driver e 50 no MongoDB EF. A instrumentação não capturou seus códigos de erro ou retries internos; não é possível classificar todas as ocorrências como write conflicts ou falhas de rede. Esses eventos não equivalem a mensagens perdidas ou tentativas persistidas com falha.
- Não houve chegada contínua, múltiplas máquinas, Pub/Sub gerenciado nem consumidor validando IDs duplicados. O benchmark comprova confirmação do outbox neste cenário, não entrega exatamente uma vez. p95/p99 no JSON incluem preparação e espera anteriores ao início do worker.

## Artefatos

| Provider | Ambiente e fingerprint | Nove rodadas |
|---|---|---|
| PostgreSQL | [Ambiente](../load/20261202-222804/environment.json) | [Resultados](../load/20261202-222804/) |
| MySQL | [Ambiente](../load/20261202-222847/environment.json) | [Resultados](../load/20261202-222847/) |
| MongoDB Driver | [Ambiente](../load/20261202-223014/environment.json) | [Resultados](../load/20261202-223014/) |
| MongoDB EF Core | [Ambiente](../load/20261202-223059/environment.json) | [Resultados](../load/20261202-223059/) |

Planos da tentativa rejeitada: [seleção com SORT](../load/20261202-215253/query-plan-1-1-ready.json).

Planos corrigidos, capturados separadamente: [mensagens novas](../load/20261202-223159/query-plan-4-1-ready.json) e [retries](../load/20261202-223159/query-plan-4-1-retry.json). A captura contém apenas mensagens prontas; não é um ensaio de backlog misto.

## English summary

All four providers improved in the measured fixed-backlog workload. PostgreSQL and MySQL now reserve distinct available rows and use conditional worker updates. MongoDB retains atomic acquisition with indexes that support the complete sort order. MongoDB EF preserves transactional staging and shares the native worker path for the standard BSON mapping.

The 36 comparison trials use the same final source fingerprint and disable query-plan capture. Separate MongoDB plans show the rejected index requiring a blocking sort over 1,000 documents and the corrected index returning one message after examining one document. The test pipeline passes 432 tests with 100% line and branch coverage across all eight library packages. Global filters and custom converters remain respected through EF-based acquisition. Results are local observations, not production capacity, linear scaling or exactly-once delivery guarantees.
