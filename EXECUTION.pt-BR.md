# Execução, leases e encerramento

[English](EXECUTION.md) · [README principal](README.pt-BR.md)

Os quatro provedores implementam o contrato de execução obrigatório [IOutboxExecutionPersistence](src/MVFC.Outbox/Persistence/IOutboxExecutionPersistence.cs). Todo dispatcher utiliza uma janela deslizante limitada: cada slot acompanha execução, renovação e confirmação. Uma mensagem concluída permite iniciar outra sem esperar a mais lenta do lote. `BatchSize` limita admissões por chamada e `MaxDegreeOfParallelism` limita slots por dispatcher, não entre réplicas. Não há transação de banco aberta durante chamadas externas.

A configuração 5.0.0 separa opções básicas de `Advanced`. Sem override, o lease é calculado com mínimo de dois minutos e margens para execução, confirmação, relógio e heartbeat explícito. Overrides continuam sujeitos à validação. Confirmação e renovação usam janela de recuperação própria (250 ms até 2 s, exponencial com jitter de 50–100%); os atrasos de retry das mensagens não alteram essa recuperação. Veja a [migração](README.pt-BR.md#atualização-para-500).

Na versão 6.0.0, os campos do registro foram renomeados e `ClaimedAtUtc` registra a aquisição sem substituir token, validade do lease ou versão. O protocolo de execução permanece o mesmo. Aplique a [migração de dados](README.pt-BR.md#atualização-para-600) antes de atualizar os workers.

## Componentes internos

`OutboxWorker` mantém um ciclo por slot de execução e outro ciclo para manutenção. Cada slot chama `OutboxDispatcher`, que reserva apenas o trabalho que consegue iniciar. Uma chamada manual entra diretamente no mesmo dispatcher.

```mermaid
flowchart TB
    Worker[OutboxWorker] -->|Um ciclo por slot| Dispatcher[OutboxDispatcher]
    Manual[DispatchAsync manual] --> Dispatcher
    Worker -->|Manutenção independente| Cleanup[OutboxCleanup]
    Dispatcher -->|ClaimAsync em escopo novo| Persistence[IOutboxExecutionPersistence]
    Dispatcher --> Execution[OutboxExecution]
    Execution --> Processor[OutboxMessageProcessor]
    Processor --> Delivery[OutboxDelivery]
    Delivery -->|Destino de transporte| Transport[IOutboxTransport]
    Delivery -->|Destino de handler| Handlers[OutboxHandlerRegistry]
    Execution -. Enquanto a entrega está ativa .-> Renewal[OutboxLeaseRenewal]
    Renewal -->|Renovar ou reconciliar em novos escopos| Persistence
    Execution -->|Resultado da execução| Confirmation[OutboxConfirmation]
    Confirmation -->|Um escopo por tentativa de persistência| Persistence
    Cleanup -->|Apenas processadas com retenção vencida| Persistence
    Persistence --> Database[(Banco da Outbox)]
```

- `OutboxExecution` mantém o slot durante entrega, renovação e confirmação. Separa o token de execução do token de drenagem no encerramento.
- `OutboxMessageProcessor` aplica o timeout cooperativo e classifica falhas de execução. `OutboxDelivery` escolhe o transporte ou handler tipado e controla o escopo da entrega.
- `OutboxLeaseRenewal` mantém a aquisição vigente enquanto a entrega ocorre. A renovação termina antes de começar a confirmação; elas não gravam ao mesmo tempo na mesma aquisição.
- `OutboxConfirmation` grava o resultado e reconcilia respostas incertas da persistência. Cada tentativa usa um novo escopo e contexto.
- `ProcessingContext` reúne opções, relógio, política de retry, logger e fábrica de escopos. O estado mutável de cada mensagem fica nos objetos de execução e confirmação.

## Confirmação sem reexecutar a mensagem

O resultado da execução é produzido uma vez na aquisição atual. As tentativas de confirmação não chamam novamente o transporte ou o handler.

```mermaid
sequenceDiagram
    participant E as OutboxExecution
    participant C as OutboxConfirmation
    participant P as IOutboxExecutionPersistence
    E->>C: ConfirmAsync(resultado, tokenDeDrenagem)
    loop Até ConfirmationRetryAttempts enquanto inconclusivo
        Note over C,P: Novo escopo e ConfirmationTimeout para esta tentativa
        C->>P: ReadExecutionAsync(messageId)
        P-->>C: Estado persistido
        alt Resultado já gravado ou aquisição ausente/trocada/vencida
            C-->>E: Resultado confirmado ou LostLeases
        else Token atual e lease vigente
            opt EnableLeaseRenewal
                C->>P: RenewAsync(id, leaseToken)
                P-->>C: Resultado da renovação
            end
            opt Propriedade válida, incluindo renovação bem-sucedida quando habilitada
                C->>P: CompleteAsync ou FailAsync
                alt Escrita confirmada
                    P-->>C: Aplicada
                    C-->>E: Published ou Failed
                else Resposta false, exceção ou resposta perdida
                    C->>C: Esperar antes da próxima tentativa, se houver
                end
            end
        end
    end
    Note over E,C: Parar no resultado definitivo; tentativas esgotadas sem conclusão retornam LostLeases
```

Uma exceção na leitura, renovação ou gravação pode gerar outra tentativa de persistência. A próxima leitura pode identificar uma escrita cuja resposta se perdeu. Se a renovação retornar `false`, aquela tentativa não grava o resultado. Nenhum desses caminhos readquire ou executa a mensagem. A confirmação termina ao obter um resultado definitivo; se o limite terminar sem conclusão, retorna `LostLeases`.

O slot só é liberado depois que a execução iniciada e seus recursos terminam. No encerramento, um resultado definitivo ainda pode ser confirmado dentro de `ShutdownDrainTimeout`; uma execução cancelada e incerta fica para a recuperação normal do lease. Essas regras também valem com renovação desabilitada.

## Propriedade e relógios

Cada aquisição gera um GUID novo, inclusive quando o mesmo processo readquire uma mensagem (ABA). Renovação, conclusão e falha exigem o token vigente e lease não expirado. PostgreSQL e MySQL reservam com `SKIP LOCKED` e fazem atualizações condicionais; MongoDB usa atualizações atômicas por documento. Cada transição bem-sucedida incrementa `Version`. O adaptador EF genérico mantém a concorrência otimista para registros e mapeamentos personalizados. Renovação e confirmação são coordenadas dentro de cada aquisição, com contextos independentes, evitando que o heartbeat invalide a própria confirmação. Isso protege o registro da Outbox; impedir efeitos externos de um dono antigo depende de suporte do destino.

A tag `provider` das métricas contém o nome da implementação de persistência. As implementações específicas dos relacionais e do MongoDB EF mudam esse valor; ajuste dashboards que filtram pelo antigo nome EF compartilhado. Os nomes das métricas e o protocolo de execução continuam iguais.

Todos os provedores mantêm o contrato existente de UTC fornecido pelo chamador, sem SQL de horário do servidor ou migração de schema. Sincronize os hosts via NTP. `ClockSkewTolerance` aplica margem conservadora: reservar em `UTC agora - tolerância`; renovar e confirmar em `UTC agora + tolerância`. O padrão zero preserva timestamps anteriores e exige relógios sincronizados. Os testes exercitam deslocamentos de ±2 segundos com margem de 2 segundos. Não há proteção absoluta contra diferenças arbitrárias, saltos do relógio, suspensão prolongada do processo ou latência ilimitada de persistência. Os temporizadores usam `TimeProvider` injetado.

O intervalo de heartbeat padrão é um terço do lease. Com renovação habilitada, o intervalo deve ser positivo e a validação exige `intervalo + ConfirmationTimeout + 2 × ClockSkewTolerance < LeaseDuration`. Com renovação desabilitada, o intervalo de heartbeat é ignorado. O timeout de execução e a margem de confirmação ainda precisam caber no lease, e a regra `ConfirmationTimeout + 2 × ClockSkewTolerance < LeaseDuration` continua valendo. A tolerância de relógio não pode ser negativa. Provedores personalizados que processam mensagens precisam implementar `IOutboxExecutionPersistence`, com renovação atômica e leitura sem rastreamento em escopos independentes. Em `ProducerOnly`, apenas `IOutboxPersistence` é necessário. Desabilitar a renovação mantém a mesma pipeline, a recuperação da confirmação e a drenagem; a execução precisa caber no lease existente. Resolva o dispatcher pela DI com `AddOutbox`; a construção direta agora também exige `IServiceScopeFactory`.

## Resultado, confirmação e incerteza

Um sucesso retornado não vira cancelamento porque o token foi sinalizado depois. Cancelar uma operação ainda incompleta não prova ausência de efeito externo. `ExecutionTimeout` identifica timeout e `ExecutionStopped` identifica cancelamento da execução; o coordenador também distingue encerramento e perda de propriedade. Esses desfechos são incertos. O token de uma mensagem não cancela o host.

Falhas de confirmação repetem somente a persistência, até `ConfirmationRetryAttempts`, mantendo a aquisição. Cada tentativa tem `ConfirmationTimeout`, contexto novo e leitura da propriedade; quando habilitada, a renovação antecede a escrita. Se o commit ocorreu e a resposta se perdeu, a leitura reconcilia o estado. Para erros, também verifica tentativas, código e prazo de retentativa fixado para aquela transição. Propriedade ausente, alterada ou vencida impede escrita. Resultado inconclusivo fica sujeito à recuperação normal do lease. Sem adicionar um comprovante de transição ao schema, não se pode identificar genericamente toda intervenção administrativa concorrente; a recuperação não readquire nem executa o handler.

`RetryCount` conta falhas persistidas. Reserva, heartbeat e retry exclusivo de confirmação não incrementam o contador. Crash antes do handler, durante execução ou depois do efeito externo deixa a aquisição recuperável após expiração. Recuperações causadas apenas por crash podem se repetir indefinidamente: distinguir atomicamente essas fronteiras exigiria outro estado durável, fora desta entrega sem migração. Acompanhe falhas recorrentes e use o backoffice quando necessário.

A garantia continua **at least once**. Existe uma janela entre o efeito externo e sua confirmação persistida; use o ID estável da mensagem como chave de idempotência quando o destino permitir. Aceite do broker confirma publicação, não consumo. Perda do lease não interrompe fisicamente um handler antigo.

`FailureClassifier` é opcional e configurado em C#, não no appsettings:

```csharp
outbox.Options.FailureClassifier = exception => exception is InvalidDataException
    ? OutboxFailureKind.Permanent
    : OutboxFailureKind.Uncertain;
```

`null` preserva exceções de execução retentáveis. Falha permanente gera erro terminal; resultado incerto mantém retentativas conforme at least once. Falhas de reserva/limpeza usam backoff exponencial limitado com jitter, sem consumir tentativas de mensagens, voltando ao intervalo normal após ciclo saudável. A prioridade estrita é intencional: fluxo contínuo de alta prioridade pode postergar prioridades menores. A alternância entre novas mensagens e retries permanece.

Se o classificador lançar exceção, o evento `1005` registra essa exceção e o ID da mensagem, sem adicionar o payload. A classificação usa `Transient` como fallback e mantém o código do erro original da execução. O fluxo normal de confirmação ainda verifica a propriedade do lease e incrementa `RetryCount` apenas quando grava a falha. Os limites de tentativas e as regras de cancelamento continuam valendo; outra mensagem pode continuar sendo processada.

## Encerramento e limites

Ao encerrar, novas reservas param e a execução recebe cancelamento cooperativo. Resultados definitivos podem ser confirmados com outro token, limitado por `ShutdownDrainTimeout`. As reservas elegíveis continuam renovadas durante a drenagem. `OutboxWorker.StopAsync` limita a espera ao orçamento e ao token do chamador. Configure `HostOptions.ShutdownTimeout` e o grace period do orquestrador acima do orçamento de drenagem, cujo padrão é 20 segundos.

Um handler que ignora cancelamento mantém seu slot e seus escopos até terminar. O host pode deixar de esperar no prazo, mas isso não mata a tarefa nem libera artificialmente sua capacidade para novas execuções. Ao vencer a drenagem, o heartbeat termina e a aquisição não confirmada volta a ser recuperável por expiração. Falha no descarte é observada e registrada sem substituir resultado definitivo. O encerramento do processo ou descarte global da aplicação ainda pode interromper recursos: a biblioteca não força código arbitrário a parar com segurança.

O worker mantém ciclos independentes por slot: um handler que ultrapasse vários lotes não bloqueia os slots livres. A manutenção tem um ciclo adicional limitado, independente dos handlers. Execução, heartbeat e confirmação compartilham o limite de slots, com no máximo uma operação de persistência por slot; a manutenção pode acrescentar uma operação de banco. A alternância de retries ocorre por slot. Chamadas manuais de DispatchAsync mantêm o orçamento de BatchSize. Dimensione o paralelismo por réplica considerando pools de banco e limites dos destinos. Não foram adicionados locks, semáforos, limitador distribuído, dependências ou fila ilimitada de tarefas abandonadas.

## Polling, retenção e decisões condicionais

- Ciclos saudáveis com progresso podem continuar imediatamente; sem progresso há atraso mínimo. `IdlePollMax = null` conserva polling fixo em ociosidade; um teto habilita espera exponencial limitada com jitter.
- Cada slot consulta a fila de forma independente. O padrão é cinco slots por instância, mesmo com `MaxDegreeOfParallelism = null`; `Advanced.BatchSize` limita apenas o dispatch manual. `Advanced.PollInterval` mantém um segundo e `Advanced.IdlePollMax = null` mantém polling fixo. Um teto ocioso maior reduz consultas e pode aumentar a latência de descoberta. Dimensione concorrência e polling conforme o banco e a quantidade de réplicas.
- A limpeza SQL pode executar até `CleanupBatchesPerCycle`, interrompendo em lote parcial/vazio ou cancelamento. O padrão continua um lote. A limpeza periódica MongoDB permanece: não foi comprovada redundância para todos os usos existentes, inclusive cenários de relógio controlado. TTL, inicializador, índice e limpeza administrativa não foram alterados.
- **Somente `Processed` com sucesso confirmado e retenção vencida pode ser removido automaticamente.** Idade, lease vencido, tentativas esgotadas e falha terminal não autorizam exclusão. `ProcessedRetention` continua contado da confirmação persistida. O TTL MongoDB é assíncrono; não dependa de remoção física imediata. Não há transição suportada saindo de `Processed`.
- A otimização E12 não foi adotada: não se estabeleceu uma estratégia validada de lote com menos round-trips e garantias individuais equivalentes nos provedores. Permanecem escritas condicionais individuais e concorrência limitada.

## Compatibilidade e validação

A versão 4.0.0 remove o fluxo anterior de execução. Troque `IOutboxStore` por `IOutboxPersistence`, `IOutboxExecutionStore` por `IOutboxExecutionPersistence` e `UseStore<T>()` por `UsePersistence<T>()`. A interface de execução herda a de persistência e é obrigatória para processamento automático ou manual. `ConsumerProducer` rejeita provedores sem ela no registro; resolver um dispatcher em `ProducerOnly` também rejeita provedores que apenas persistem. Produtores personalizados podem continuar gravando sem implementar execução. Resolva `OutboxDispatcher` pela DI; seu construtor direto agora recebe a persistência de execução e uma fábrica de escopos no lugar do transporte. Recompile as aplicações: essas mudanças públicas quebram intencionalmente a compatibilidade de código e binários.

Campos, índices, valores serializados, TTL e retenção permanecem iguais. Workers integrados novos e antigos podem compartilhar o schema de token/versão, mas cada versão mantém seu comportamento de execução. Sincronize relógios e padronize as margens. O rollback exige os binários anteriores da aplicação, sem migração dos dados. Para rollback histórico até 1.1.1, restaure timeouts menores que o lease: essa versão não oferece heartbeat nem recuperação isolada da confirmação.

As regressões estão nos [testes de execução](tests/MVFC.Outbox.Tests/Unit/ExecutionHardeningTests.cs), [worker](tests/MVFC.Outbox.Tests/Unit/ExecutionWorkerTests.cs), [configuração](tests/MVFC.Outbox.Tests/Unit/ExecutionConfigurationTests.cs) e [contratos dos quatro provedores](tests/MVFC.Outbox.Tests/Integration/ExecutionLeaseContractTests.cs). Os testes existentes de armazenamento, isolamento EF, transações, schema/TTL e playground permanecem no `dotnet cake`. O resultado efetivo depende da execução e do relatório por arquivo; ter o teste escrito não comprova sua aprovação.

Validação da versão 4.0.0 em 01/12/2026: `dotnet cake` aprovou 413 testes em .NET 11, incluindo integrações reais e playground Aspire. As oito bibliotecas atingiram 100% de cobertura de linhas e branches; a solução compilou para .NET 10 e .NET 11. Os projetos de benchmark também compilaram. Cake, filtros de cobertura, versões dos pacotes, comportamento do TTL e resultados históricos de benchmark permanecem iguais. As [novas medições do microbenchmark e da carga PostgreSQL](benchmarks/README.pt-BR.md) ficam separadas e cobrem a pipeline unificada e workers em processos concorrentes com emulador Pub/Sub. Não comprovam capacidade em produção com broker gerenciado ou múltiplas máquinas; a suíte de cobertura não foi reexecutada após adicionar os benchmarks.

Validação anterior em 30/11/2026: o comando dotnet cake aprovou 409 testes em .NET 11, incluindo integrações reais e playground Aspire. As oito bibliotecas atingiram 100% de cobertura de linhas e branches. Não houve mudança nos filtros, thresholds, tarefas Cake, inicializadores TTL ou artefatos de benchmark.

As versões major anteriores introduziram validação temporal mais restrita no startup, o modelo de execução do worker e os códigos de cancelamento; esses requisitos continuam em 4.0.0. Revise os orçamentos de lease/confirmação antes do upgrade; configurações antigas com margem muito pequena podem ser rejeitadas. Se a automação de backoffice filtra `TaskCanceledException`, aceite tanto os valores históricos quanto `ExecutionTimeout`/`ExecutionStopped`. Os códigos já persistidos não são reescritos. Não é necessária migração de dados/schema.

Ao reverter a correção da validação condicional, restaure um `LeaseRenewalInterval` válido ou use `null`, mesmo com a renovação desabilitada: a versão anterior ainda valida esse intervalo não utilizado e sua margem no lease.
