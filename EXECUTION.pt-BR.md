# Execução, leases e encerramento

[English](EXECUTION.md) · [README principal](README.pt-BR.md)

Os quatro provedores implementam o contrato opcional [IOutboxExecutionStore](src/MVFC.Outbox/Persistence/IOutboxExecutionStore.cs). Com `AddOutbox`, o dispatcher utiliza uma janela deslizante limitada: cada slot acompanha execução, renovação e confirmação. Uma mensagem concluída permite iniciar outra sem esperar a mais lenta do lote. `BatchSize` limita admissões por chamada e `MaxDegreeOfParallelism` limita slots por dispatcher, não entre réplicas. Não há transação de banco aberta durante chamadas externas.

## Propriedade e relógios

Cada aquisição gera um GUID novo, inclusive quando o mesmo processo readquire uma mensagem (ABA). Renovação, conclusão e falha exigem o token vigente e lease não expirado. O EF usa também `Version`; o MongoDB Driver realiza atualizações condicionais atômicas. Renovação e confirmação são coordenadas dentro de cada aquisição, com contextos independentes, evitando que o heartbeat invalide a própria confirmação. Isso protege o registro da Outbox; impedir efeitos externos de um dono antigo depende de suporte do destino.

Todos os provedores mantêm o contrato existente de UTC fornecido pelo chamador, sem SQL de horário do servidor ou migração de schema. Sincronize os hosts via NTP. `ClockSkewTolerance` aplica margem conservadora: reservar em `UTC agora - tolerância`; renovar e confirmar em `UTC agora + tolerância`. O padrão zero preserva timestamps anteriores e exige relógios sincronizados. Os testes exercitam deslocamentos de ±2 segundos com margem de 2 segundos. Não há proteção absoluta contra diferenças arbitrárias, saltos do relógio, suspensão prolongada do processo ou latência ilimitada de persistência. Os temporizadores usam `TimeProvider` injetado.

O intervalo de heartbeat padrão é um terço do lease. Com renovação habilitada, o intervalo deve ser positivo e a validação exige `intervalo + ConfirmationTimeout + 2 × ClockSkewTolerance < LeaseDuration`. Com renovação desabilitada, o intervalo de heartbeat é ignorado. O timeout de execução e a margem de confirmação ainda precisam caber no lease, e a regra `ConfirmationTimeout + 2 × ClockSkewTolerance < LeaseDuration` continua valendo. A tolerância de relógio não pode ser negativa. Stores customizados sem a interface opcional, e dispatchers construídos diretamente sem factory de escopos, mantêm o fluxo anterior com execução limitada ao lease. Use DI e implemente renovação atômica/leitura sem rastreamento para habilitar o fluxo completo.

## Resultado, confirmação e incerteza

Um sucesso retornado não vira cancelamento porque o token foi sinalizado depois. Cancelar uma operação ainda incompleta não prova ausência de efeito externo. `ExecutionTimeout` identifica timeout e `ExecutionStopped` identifica cancelamento da execução; o coordenador também distingue encerramento e perda de propriedade. Esses desfechos são incertos. O token de uma mensagem não cancela o host.

Falhas de confirmação repetem somente a persistência, até `ConfirmationRetryAttempts`, mantendo a aquisição. Cada tentativa tem `ConfirmationTimeout`, contexto novo e leitura da propriedade; quando habilitada, a renovação antecede a escrita. Se o commit ocorreu e a resposta se perdeu, a leitura reconcilia o estado. Para erros, também verifica tentativas, código e prazo de retentativa fixado para aquela transição. Propriedade ausente, alterada ou vencida impede escrita. Resultado inconclusivo fica sujeito à recuperação normal do lease. Sem adicionar um comprovante de transição ao schema, não se pode identificar genericamente toda intervenção administrativa concorrente; a recuperação não readquire nem executa o handler.

`Attempts` conta falhas persistidas. Reserva, heartbeat e retry exclusivo de confirmação não incrementam o contador. Crash antes do handler, durante execução ou depois do efeito externo deixa a aquisição recuperável após expiração. Recuperações causadas apenas por crash podem se repetir indefinidamente: distinguir atomicamente essas fronteiras exigiria outro estado durável, fora desta entrega sem migração. Acompanhe falhas recorrentes e use o backoffice quando necessário.

A garantia continua **at least once**. Existe uma janela entre o efeito externo e sua confirmação persistida; use o ID estável da mensagem como chave de idempotência quando o destino permitir. Aceite do broker confirma publicação, não consumo. Perda do lease não interrompe fisicamente um handler antigo.

`FailureClassifier` é opcional e configurado em C#, não no appsettings:

```csharp
outbox.Options.FailureClassifier = exception => exception is InvalidDataException
    ? OutboxFailureKind.Permanent
    : OutboxFailureKind.Uncertain;
```

`null` preserva exceções de execução retentáveis. Falha permanente gera erro terminal; resultado incerto mantém retentativas conforme at least once. Falhas de reserva/limpeza usam backoff exponencial limitado com jitter, sem consumir tentativas de mensagens, voltando ao intervalo normal após ciclo saudável. A prioridade estrita é intencional: fluxo contínuo de alta prioridade pode postergar prioridades menores. A alternância entre novas mensagens e retries permanece.

Se o classificador lançar exceção, o evento `1005` registra essa exceção e o ID da mensagem, sem adicionar o payload. A classificação usa `Transient` como fallback e mantém o código do erro original da execução. O fluxo normal de confirmação ainda verifica a propriedade do lease e incrementa `Attempts` apenas quando grava a falha. Os limites de tentativas e as regras de cancelamento continuam valendo; outra mensagem pode continuar sendo processada.

## Encerramento e limites

Ao encerrar, novas reservas param e a execução recebe cancelamento cooperativo. Resultados definitivos podem ser confirmados com outro token, limitado por `ShutdownDrainTimeout`. As reservas elegíveis continuam renovadas durante a drenagem. `OutboxWorker.StopAsync` limita a espera ao orçamento e ao token do chamador. Configure `HostOptions.ShutdownTimeout` e o grace period do orquestrador acima do orçamento de drenagem, cujo padrão é 20 segundos.

Um handler que ignora cancelamento mantém seu slot e seus escopos até terminar. O host pode deixar de esperar no prazo, mas isso não mata a tarefa nem libera artificialmente sua capacidade para novas execuções. Ao vencer a drenagem, o heartbeat termina e a aquisição não confirmada volta a ser recuperável por expiração. Falha no descarte é observada e registrada sem substituir resultado definitivo. O encerramento do processo ou descarte global da aplicação ainda pode interromper recursos: a biblioteca não força código arbitrário a parar com segurança.

O worker mantém ciclos independentes por slot: um handler que ultrapasse vários lotes não bloqueia os slots livres. A manutenção tem um ciclo adicional limitado, independente dos handlers. Execução, heartbeat e confirmação compartilham o limite de slots, com no máximo uma operação de persistência por slot; a manutenção pode acrescentar uma operação de banco. A alternância de retries ocorre por slot. Chamadas manuais de DispatchAsync mantêm o orçamento de BatchSize. Dimensione o paralelismo por réplica considerando pools de banco e limites dos destinos. Não foram adicionados locks, semáforos, limitador distribuído, dependências ou fila ilimitada de tarefas abandonadas.

## Polling, retenção e decisões condicionais

- Ciclos saudáveis com progresso podem continuar imediatamente; sem progresso há atraso mínimo. `IdlePollMax = null` conserva polling fixo em ociosidade; um teto habilita espera exponencial limitada com jitter.
- Cada slot do worker consulta a fila de forma independente. Nos padrões atuais, `MaxDegreeOfParallelism = null` usa `BatchSize = 100`, e `PollInterval` é de um segundo. Como ponto de partida em produção, considere definir explicitamente `MaxDegreeOfParallelism = 5` e `IdlePollMax = "00:00:05"`. Ajuste esses valores conforme a latência observada na fila, a capacidade do banco e a quantidade de réplicas. Um intervalo ocioso maior pode atrasar a descoberta de mensagens novas; após processar trabalho, o backoff ocioso é reiniciado. São sugestões de configuração, não valores ótimos medidos. Os defaults foram mantidos porque não há medição de carga que sustente uma mudança. `BatchSize` limita admissões por chamada manual de dispatch; no worker compatível, também define a quantidade de slots quando o paralelismo não é informado. Ele não é um limite global de concorrência.
- A limpeza SQL pode executar até `CleanupBatchesPerCycle`, interrompendo em lote parcial/vazio ou cancelamento. O padrão continua um lote. A limpeza periódica MongoDB permanece: não foi comprovada redundância para todos os usos existentes, inclusive cenários de relógio controlado. TTL, inicializador, índice e limpeza administrativa não foram alterados.
- **Somente `Processed` com sucesso confirmado e retenção vencida pode ser removido automaticamente.** Idade, lease vencido, tentativas esgotadas e falha terminal não autorizam exclusão. `ProcessedRetention` continua contado da confirmação persistida. O TTL MongoDB é assíncrono; não dependa de remoção física imediata. Não há transição suportada saindo de `Processed`.
- A otimização E12 não foi adotada: não se estabeleceu uma estratégia validada de lote com menos round-trips e garantias individuais equivalentes nos provedores. Permanecem escritas condicionais individuais e concorrência limitada.

## Compatibilidade e validação

A versão 2.0.0 adiciona contrato e configurações opcionais, preservando assinaturas de `IOutboxStore`, campos e índices. Stores externos continuam funcionando; o fluxo completo exige `IOutboxExecutionStore`. Workers novos e antigos podem coexistir com o schema atual de token/versão e a mesma retenção. Sincronize relógios e padronize margens antes de depender de tolerância diferente de zero. Rollback para 1.1.1 não exige migração; nos pods revertidos, voltam a valer o fluxo anterior e os timeouts menores que o lease.

As regressões estão nos [testes de execução](tests/MVFC.Outbox.Tests/Unit/ExecutionHardeningTests.cs), [worker](tests/MVFC.Outbox.Tests/Unit/ExecutionWorkerTests.cs), [configuração](tests/MVFC.Outbox.Tests/Unit/ExecutionConfigurationTests.cs) e [contratos dos quatro provedores](tests/MVFC.Outbox.Tests/Integration/ExecutionLeaseContractTests.cs). Os testes existentes de armazenamento, isolamento EF, transações, schema/TTL e playground permanecem no `dotnet cake`. O resultado efetivo depende da execução e do relatório por arquivo; ter o teste escrito não comprova sua aprovação.

Validação em 30/11/2026: o comando dotnet cake aprovou 409 testes em .NET 11, incluindo integrações reais e playground Aspire. As oito bibliotecas atingiram 100% de cobertura de linhas e branches. Não houve mudança nos filtros, thresholds, tarefas Cake, inicializadores TTL ou artefatos de benchmark.

A versão major considera mudanças observáveis: validação temporal mais restrita no startup, novo modelo de execução do worker e códigos de cancelamento. Revise os orçamentos de lease/confirmação antes do upgrade; configurações antigas com margem muito pequena podem ser rejeitadas. Se a automação de backoffice filtra `TaskCanceledException`, aceite tanto os valores históricos quanto `ExecutionTimeout`/`ExecutionStopped`. Os códigos já persistidos não são reescritos. Não é necessária migração de dados/schema.

Ao reverter a correção da validação condicional, restaure um `LeaseRenewalInterval` válido ou use `null`, mesmo com a renovação desabilitada: a versão anterior ainda valida esse intervalo não utilizado e sua margem no lease.
