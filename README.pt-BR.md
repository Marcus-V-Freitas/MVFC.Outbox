# MVFC.Outbox

> 🇺🇸 [Read in English](README.md)

[![CI](https://github.com/Marcus-V-Freitas/MVFC.Outbox/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/Marcus-V-Freitas/MVFC.Outbox/actions/workflows/ci.yml)
[![codecov](https://codecov.io/gh/Marcus-V-Freitas/MVFC.Outbox/branch/main/graph/badge.svg)](https://codecov.io/gh/Marcus-V-Freitas/MVFC.Outbox)
[![License](https://img.shields.io/badge/license-Apache--2.0-blue)](LICENSE)
![Platform](https://img.shields.io/badge/.NET-10%20%7C%2011-blue)

[Playground](./playground/README.pt-BR.md) · [Build e testes](./CONTRIBUTING.md)

Grave a mensagem na mesma transação dos dados de negócio. Depois do commit, a Outbox envia a mensagem ao **Pub/Sub** ou a um **handler C# tipado**, conforme o destino salvo.

| Chamada | Destino | Quando fica Processed |
|---|---|---|
| `publisher.For(message).To(topicId)` | Transporte, inicialmente GCP Pub/Sub via Wolverine (aceita um ou mais `topicIds`) | Após aceitação do broker |
| `publisher.For(message).ToHandler(routeId)` | Seu `IOutboxHandler<T>` resolvido por DI (aceita um ou mais `routeIds`) | Após o handler concluir com sucesso |
| `publisher.ForEach(messages)` | Lote para qualquer um dos destinos | Cada mensagem tem seu próprio resultado |

## Visão geral da arquitetura

A aplicação controla a transação de negócio. A biblioteca gerencia o registro da Outbox e as etapas de entrega. O banco configurado para a Outbox é a única fila persistente.

```mermaid
flowchart TB
    App[Transação da aplicação] --> Core[MVFC.Outbox]
    Core --> Persistence[IOutboxPersistence]
    Persistence --> EF[Publicacao EF e operacoes SQL do worker]
    Persistence --> Driver[Adaptador MongoDB Driver]
    EF --> PG[PostgreSQL]
    EF --> MySQL[MySQL]
    EF --> MongoEF[MongoDB EF Core]
    Driver --> Mongo[(MongoDB)]
    MongoEF --> Mongo
    MongoEF --> Driver
    Worker[OutboxWorker] --> Core
    Core --> Handler[Handler tipado da aplicação]
    Core --> Transport[IOutboxTransport]
    Transport --> Wolverine[Wolverine inline sender]
    Wolverine --> PubSub[Google Pub/Sub]
    Schema[Deploy / inicialização da aplicação] --> Initializer[IOutboxSchemaInitializer]
    Initializer --> PG
    Initializer --> MySQL
    Initializer --> Mongo
```

## Onde ficam os tópicos e handlers?

Configure no **appsettings da aplicação que usa a biblioteca**. O host carrega essas configurações e as passa para `AddOutbox`. O playground tem seu próprio [appsettings.json](./playground/MVFC.Outbox.Playground.PostgreSql/appsettings.postgres.json).

```json
{
  "ConnectionStrings": {
    "Application": "Host=localhost;Database=orders;Username=app;Password=development"
  },
  "Outbox": {
    "Mode": "ConsumerProducer",
    "Topics": {
      "78214bd7-451a-4896-88be-08d7fcfdc32a": "orders-created",
      "0731f902-dc82-4ab4-bbb7-13a1b49df2b5": "invoices-issued"
    },
    "HandlerRoutes": {
      "a6d21ecc-9cd9-4486-8174-e7f3cae7acb8": "order"
    }
  }
}
```

| Configuração | Chave GUID | Valor | Persistência |
|---|---|---|---|
| `Outbox:Topics` | Identifica o tópico lógico | Nome físico do tópico Pub/Sub | Somente GUID; nome físico é resolvido durante publicação |
| `Outbox:HandlerRoutes` | Identifica a rota local | Alias registrado em `MapAggregate`, aqui `order` | GUID e alias ficam na mensagem; tipo CLR do handler não é salvo |

Variáveis equivalentes, quando o host usa a configuração padrão:

```text
ConnectionStrings__Application=...
Outbox__Topics__78214bd7-451a-4896-88be-08d7fcfdc32a=orders-created
Outbox__HandlerRoutes__a6d21ecc-9cd9-4486-8174-e7f3cae7acb8=order
```

## Posso usar meu próprio DbContext?

**Sim. Use seu contexto para confirmar os dados de negócio e as mensagens da Outbox na mesma transação.** Registre o contexto e informe seu tipo ao provedor:

```csharp
using MVFC.Outbox.EntityFrameworkCore.Extensions;
using MVFC.Outbox.Extensions;
using MVFC.Outbox.PostgreSql.Extensions;

builder.Services.AddDbContext<MyAppContext>(db => db.UseNpgsql(connection));

builder.Services.AddOutbox(builder.Configuration, outbox =>
{
    outbox.ConsumerProducer()
        .MapAggregate<Order, Guid>(order => order.Id, "order")
        .UsePostgreSql<MyAppContext>(connection)
        .Handle<Order, OrderHandler>();
});

// Dentro de MyAppContext.OnModelCreating:
model.Entity<Order>().HasKey(order => order.Id);
model.AddOutboxTable();
```

Exemplo executável: [PlaygroundDbContext](./playground/MVFC.Outbox.Playground.PostgreSql/ApplicationDbContext.cs).

Use o overload genérico com o **mesmo contexto do escopo**, mapeie a Outbox e confirme a escrita:

```csharp
using MVFC.Outbox.Extensions;
using MVFC.Outbox.Publishing;

var routeId = Guid.Parse("a6d21ecc-9cd9-4486-8174-e7f3cae7acb8");
var messageId = Guid.NewGuid();

database.Orders.Add(order);

await publisher.For(order)
    .ToHandler(routeId)
    .WithMessageIds(messageId)
    .EnqueueAsync(cancellationToken);

await database.SaveChangesAsync(cancellationToken); // negócio + tarefa
```

No EF, `EnqueueAsync` retorna `Staged`: as mensagens estão preparadas no contexto. Chame `SaveChangesAsync` e confirme a transação para gravá-las. O worker usa outro escopo de DI e só lê transações confirmadas. Os overloads sem `<MyAppContext>` usam um contexto exclusivo da Outbox.

Eles não gravam dados de negócio de outro contexto na mesma operação atômica.

## Quais IDs devo usar?

| Identidade | Exemplo | Quem define |
|---|---|---|
| `AggregateId` | `order.Id`, `invoice.Number` ou `customer.Id` | Seletor de `MapAggregate`; aceita `Guid`, `string`, `long`, etc. |
| `AggregateType` / `MessageType` | `order` | Alias estável de `MapAggregate`, independente do nome do assembly CLR |
| `MessageId` | `d3408a20-9b82-4c01-900f-b44f33b03e90` | Gerado por mensagem; opcionalmente informado por `WithMessageIds` |
| `EventType` / `RouteId` | GUIDs dos mapas acima | Configuração da aplicação, reutilizada nas mensagens |

```csharp
using MVFC.Outbox.Extensions;
using MVFC.Outbox.Publishing;

outbox.MapAggregate<Order, Guid>(order => order.Id, "order");
outbox.MapAggregate<Invoice, string>(invoice => invoice.Number, "invoice");
outbox.MapAggregate<Customer, long>(customer => customer.Id, "customer");

// Um ID diferente para cada mensagem gerada no lote:
await publisher.ForEach(orders)
    .ToHandler(routeId)
    .WithMessageIds(firstMessageId, secondMessageId)
    .EnqueueAsync(cancellationToken);
```

Informe um ID explícito para cada mensagem gerada (`entidades × destinos`). IDs vazios ou repetidos no lote são rejeitados. Mensagens diferentes podem compartilhar o mesmo `AggregateId`. Um `MessageId` estável identifica a mensagem quando ela é entregue novamente.

Enfileirar um ID já gravado não faz uma inserção ou atualização do tipo upsert.

## Múltiplos tópicos, override de projeto e atributos customizados

`OutboxMessageBuilder` é imutável: cada chamada de configuração retorna um novo builder. Use `.To(...)` ou `.ToHandler(...)` para escolher um ou mais GUIDs de destino (`params IEnumerable<Guid>`). Use `WithProjectId` e `WithAttributes` para definir metadados desta operação:

```csharp
using MVFC.Outbox.Extensions;
using MVFC.Outbox.Publishing;

// Publica a mesma entidade em múltiplos tópicos com atributos e override de projeto.
await publisher.For(order)
    .To(ordersCreatedTopicId, ordersAuditedTopicId)
    .WithProjectId("billing-project")
    .WithAttributes(new Dictionary<string, string>
    {
        ["source"] = "checkout",
        ["trace-id"] = "trace-123"
    })
    .WithPriority(1)
    .EnqueueAsync(cancellationToken);
```

* `WithAttributes` copia o dicionário no momento da chamada. Alterações posteriores no dicionário original não afetam o builder. `WithAttributes(null)` limpa os atributos e `WithProjectId(null)` restaura o projeto padrão.

* Chaves de atributos não podem ser vazias, valores não podem ser `null` e as chaves reservadas da biblioteca não podem ser sobrescritas: `outbox-message-id`, `outbox-topic-id`, `aggregate-id`, `aggregate-type`, `schema-version`.

* `WithProjectId` sobrescreve apenas o projeto GCP de destino; o nome do tópico continua vindo de `Outbox:Topics[GUID]`, usando as mesmas credenciais/emulador configurados. Handlers também recebem `context.ProjectId` e `context.Attributes`.

## Handler ou Pub/Sub

Registre `Handle<TMessage, THandler>()` no processo que executa o worker, depois de `MapAggregate`. O produtor pode apenas gravar tarefas, sem referenciar a classe do handler.

Cada execução tem seu próprio escopo DI e recebe mensagem tipada, `MessageId`, `RouteId`, agregado, `Attempt`, `ProjectId`, `Attributes` e `CancellationToken`.

Para publicar no broker, configure também `UseGcpPubSub` e utilize `.To(topicId)`. Para executar o handler, utilize `.ToHandler(routeId)`. O campo numérico `DestinationKind` salva essa escolha: `Transport = 0` ou `Handler = 1`.

Se a rota ou o handler estiver ausente, a tarefa recebe um erro terminal e não é enviada ao broker.

`ProducerOnly()` apenas grava. `ConsumerProducer()` também executa o worker e a limpeza. O modo `EmulatorOrProduction`, do Google, seleciona o emulador com `PUBSUB_EMULATOR_HOST=localhost:8085`. Sem essa variável, usa produção com Application Default Credentials (ADC).

Veja o [exemplo Pub/Sub](./playground/README.pubsub.pt-BR.md) e [MVFC.Outbox](./src/MVFC.Outbox/README.pt-BR.md) para um exemplo completo de handler.

## Entrega, ciclo de estados e retenção

```mermaid
stateDiagram-v2
    [*] --> Pending: commit da aplicação
    Pending --> Pending: lease reservado / recuperado
    Pending --> Processed: destino concluiu + lease válido
    Pending --> Error: falha na publicação
    Error --> Error: retry falhou / tentativas aumentam
    Error --> Processed: retry concluiu
    Error --> Pending: requeue manual
    Processed --> [*]: retenção expira
```

* Status numéricos: `Pending = 0`, `Error = 1`, `Processed = 2`.

* No fluxo normal, mensagens `Pending` são selecionadas antes de `Error`. A ordem é: maior prioridade, data de entrada na fila mais antiga e ID. Nos ciclos reservados para novas tentativas (retries), mensagens `Error` cujo prazo de retry chegou são selecionadas antes de `Pending`.

* Falhas atualizam a data de entrada na fila e agendam uma nova tentativa. O atraso cresce de forma exponencial, com variação aleatória (jitter) entre 50% e 100% do atraso limitado. Mensagens que atingem `MaximumAttempts` permanecem disponíveis para ação pelo backoffice.

* A entrega é **pelo menos uma vez**. Consumidores e handlers precisam evitar efeitos duplicados usando `MessageId` / `outbox-message-id`.

  O [handler do playground](./playground/MVFC.Outbox.Playground.PostgreSql/ProcessOrderHandler.cs) grava efeito e recibo de idempotência na mesma transação.

* MongoDB usa TTL nativo (`ExpiresAtUtc`, `expireAfterSeconds: 0`) para registros `Processed`; SQL utiliza limpeza limitada por lote.

## Confiabilidade da execução

Todos os providers usam o mesmo fluxo de reserva, entrega e confirmação. A reserva impede que dois workers sejam donos da mesma mensagem ao mesmo tempo; token e validade do lease protegem as atualizações de estado.

- **PostgreSQL e MySQL:** pulam linhas bloqueadas com `SKIP LOCKED` e atualizam o estado sem gravar entidades pendentes da aplicação.
- **MongoDB:** reserva atômica por documento. Com EF Core, a publicação usa o contexto da aplicação; o worker usa o Driver nativo quando o mapeamento permite.
- **Mapeamentos personalizados:** filtros globais e conversores continuam respeitados. A escolha das operações é automática.

Antes de iniciar os workers, aplique o schema ou as migrations para incluir `ix_outbox_ready` e `ix_outbox_retry`. A prioridade ordena mensagens disponíveis; workers concorrentes podem concluir fora dessa ordem.

Veja os [requisitos de cada pacote](#pacotes-e-exemplos) e o [fluxo de execução](EXECUTION.pt-BR.md) para renovação, recuperação da confirmação, encerramento e implantação com versões diferentes. TTL e retenção mantêm as mesmas regras.

## Operação, padrões e backoffice

Configure [OutboxOptions](src/MVFC.Outbox/Configuration/OutboxOptions.cs) na seção `Outbox`. A propriedade `FailureClassifier` é configurada apenas em código C#. Os padrões abaixo são usados quando você omite uma propriedade.

| Configuração | Padrão | Efeito |
|---|---|---|
| `Mode` | `ProducerOnly` | Grava publicações na base. `ConsumerProducer` também inicia processamento e limpeza. |
| `Topics` | `{}` | GUID do destino → nome físico do tópico no broker. Apenas o GUID é persistido. |
| `HandlerRoutes` | `{}` | GUID do destino → alias estável do agregado registrado com `MapAggregate`, como `order`. |
| `FailureClassifier` | `null` | Delegate C# opcional para falhas transitórias, permanentes ou incertas; não é configuração JSON. Se lançar exceção, registra o erro do classificador e mantém a falha original retentável. |
| `MaxDegreeOfParallelism` | `null` → `5` | Operações simultâneas por instância. Independente de `Advanced.BatchSize`; não garante ordenação nem limita outras réplicas. |
| `MaximumAttempts` | `10` | Falhas persistidas, incluindo a primeira, antes de interromper os retries automáticos. A mensagem permanece disponível para backoffice. |
| `PublishTimeout` | `00:00:30` | Timeout cooperativo da publicação por mensagem; não cancela o token do worker. |
| `HandlerTimeout` | `00:00:30` | Timeout cooperativo do handler customizado por mensagem; não cancela o token do worker. |
| `InitialRetryDelay` | `00:00:05` | Janela inicial de atraso para retries; ela cresce de forma exponencial. Uma variação aleatória (jitter) seleciona entre 50% e 100% dessa janela. |
| `MaximumRetryDelay` | `00:15:00` | Limite superior da janela de retry exponencial, antes do jitter. |
| `ProcessedRetention` | `7.00:00:00` | Retenção de mensagens processadas com sucesso, contada da conclusão. Não expira mensagens pendentes ou com erro. |

<details>
<summary>Referência avançada e exemplo opcional</summary>

Acrescente apenas os ajustes necessários ao bloco `Outbox` existente. As chaves antigas na raiz continuam aceitas. Valores diferentes para a mesma opção na raiz e em `Advanced` causam erro na inicialização; valores iguais são aceitos. O builder C# é aplicado depois da configuração.

| Configuração | Padrão | Efeito |
|---|---|---|
| `Advanced.EnableLeaseRenewal` | `true` | Renova automaticamente as reservas de mensagens (leases). Desabilitar a renovação mantém a mesma pipeline e limita a execução ao lease existente. |
| `Advanced.LeaseRenewalInterval` | `null` | `null` usa um terço de `LeaseDuration`; renova apenas reservas que ainda não expiraram. É ignorado quando a renovação está desabilitada. |
| `Advanced.ClockSkewTolerance` | `00:00:00` | Margem não negativa para diferenças entre relógios UTC; mantenha os hosts sincronizados. Reservas subtraem a margem do horário atual; gravações pelo responsável pela reserva somam a margem. |
| `Advanced.ConfirmationRetryAttempts` | `3` | Total máximo de tentativas, incluindo a primeira, para gravar o mesmo resultado ou recuperar uma falha transitória de renovação do lease. Não reexecuta o handler nem espera após a última tentativa malsucedida. |
| `Advanced.ShutdownDrainTimeout` | `00:00:20` | Prazo máximo para aguardar o trabalho em andamento durante o encerramento. Configure prazos maiores no host e no orquestrador. |
| `Advanced.InfrastructureBackoffMax` | `00:00:30` | Atraso máximo após falhas de infraestrutura. O atraso cresce de forma exponencial com variação aleatória (jitter) e deve ser no mínimo `PollInterval`. |
| `Advanced.IdlePollMax` | `null` | `null` mantém um intervalo fixo entre consultas quando não há trabalho. Se definido, limita esse intervalo e deve ser no mínimo `PollInterval`. |
| `Advanced.CleanupBatchesPerCycle` | `1` | Máximo de lotes de limpeza por ciclo SQL; MongoDB mantém o comportamento atual. |
| `Advanced.BatchSize` | `100` | Máximo de admissões por chamada manual de dispatch. Não define a concorrência do worker. |
| `Advanced.ConfirmationTimeout` | `00:00:10` | Timeout cooperativo para persistir o resultado do processamento; também reserva essa margem dentro do lease. |
| `Advanced.BacklogSamplingInterval` | `null` | Intervalo para medir as mensagens na fila (backlog); `null` desabilita a coleta. Habilite apenas um coletor por base compartilhada, inclusive no modo `ProducerOnly`. |
| `Advanced.MaximumEnqueueBatchSize` | `1000` | Máximo de mensagens (`entidades × destinos`) aceitas em uma requisição de enfileiramento. |
| `Advanced.MaximumPayloadBytes` | `1000000` | Bytes do payload JSON UTF-8 por mensagem; os metadados do broker ocupam espaço adicional. |
| `Advanced.FreshBatchesBeforeRetry` | `4` | Ciclos priorizando mensagens novas antes de um ciclo priorizando retries; o prazo do retry precisa ter vencido. |
| `Advanced.PollInterval` | `00:00:01` | Atraso mínimo quando não há progresso; também é o atraso inicial após falhas. O processamento pode continuar imediatamente enquanto houver progresso. |
| `Advanced.LeaseDuration` | `null` (calculado) | Reserva com mínimo de dois minutos, ajustada aos timeouts, confirmação, relógio e heartbeat explícito. Um valor informado é respeitado e validado. |
| `Advanced.CleanupInterval` | `00:05:00` | Intervalo entre varreduras do worker para limpar mensagens processadas expiradas, em todos os provedores. |
| `Advanced.CleanupBatchSize` | `1000` | Máximo de registros removidos por varredura do worker. O TTL nativo do MongoDB atua independentemente desse limite. |

```json
{
  "Outbox": {
    "Advanced": {
      "ClockSkewTolerance": "00:00:02",
      "ShutdownDrainTimeout": "00:00:20",
      "ConfirmationTimeout": "00:00:10",
      "BacklogSamplingInterval": "00:00:30"
    }
  }
}
```
</details>

Quantidades e durações devem ser positivas; propriedades anuláveis aceitam `null`. Use `hh:mm:ss` para durações e `d.hh:mm:ss` quando incluir dias. Defina `MaximumRetryDelay` maior ou igual a `InitialRetryDelay`.

**Renovação desabilitada:** use `LeaseDuration > PublishTimeout + ConfirmationTimeout` e a margem equivalente para handlers. O intervalo de heartbeat é ignorado, mas `ConfirmationTimeout + 2 × ClockSkewTolerance < LeaseDuration` continua valendo.

**Renovação habilitada:** use `intervalo de renovação + ConfirmationTimeout + 2 × ClockSkewTolerance < LeaseDuration`.

Os timeouts dependem de a operação respeitar o cancelamento. Eles não conseguem parar à força um handler ou uma operação que ignore o token.

O exemplo básico corresponde aos playgrounds. Configure pelo menos um destino, com GUID não vazio e valor preenchido:

```json
{
  "Outbox": {
    "Mode": "ProducerOnly",
    "MaxDegreeOfParallelism": 5,
    "PublishTimeout": "00:00:30",
    "HandlerTimeout": "00:00:30",
    "MaximumAttempts": 10,
    "InitialRetryDelay": "00:00:05",
    "MaximumRetryDelay": "00:15:00",
    "ProcessedRetention": "7.00:00:00",
    "Topics": {
      "78214bd7-451a-4896-88be-08d7fcfdc32a": "orders-created",
      "3b914e8e-e144-4f70-a520-e7d30dbe5bca": "orders-audited",
      "cba725ac-b030-44f0-943a-0500131d3344": "customers-registered"
    },
    "HandlerRoutes": {
      "a6d21ecc-9cd9-4486-8174-e7f3cae7acb8": "order"
    },
    "PubSub": {
      "ProjectId": "outbox-playground"
    }
  }
}
```

`Database` e `PubSub` nos playgrounds pertencem à configuração dos provedores, não a `OutboxOptions`. O AppHost do Aspire configura o modo dos workers e habilita a coleta de backlog em uma API por base.

Para sobrescrever opções por variáveis de ambiente, substitua `:` por `__`: por exemplo, `Outbox__PublishTimeout=00:00:45` ou `Outbox__Topics__78214bd7-451a-4896-88be-08d7fcfdc32a=orders-created`.

Use `OutboxAdministration` para consultar erros e reenfileirar mensagens após corrigir a causa raiz (proteja qualquer endpoint exposto com autorização e auditoria da aplicação):

```csharp
var errors = await administration.GetErrorsAsync(100, cancellationToken);
var requeued = await administration.RequeueAsync(messageId, cancellationToken);
```

### Ordem de implantação e schema

1. Crie o banco de dados e configure as credenciais.
2. Resolva `IOutboxSchemaInitializer` em um escopo DI e execute `InitializeAsync` em uma etapa única de deploy, com credenciais que permitam alterar o schema (DDL).
3. Suba produtores e réplicas `ConsumerProducer`.

Cada pacote de persistência oferece um helper `Add*OutboxSchema` para inicializar o schema em uma etapa separada de deploy, sem iniciar o worker. Veja os detalhes e scripts de migração no README de cada provedor abaixo.

## Namespaces principais

| Namespace | Principais tipos |
|---|---|
| `MVFC.Outbox.Aggregates` | `AggregateMapping`, `AggregateRegistry` |
| `MVFC.Outbox.Configuration` | `OutboxBuilder`, `OutboxOptions`, `OutboxMode` |
| `MVFC.Outbox.Extensions` | Extensões `AddOutbox`, `For`/`ForEach` |
| `MVFC.Outbox.Publishing` | `IOutboxPublisher`, `OutboxMessageBuilder`, `OutboxReceipt`, `OutboxWriteState` |
| `MVFC.Outbox.Messages` | `OutboxMessage`, `OutboxStatus`, `OutboxDestinationKind` |
| `MVFC.Outbox.Handlers` | `IOutboxHandler<T>`, `OutboxHandlerContext<T>` |
| `MVFC.Outbox.Persistence` | `IOutboxPersistence`, `IOutboxSchemaInitializer` |
| `MVFC.Outbox.Processing` | `OutboxDispatcher`, `OutboxWorker`, `OutboxAdministration`, `RetryDelay` |
| `MVFC.Outbox.Transport` | `IOutboxTransport` |
| `MVFC.Outbox.Diagnostics` | Declarações internas de logging gerado |

## Comece pelo exemplo local

```sh
dotnet run --project playground/MVFC.Outbox.Playground.AppHost
```

O dashboard Aspire inicia MongoDB, PostgreSQL, Pub/Sub, as três APIs e seus workers. Cada API expõe exemplos de mensagem única, lote e handler customizado em `/scalar/v1`. [Guia do playground](./playground/README.pt-BR.md).
.NET 10/11 · [Build/testes](./CONTRIBUTING.md) · [Apache-2.0](./LICENSE)

## Pacotes e exemplos

Cada pacote documenta sua própria configuração, inicialização de schema, migrações, exemplos e limites:

| Pacote | Versão | Downloads |
| --- | --- | --- |
| [MVFC.Outbox](src/MVFC.Outbox/README.pt-BR.md) | [![NuGet Version](https://img.shields.io/nuget/v/MVFC.Outbox)](https://www.nuget.org/packages/MVFC.Outbox) | [![NuGet Downloads](https://img.shields.io/nuget/dt/MVFC.Outbox)](https://www.nuget.org/packages/MVFC.Outbox) |
| [MVFC.Outbox.EntityFrameworkCore](src/MVFC.Outbox.EntityFrameworkCore/README.pt-BR.md) | [![NuGet Version](https://img.shields.io/nuget/v/MVFC.Outbox.EntityFrameworkCore)](https://www.nuget.org/packages/MVFC.Outbox.EntityFrameworkCore) | [![NuGet Downloads](https://img.shields.io/nuget/dt/MVFC.Outbox.EntityFrameworkCore)](https://www.nuget.org/packages/MVFC.Outbox.EntityFrameworkCore) |
| [MVFC.Outbox.MongoDB](src/MVFC.Outbox.MongoDB/README.pt-BR.md) | [![NuGet Version](https://img.shields.io/nuget/v/MVFC.Outbox.MongoDB)](https://www.nuget.org/packages/MVFC.Outbox.MongoDB) | [![NuGet Downloads](https://img.shields.io/nuget/dt/MVFC.Outbox.MongoDB)](https://www.nuget.org/packages/MVFC.Outbox.MongoDB) |
| [MVFC.Outbox.MongoDB.EntityFrameworkCore](src/MVFC.Outbox.MongoDB.EntityFrameworkCore/README.pt-BR.md) | [![NuGet Version](https://img.shields.io/nuget/v/MVFC.Outbox.MongoDB.EntityFrameworkCore)](https://www.nuget.org/packages/MVFC.Outbox.MongoDB.EntityFrameworkCore) | [![NuGet Downloads](https://img.shields.io/nuget/dt/MVFC.Outbox.MongoDB.EntityFrameworkCore)](https://www.nuget.org/packages/MVFC.Outbox.MongoDB.EntityFrameworkCore) |
| [MVFC.Outbox.PostgreSql](src/MVFC.Outbox.PostgreSql/README.pt-BR.md) | [![NuGet Version](https://img.shields.io/nuget/v/MVFC.Outbox.PostgreSql)](https://www.nuget.org/packages/MVFC.Outbox.PostgreSql) | [![NuGet Downloads](https://img.shields.io/nuget/dt/MVFC.Outbox.PostgreSql)](https://www.nuget.org/packages/MVFC.Outbox.PostgreSql) |
| [MVFC.Outbox.MySql](src/MVFC.Outbox.MySql/README.pt-BR.md) | [![NuGet Version](https://img.shields.io/nuget/v/MVFC.Outbox.MySql)](https://www.nuget.org/packages/MVFC.Outbox.MySql) | [![NuGet Downloads](https://img.shields.io/nuget/dt/MVFC.Outbox.MySql)](https://www.nuget.org/packages/MVFC.Outbox.MySql) |
| [MVFC.Outbox.GcpPubSub](src/MVFC.Outbox.GcpPubSub/README.pt-BR.md) | [![NuGet Version](https://img.shields.io/nuget/v/MVFC.Outbox.GcpPubSub)](https://www.nuget.org/packages/MVFC.Outbox.GcpPubSub) | [![NuGet Downloads](https://img.shields.io/nuget/dt/MVFC.Outbox.GcpPubSub)](https://www.nuget.org/packages/MVFC.Outbox.GcpPubSub) |
| [MVFC.Outbox.Wolverine](src/MVFC.Outbox.Wolverine/README.pt-BR.md) | [![NuGet Version](https://img.shields.io/nuget/v/MVFC.Outbox.Wolverine)](https://www.nuget.org/packages/MVFC.Outbox.Wolverine) | [![NuGet Downloads](https://img.shields.io/nuget/dt/MVFC.Outbox.Wolverine)](https://www.nuget.org/packages/MVFC.Outbox.Wolverine) |

## Timeouts e encerramento

`PublishTimeout` e `HandlerTimeout` cancelam apenas o token da mensagem, independentemente do token de encerramento do worker. O timeout de uma mensagem não encerra o worker. Antes de reagendar uma operação cancelada, seu resultado precisa ser gravado com um lease válido.

Durante o encerramento do host, o trabalho não confirmado continua recuperável após a expiração do lease.

O dispatcher para de reservar mensagens quando o token do host é cancelado. Cada operação iniciada mantém seu slot até terminar. Resultados definitivos ainda podem ser confirmados com um token separado, limitado por `ShutdownDrainTimeout`, inclusive com renovação desabilitada.

A conclusão ainda depende do prazo de encerramento do host e de o processo não ser terminado à força.

O cancelamento é cooperativo: handlers precisam passar o token recebido às operações de I/O. A API de envio inline do Wolverine não permite cancelar um envio já iniciado; por isso, a biblioteca aguarda sua conclusão. Configure timeouts adequados no cliente de transporte.

Um timeout não comprova que um efeito externo falhou ou foi desfeito. Use o ID estável da mensagem para manter os efeitos idempotentes: repetir a mensagem não deve repetir seu efeito. Isso é especialmente necessário quando a execução pode ultrapassar o lease.

## Atualização para 6.0.0

O registro persistido e a API usam os mesmos nomes:

| Até 5.x | A partir de 6.0.0 |
|---|---|
| `TopicId` | `EventType` — o mesmo GUID lógico usado em `Topics` ou `HandlerRoutes`. |
| `AttributesJson` | `Attributes` — mesmos atributos codificados como texto JSON. |
| `Attempts` | `RetryCount` — falhas persistidas, incluindo a primeira; não conta falhas de confirmação. |
| `LastErrorCode` | `Error` — mesmo código de erro sanitizado. |
| Campo inexistente | `ClaimedAtUtc` — horário UTC da última aquisição bem-sucedida. |

`ClaimedAtUtc` começa nulo, é definido atomicamente na reserva e permanece na renovação, falha e conclusão. Uma nova reserva substitui o horário; o reenfileiramento administrativo o limpa. `AggregateId` mantém o suporte a IDs genéricos, armazenados como texto. No MongoDB, `Id` continua como UUID em `_id` e `EventType` como UUID. Os demais campos de controle são preservados.

**Migração necessária:** pare produtores, workers, dispatch manual e escritas de backoffice; faça backup e migre a tabela/coleção antes de iniciar a versão 6. Não misture workers 5.x e 6.x sobre os mesmos registros. O inicializador não renomeia campos nem adiciona colunas em tabelas existentes.

Use os scripts dos pacotes [PostgreSQL](src/MVFC.Outbox.PostgreSql/README.pt-BR.md#atualização-para-600), [MySQL](src/MVFC.Outbox.MySql/README.pt-BR.md#atualização-para-600), [MongoDB](src/MVFC.Outbox.MongoDB/README.pt-BR.md#atualização-para-600) ou [MongoDB EF Core](src/MVFC.Outbox.MongoDB.EntityFrameworkCore/README.pt-BR.md#atualização-para-600). Mapeamentos físicos próprios precisam de migrations equivalentes. Recompile consumidores e provedores personalizados usando os novos nomes; as propriedades antigas não são mantidas como aliases.

Configurações de tópicos, métodos `For`/`ForEach`/`To` e o header `outbox-topic-id` continuam iguais; esse header recebe `EventType`. No rollback, pare os processos, reverta os nomes e, no MongoDB, exporte e remova `ClaimedAtUtc` antes de voltar ao leitor antigo, que não aceita campos desconhecidos.

## Atualização para 5.0.0

- A concorrência padrão é **cinco slots por instância**, independente de `BatchSize`. Se dependia do antigo fallback para o lote, informe `MaxDegreeOfParallelism` explicitamente.
- Sem override, o lease é calculado: duas vezes a soma do maior timeout aplicável, confirmação e duas margens de relógio, com mínimo de dois minutos. Um heartbeat explícito pode exigir duração maior. Overrides de lease continuam sendo validados; não são corrigidos silenciosamente.
- A confirmação e a recuperação de renovação usam backoff próprio: janela inicial de 250 ms, crescimento exponencial, teto de dois segundos e jitter de 50–100%. `InitialRetryDelay` e `MaximumRetryDelay` controlam apenas o reagendamento das mensagens.
- Os ajustes técnicos ficam em `Outbox:Advanced` ou `options.Advanced` no builder. Propriedades e chaves antigas continuam aceitas e compartilham os mesmos valores. Conflitos entre formatos são rejeitados antes de iniciar o host.
- `Outbox__Advanced__ConfirmationTimeout=00:00:15` exemplifica o novo caminho por variável de ambiente. Não é necessária migração de dados ou schema por esta mudança de configuração. Configure o prazo do host e do orquestrador acima de `Advanced.ShutdownDrainTimeout`.

## Atualização para 4.0.0

O nome **persistência** identifica o componente que grava e consulta os registros da Outbox no banco. O fluxo anterior de execução foi removido: todos os dispatchers agora usam os mesmos escopos, controle de lease, recuperação da confirmação e drenagem no encerramento.

| API anterior | Versão 4.0.0 |
|---|---|
| `IOutboxStore` | `IOutboxPersistence` |
| `IOutboxExecutionStore` | `IOutboxExecutionPersistence : IOutboxPersistence` |
| `MongoOutboxStore` | `MongoOutboxPersistence` |
| `EntityFrameworkOutboxStore<TContext>` | `EntityFrameworkOutboxPersistence<TContext>` |
| `UseStore<T>()` / `HasStore` | `UsePersistence<T>()` / `HasPersistence` |
| Construção direta do dispatcher com transporte | Resolver pela DI ou fornecer persistência de execução e `IServiceScopeFactory` ao novo construtor |

As configurações integradas `UseMongoDB`, `UseMongoDBEntityFramework`, `UsePostgreSql` e `UseMySql` mantêm os nomes. Provedores personalizados usam `UsePersistence<MinhaPersistencia>()`. Implemente `IOutboxExecutionPersistence` para processamento automático ou manual, mesmo com a renovação desabilitada: a confirmação precisa ler o estado persistido. Apenas `ProducerOnly` pode usar um provedor que implemente somente `IOutboxPersistence`.

Recompile aplicações e provedores personalizados; os novos nomes públicos e a substituição do construtor quebram a compatibilidade de código e binários. Não é necessária migração de schema, mensagens, TTL ou retenção. O nome da métrica `outbox.store.operation.duration` permanece; sua tag `provider` acompanha os novos nomes das implementações, portanto ajuste dashboards que filtrem esses valores. Veja os [exemplos do pacote](src/MVFC.Outbox/README.pt-BR.md#persistência-personalizada-e-processamento-manual) e o [guia de execução](EXECUTION.pt-BR.md#compatibilidade-e-validação).

O processamento manual aplica `ConfirmationRetryAttempts` e retorna confirmações inconclusivas como `LostLeases`; não propaga mais a primeira exceção de confirmação do fluxo removido. O trabalho iniciado é drenado durante o cancelamento, e resultados definitivos podem ser confirmados antes do prazo de drenagem. A entrega continua at least once.

## Requisitos

- Aplicação destinada ao .NET 10 ou .NET 11.

- Um dos provedores de persistência: MongoDB Driver, MongoDB EF Core, PostgreSQL ou MySQL. Provedores personalizados precisam implementar `IOutboxExecutionPersistence` para processar; em `ProducerOnly`, basta `IOutboxPersistence`. Pub/Sub é necessário apenas para destinos de mensageria; handlers customizados são executados pela aplicação.

- Para desenvolver e executar o playground ou os testes de integração, use o SDK .NET 11 definido em [global.json](global.json).

  Para compilar os pacotes, também é necessário suporte ao target .NET 10. A CI instala apenas os SDKs 10 e 11; as ferramentas fixadas usam o roll-forward padrão de runtime. Mantenha o Docker em execução. Consulte o [guia do playground](playground/README.pt-BR.md) e a [configuração para contribuir](CONTRIBUTING.md).

## Contribuição

Consulte [CONTRIBUTING.md](CONTRIBUTING.md) para configurar o ambiente, executar o build com Cake e seguir os padrões de testes e cobertura. As versões das dependências ficam em [Directory.Packages.props](Directory.Packages.props).

## Licença

Distribuído sob a **Apache License 2.0**. Consulte as permissões, condições de redistribuição e limites de garantia e responsabilidade em [LICENSE](LICENSE).
