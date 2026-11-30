# MVFC.Outbox

> 🇺🇸 [Read in English](README.md)

[![CI](https://github.com/Marcus-V-Freitas/MVFC.Outbox/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/Marcus-V-Freitas/MVFC.Outbox/actions/workflows/ci.yml)
[![codecov](https://codecov.io/gh/Marcus-V-Freitas/MVFC.Outbox/branch/main/graph/badge.svg)](https://codecov.io/gh/Marcus-V-Freitas/MVFC.Outbox)
[![License](https://img.shields.io/badge/license-Apache--2.0-blue)](LICENSE)
![Platform](https://img.shields.io/badge/.NET-10%20%7C%2011-blue)

[Playground](./playground/README.pt-BR.md) · [Build e testes](./CONTRIBUTING.md)

Grave uma intenção de trabalho na mesma transação do negócio. Depois do commit, a Outbox encaminha a mensagem ao **Pub/Sub** ou a um **handler C# tipado**, conforme o destino salvo.

| Chamada | Destino | Quando fica Processed |
|---|---|---|
| `publisher.For(message).To(topicId)` | Transporte, inicialmente GCP Pub/Sub via Wolverine (aceita um ou mais `topicIds`) | Após aceitação do broker |
| `publisher.For(message).ToHandler(routeId)` | Seu `IOutboxHandler<T>` resolvido por DI (aceita um ou mais `routeIds`) | Após o handler concluir com sucesso |
| `publisher.ForEach(messages)` | Lote para qualquer um dos destinos | Cada mensagem tem seu próprio resultado |

## Visão geral da arquitetura

A aplicação é dona da transação de negócio; a biblioteca gerencia apenas o registro explícito da Outbox e seu ciclo de entrega. Existe uma única fila durável (o banco configurado para a Outbox).

```mermaid
flowchart TB
    App[Transação da aplicação] --> Core[MVFC.Outbox]
    Core --> Store[IOutboxStore]
    Store --> EF[Adaptador EF compartilhado]
    Store --> Driver[Adaptador MongoDB Driver]
    EF --> PG[PostgreSQL]
    EF --> MySQL[MySQL]
    EF --> MongoEF[MongoDB EF Core]
    Driver --> Mongo[(MongoDB)]
    MongoEF --> Mongo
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

No **appsettings da aplicação que usa a biblioteca**, carregado pelo host e passado a `AddOutbox`. O playground tem seu próprio [appsettings.json](./playground/MVFC.Outbox.Playground.PostgreSql/appsettings.postgres.json).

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

**Sim. Esse é o caminho para confirmar negócio e Outbox juntos.** Registre seu contexto e informe seu tipo ao provedor:

```csharp
using MVFC.Outbox.DependencyInjection;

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
model.AddOutbox().ToTable("outbox");
```

Exemplo executável: [PlaygroundDbContext](./playground/MVFC.Outbox.Playground.PostgreSql/ApplicationDbContext.cs).

Use o overload genérico com o **mesmo contexto do escopo**, mapeie a Outbox e confirme a escrita:

```csharp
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

No EF, `EnqueueAsync` retorna `Staged`. Sem `SaveChangesAsync`/commit, o trabalho não foi confirmado. O worker usa outro escopo de DI e só observa transações confirmadas. Os overloads sem `<MyAppContext>` usam um contexto exclusivo da Outbox e não tornam atômica uma escrita de negócio feita em outro contexto.

## Quais IDs devo usar?

| Identidade | Exemplo | Quem define |
|---|---|---|
| `AggregateId` | `order.Id`, `invoice.Number` ou `customer.Id` | Seletor de `MapAggregate`; aceita `Guid`, `string`, `long`, etc. |
| `AggregateType` / `MessageType` | `order` | Alias estável de `MapAggregate`, independente do nome do assembly CLR |
| `MessageId` | `d3408a20-9b82-4c01-900f-b44f33b03e90` | Gerado por mensagem; opcionalmente informado por `WithMessageIds` |
| `TopicId` / `RouteId` | GUIDs dos mapas acima | Configuração da aplicação, reutilizada nas mensagens |

```csharp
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

O número de IDs explícitos deve ser igual ao total de mensagens geradas (`entidades × destinos`); IDs vazios ou repetidos no lote são rejeitados. O mesmo `AggregateId` pode aparecer em mensagens diferentes. Um `MessageId` estável identifica redelivery; um novo enqueue com ID já persistido não é um upsert.

## Múltiplos tópicos, override de projeto e atributos customizados

`OutboxMessageBuilder` é imutável. `.To(...)` e `.ToHandler(...)` aceitam um ou mais GUIDs de destino (`params IEnumerable<Guid>`), e `WithProjectId` / `WithAttributes` personalizam metadados por operação:

```csharp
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

* `WithAttributes` faz snapshot do dicionário na chamada; alterações posteriores no dicionário original não afetam o builder. `WithAttributes(null)` limpa os atributos e `WithProjectId(null)` restaura o projeto padrão.
* Chaves de atributos não podem ser vazias, valores não podem ser `null` e as chaves reservadas da biblioteca não podem ser sobrescritas: `outbox-message-id`, `outbox-topic-id`, `aggregate-id`, `aggregate-type`, `schema-version`.
* `WithProjectId` sobrescreve apenas o projeto GCP de destino; o nome do tópico continua vindo de `Outbox:Topics[GUID]`, usando as mesmas credenciais/emulador configurados. Handlers também recebem `context.ProjectId` e `context.Attributes`.

## Handler ou Pub/Sub

Registre `Handle<TMessage, THandler>()` no processo que executa o worker, depois de `MapAggregate`. O produtor pode apenas gravar tarefas, sem referenciar a classe do handler. Cada execução recebe mensagem tipada, `MessageId`, `RouteId`, agregado, `Attempt`, `ProjectId`, `Attributes` e `CancellationToken`, em um escopo DI exclusivo.

Para publicar no broker, configure também `UseGcpPubSub` e utilize `.To(topicId)`. Para executar o handler, utilize `.ToHandler(routeId)`. O campo numérico `DestinationKind` (`Transport = 0`, `Handler = 1`) persiste essa escolha: uma rota ou handler ausente estaciona a tarefa em erro terminal, sem redirecionar para o broker.

`ProducerOnly()` apenas grava. `ConsumerProducer()` também executa o worker e a limpeza. Google `EmulatorOrProduction` usa `PUBSUB_EMULATOR_HOST=localhost:8085`; sem essa variável, utiliza produção com ADC. Veja o [exemplo Pub/Sub](./playground/README.pubsub.pt-BR.md) e [MVFC.Outbox](./src/MVFC.Outbox/README.pt-BR.md) para um exemplo completo de handler.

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
* No fluxo normal, `Pending` precede `Error`, ordenados por maior prioridade, menor tempo de fila e ID. Nos ciclos reservados de retry, registros `Error` elegíveis precedem `Pending`.
* Falhas reiniciam o tempo de fila e agendam nova tentativa com jitter exponencial (50%–100% do atraso limitado). Mensagens que atingem `MaximumAttempts` permanecem disponíveis para backoffice.
* A entrega é **pelo menos uma vez**. Consumidores e handlers precisam tratar deduplicação por `MessageId` / `outbox-message-id`. O [handler do playground](./playground/MVFC.Outbox.Playground.PostgreSql/ProcessOrderHandler.cs) grava efeito e recibo de idempotência na mesma transação.
* MongoDB usa TTL nativo (`ExpiresAtUtc`, `expireAfterSeconds: 0`) para registros `Processed`; SQL utiliza limpeza limitada por lote.

## Operação, padrões e backoffice

Todas as 20 propriedades de [OutboxOptions](src/MVFC.Outbox/Configuration/OutboxOptions.cs) são vinculadas à seção `Outbox` da configuração. Os padrões abaixo são usados quando a propriedade é omitida.

| Configuração | Padrão | Efeito |
|---|---|---|
| `Mode` | `ProducerOnly` | Grava publicações na base. `ConsumerProducer` também inicia processamento e limpeza. |
| `Topics` | `{}` | GUID do destino → nome físico do tópico no broker. Apenas o GUID é persistido. |
| `HandlerRoutes` | `{}` | GUID do destino → alias estável do agregado registrado com `MapAggregate`, como `order`. |
| `BatchSize` | `100` | Máximo de mensagens reservadas entre todas as janelas de processamento de um ciclo. |
| `MaxDegreeOfParallelism` | `null` | Máximo de operações simultâneas por dispatcher; `null` usa `BatchSize`. Não garante ordenação nem limita a concorrência entre réplicas. |
| `ConfirmationTimeout` | `00:00:10` | Timeout cooperativo para persistir o resultado do processamento; também reserva essa margem dentro do lease. |
| `BacklogSamplingInterval` | `null` | Intervalo de coleta de snapshots do backlog; `null` desabilita a coleta. Habilite apenas um coletor por base compartilhada, inclusive no modo `ProducerOnly`. |
| `MaximumEnqueueBatchSize` | `1000` | Máximo de mensagens (`entidades × destinos`) aceitas em uma requisição de enfileiramento. |
| `MaximumPayloadBytes` | `1000000` | Bytes do payload JSON UTF-8 por mensagem; os metadados do broker ocupam espaço adicional. |
| `MaximumAttempts` | `10` | Falhas persistidas, incluindo a primeira, antes de interromper os retries automáticos. A mensagem permanece disponível para backoffice. |
| `FreshBatchesBeforeRetry` | `4` | Ciclos priorizando mensagens novas antes de um ciclo priorizando retries; o prazo do retry precisa ter vencido. |
| `PollInterval` | `00:00:01` | Intervalo entre ciclos do worker, inclusive após falhas. |
| `LeaseDuration` | `00:02:00` | Duração da reserva exclusiva. Uma reserva abandonada volta a ser elegível após expirar. |
| `PublishTimeout` | `00:00:30` | Timeout cooperativo da publicação por mensagem; não cancela o token do worker. |
| `HandlerTimeout` | `00:00:30` | Timeout cooperativo do handler customizado por mensagem; não cancela o token do worker. |
| `InitialRetryDelay` | `00:00:05` | Janela inicial do retry exponencial. O jitter sorteia um atraso entre 50% e 100% da janela. |
| `MaximumRetryDelay` | `00:15:00` | Limite superior da janela de retry exponencial, antes do jitter. |
| `ProcessedRetention` | `7.00:00:00` | Retenção de mensagens processadas com sucesso, contada da conclusão. Não expira mensagens pendentes ou com erro. |
| `CleanupInterval` | `00:05:00` | Intervalo entre varreduras do worker para limpar mensagens processadas expiradas, em todos os provedores. |
| `CleanupBatchSize` | `1000` | Máximo de registros removidos por varredura do worker. O TTL nativo do MongoDB atua independentemente desse limite. |

Quantidades e durações devem ser positivas; propriedades anuláveis aceitam `null`. Use `hh:mm:ss` para durações e `d.hh:mm:ss` para dias. `MaximumRetryDelay` deve ser maior ou igual a `InitialRetryDelay`. Configure `LeaseDuration > PublishTimeout + ConfirmationTimeout`; quando houver rotas de handlers, também é necessário `LeaseDuration > HandlerTimeout + ConfirmationTimeout`. Os timeouts dependem de a operação respeitar o cancelamento; não interrompem à força um handler ou uma operação em andamento que ignore o token.

Exemplo completo de `appsettings`, correspondente aos três playgrounds: `ProducerOnly` e cinco operações simultâneas são escolhas explícitas neste exemplo; o padrão da biblioteca para concorrência é `null`. É obrigatório configurar ao menos um tópico ou uma rota de handler, com GUIDs não vazios e valores preenchidos.

```json
{
  "Outbox": {
    "Mode": "ProducerOnly",
    "BatchSize": 100,
    "MaxDegreeOfParallelism": 5,
    "ConfirmationTimeout": "00:00:10",
    "BacklogSamplingInterval": null,
    "MaximumEnqueueBatchSize": 1000,
    "MaximumPayloadBytes": 1000000,
    "MaximumAttempts": 10,
    "FreshBatchesBeforeRetry": 4,
    "PollInterval": "00:00:01",
    "LeaseDuration": "00:02:00",
    "PublishTimeout": "00:00:30",
    "HandlerTimeout": "00:00:30",
    "InitialRetryDelay": "00:00:05",
    "MaximumRetryDelay": "00:15:00",
    "ProcessedRetention": "7.00:00:00",
    "CleanupInterval": "00:05:00",
    "CleanupBatchSize": 1000,
    "Topics": {
      "78214bd7-451a-4896-88be-08d7fcfdc32a": "orders-created",
      "3b914e8e-e144-4f70-a520-e7d30dbe5bca": "orders-audited",
      "cba725ac-b030-44f0-943a-0500131d3344": "customers-registered"
    },
    "HandlerRoutes": {
      "a6d21ecc-9cd9-4486-8174-e7f3cae7acb8": "order"
    },
    "PubSub": {
      "ProjectId": "outbox-playground",
      "EmulatorDetection": "EmulatorOrProduction",
      "AutoProvision": false
    }
  }
}
```

`Database` e `PubSub` nos playgrounds pertencem à configuração dos provedores, não a `OutboxOptions`. O AppHost do Aspire configura o modo dos workers e habilita a coleta de backlog em uma API por base. Para sobrescrever opções por variáveis de ambiente, substitua `:` por `__`: por exemplo, `Outbox__PublishTimeout=00:00:45` ou `Outbox__Topics__78214bd7-451a-4896-88be-08d7fcfdc32a=orders-created`.

Use `OutboxAdministration` para consultar erros e reenfileirar mensagens após corrigir a causa raiz (proteja qualquer endpoint exposto com autorização e auditoria da aplicação):

```csharp
var errors = await administration.GetErrorsAsync(100, cancellationToken);
var requeued = await administration.RequeueAsync(messageId, cancellationToken);
```

### Ordem de implantação e schema

1. Crie o banco de dados e configure as credenciais.
2. Resolva `IOutboxSchemaInitializer` em um escopo DI e execute `InitializeAsync` em uma etapa única de deploy (com credencial DDL).
3. Suba produtores e réplicas `ConsumerProducer`.

Cada pacote de persistência oferece um helper `Add*OutboxSchema` dedicado para tarefas de deploy sem iniciar worker; veja os detalhes e scripts de migração no README de cada provedor abaixo.

## Namespaces principais

| Namespace | Principais tipos |
|---|---|
| `MVFC.Outbox.Aggregates` | `AggregateMapping`, `AggregateRegistry` |
| `MVFC.Outbox.Configuration` | `OutboxBuilder`, `OutboxOptions`, `OutboxMode` |
| `MVFC.Outbox.DependencyInjection` | Extensão `AddOutbox` |
| `MVFC.Outbox.Publishing` | `IOutboxPublisher`, `For`/`ForEach`, `OutboxMessageBuilder`, `OutboxReceipt`, `OutboxWriteState` |
| `MVFC.Outbox.Messages` | `OutboxMessage`, `OutboxStatus`, `OutboxDestinationKind` |
| `MVFC.Outbox.Handlers` | `IOutboxHandler<T>`, `OutboxHandlerContext<T>` |
| `MVFC.Outbox.Persistence` | `IOutboxStore`, `IOutboxSchemaInitializer` |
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

`PublishTimeout` e `HandlerTimeout` cancelam o token da mensagem, independentemente do token de encerramento do worker. Um timeout individual não encerra o worker. Uma operação cancelada pode ser reagendada após a gravação do resultado com lease válido; o shutdown deixa o trabalho não confirmado recuperável após a expiração do lease.

O dispatcher aguarda todas as operações já iniciadas antes de sair da janela de processamento, inclusive quando o shutdown interrompe a confirmação de resultados. Novas reservas param quando o token do host é cancelado. O prazo de encerramento do host e o término forçado do processo continuam sendo limites externos para a conclusão graciosa.

O cancelamento é cooperativo: handlers precisam propagar o token recebido às operações de I/O. A API de envio inline do Wolverine não expõe cancelamento para um envio já iniciado; por isso, a biblioteca aguarda seu término real. Configure timeouts adequados no cliente subjacente. Um timeout não comprova falha ou rollback de um efeito externo. Mantenha os efeitos idempotentes pelo ID estável da mensagem, especialmente quando a execução puder ultrapassar o lease.

## Requisitos

- Aplicação consumidora direcionada a .NET 10 ou .NET 11.
- Um dos provedores de persistência: MongoDB Driver, MongoDB EF Core, PostgreSQL ou MySQL. Pub/Sub é necessário apenas para destinos de mensageria; handlers customizados são executados pela aplicação.
- Para desenvolver, executar o playground ou os testes de integração: SDK .NET 11 conforme [global.json](global.json), suporte ao target .NET 10 para compilar os pacotes e Docker em execução. Consulte o [guia do playground](playground/README.pt-BR.md).

## Contribuição

Consulte [CONTRIBUTING.md](CONTRIBUTING.md) para preparar o ambiente, executar o build com Cake e seguir os padrões de testes e cobertura. As versões das dependências são centralizadas em [Directory.Packages.props](Directory.Packages.props).

## Licença

Distribuído sob a **Apache License 2.0**. O texto completo, incluindo permissões, condições de redistribuição e limitações de garantia e responsabilidade, está em [LICENSE](LICENSE).
