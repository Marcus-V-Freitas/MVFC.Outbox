# Playground Aspire

[English](README.md)

Na raiz do repositório, execute o comando abaixo com o SDK definido em global.json e o Docker em execução:

    dotnet run --project playground/MVFC.Outbox.Playground.AppHost

Abra o dashboard exibido pelo Aspire. Nos recursos **mongo-api**, **mongoef-api** ou **postgres-api**, acesse **/scalar/v1** para executar os exemplos. O AppHost usa MVFC.Aspire.Helpers para o replica set Mongo e o emulador Pub/Sub.

## Recursos

| Recurso | Responsabilidade |
| --- | --- |
| mongo-api / mongo-worker | [Driver nativo](MVFC.Outbox.Playground.MongoDB/Program.cs); compartilham uma base Mongo |
| mongoef-api / mongoef-worker | [Mongo EF Core](MVFC.Outbox.Playground.MongoDB.EntityFrameworkCore/Program.cs); contexto e base próprios |
| postgres-api / postgres-worker | [PostgreSQL EF Core](MVFC.Outbox.Playground.PostgreSql/Program.cs); contexto da aplicação |
| pubsub | Emulador, três tópicos e subscriptions push |
| pubsub-subscriber | Observador das últimas 100 entregas em GET /messages |
| pubsub-ui | Inspeção de tópicos e subscriptions |
| mongo / postgres | Bancos com volumes persistentes |

São **três exemplos de aplicação**, cada um com um Program para seu provedor. O Aspire inicia duas instâncias de cada aplicação: uma API com Outbox__Mode=ProducerOnly e um worker com Outbox__Mode=ConsumerProducer. O worker também expõe rotas HTTP porque executa a mesma aplicação.

Cada worker usa a mesma pipeline para renovação do lease, recuperação da confirmação e drenagem no encerramento. As APIs apenas gravam mensagens na transação de negócio. Veja o [guia de execução](../EXECUTION.pt-BR.md) e a [migração para 4.0.0](../README.pt-BR.md#atualização-para-400).

Envie requisições aos recursos **-api**. Os exemplos são escolhidos pela API; não há seletor de cenário por argumentos de console.

```mermaid
flowchart LR
    Request[HTTP] --> API[API do provedor]
    API -->|Uma transação: entidades + intenções| Database[(Base da aplicação)]
    Database --> Worker[Worker do provedor]
    Worker --> PubSub[Emulador Pub/Sub]
    PubSub --> Subscriber[Observador de entregas]
    Worker --> Handler[ProcessOrderHandler]
    Handler -->|Efeito de negócio + recibo| Database
```

## Exemplos em cada API

| Requisição | Demonstração |
| --- | --- |
| POST /orders | For: Order para dois tópicos e um handler; Customer para outro tópico |
| POST /orders/batch | ForEach: os mesmos destinos em lote, numa transação |
| POST /customers | Outra entidade publicada independentemente |
| GET /orders | Pedidos, Processed e ProcessingCount |
| GET /outbox | GUIDs dos destinos, status numéricos e tentativas |

Use o arquivo da API escolhida. Os endereços já correspondem às portas dos perfis de inicialização:

- [MongoDB](MVFC.Outbox.Playground.MongoDB/mongo.http): https://localhost:7201 (HTTP: 5201).

- [MongoDB EF Core](MVFC.Outbox.Playground.MongoDB.EntityFrameworkCore/mongoef.http): https://localhost:7202 (HTTP: 5202).

- [PostgreSQL](MVFC.Outbox.Playground.PostgreSql/postgres.http): https://localhost:7203 (HTTP: 5203).

O Aspire usa o perfil https das APIs. Os workers usam portas dinâmicas para evitar conflitos. Para HTTPS local, confie no certificado de desenvolvimento com `dotnet dev-certs https --trust`.

Pause um worker pelo dashboard e envie um pedido à API correspondente. GET /outbox mostra quatro registros pendentes na Outbox. Inicie o worker e acompanhe os status processados. GET /orders mostra ProcessingCount = 1; o subscriber recebe três mensagens pelo broker.

O quarto registro executa o handler local, sem passar pelo Pub/Sub.

## Configuração

Os arquivos mostram apenas opções básicas. O worker usa cinco slots por instância e a biblioteca calcula os leases. Overrides técnicos são opcionais em `Outbox:Advanced`; o AppHost usa `Outbox__Advanced__BacklogSamplingInterval` para habilitar um coletor por base. Veja a [referência](../README.pt-BR.md#operação-padrões-e-backoffice).

Os tópicos ficam em **Outbox:Topics**: [Mongo](MVFC.Outbox.Playground.MongoDB/appsettings.mongo.json), [Mongo EF](MVFC.Outbox.Playground.MongoDB.EntityFrameworkCore/appsettings.mongoef.json) e [PostgreSQL](MVFC.Outbox.Playground.PostgreSql/appsettings.postgres.json).

A configuração define somente GUID → tópico físico:

| GUID | Tópico |
| --- | --- |
| 78214bd7-451a-4896-88be-08d7fcfdc32a | orders-created |
| 3b914e8e-e144-4f70-a520-e7d30dbe5bca | orders-audited |
| cba725ac-b030-44f0-943a-0500131d3344 | customers-registered |

O GUID **a6d21ecc-9cd9-4486-8174-e7f3cae7acb8** fica em Outbox:HandlerRoutes, associado ao alias order. Ele seleciona ProcessOrderHandler. Cada enfileiramento cria um registro independente na Outbox. O mesmo Order gera três registros com o mesmo AggregateId, AggregateType e payload.

O AppHost fornece conexões, endereço do emulador e modo de cada processo. Appsettings usa **EmulatorOrProduction**, do Google; a variável PUBSUB_EMULATOR_HOST seleciona o emulador. O AppHost cria tópicos e subscriptions. Por isso, AutoProvision fica false nas aplicações.

Em produção, crie esses recursos pela infraestrutura e forneça as credenciais de produção.

O [AppHost](MVFC.Outbox.Playground.AppHost/AppHost.cs) define os recursos e as dependências. Sua [configuração local](MVFC.Outbox.Playground.AppHost/appsettings.json) contém a credencial de demonstração do PostgreSQL. Para substituir valores por ambiente, use a convenção do .NET:

    Outbox__Topics__78214bd7-451a-4896-88be-08d7fcfdc32a=orders-created
    Outbox__PubSub__EmulatorDetection=EmulatorOrProduction

## Seu próprio contexto e handler

**O DbContext é da aplicação.** Os exemplos EF registram ApplicationDbContext com AddDbContext, mapeiam as entidades e chamam `model.AddOutboxTable()` (PostgreSQL) ou `model.AddOutboxCollection()` (MongoDB EF Core). Cada requisição prepara entidades e mensagens nesse contexto, chama SaveChangesAsync e confirma tudo na mesma transação.

No driver nativo, use MongoOutboxSession para associar explicitamente a sessão à Outbox.

ProcessOrderHandler atualiza o pedido e grava um recibo identificado por MessageId na mesma transação. Se a mensagem for entregue novamente, ele consulta o recibo antes de aplicar o efeito.

A entrega é pelo menos uma vez, então efeitos externos, como chamadas HTTP, precisam de sua própria estratégia para evitar efeitos duplicados (idempotência).

Para facilitar o uso local, o playground cria o schema ao iniciar, expõe endpoints de inspeção e mantém o histórico do subscriber em memória. Em produção, use migrações/deploy de schema, endpoints operacionais autenticados e subscriber durável.

Os volumes dos bancos preservam os dados entre execuções.

As bibliotecas suportam .NET 10 e .NET 11. Os executáveis Aspire usam .NET 10 para ter um único alvo de inicialização por projeto.

## Onde encontrar cada parte

Cada API configura seus próprios serviços e endpoints, sem uma camada compartilhada entre provedores:

| Arquivo | Responsabilidade |
|---|---|
| Program.cs | Ordem de inicialização e mapeamento das rotas |
| Extensions/PlaygroundInitializationExtensions.cs | Configuração, DI e inicialização do schema local |
| Endpoints/OrderEndpoints.cs | Pedido único, lote e consulta de pedidos |
| Endpoints/CustomerEndpoints.cs | Publicação independente de clientes |
| Endpoints/OutboxEndpoints.cs | Consulta dos registros gravados na Outbox |
| SampleModels.cs / Models | Entidades e contratos HTTP dos exemplos |
| ApplicationDbContext.cs | Modelo da aplicação nos provedores EF |
| ProcessOrderHandler.cs | Efeito customizado e recibo de idempotência |

Exemplo PostgreSQL: [inicialização](MVFC.Outbox.Playground.PostgreSql/Extensions/PlaygroundInitializationExtensions.cs), [endpoints](MVFC.Outbox.Playground.PostgreSql/Endpoints/OrderEndpoints.cs), [contexto](MVFC.Outbox.Playground.PostgreSql/ApplicationDbContext.cs) e [handler](MVFC.Outbox.Playground.PostgreSql/ProcessOrderHandler.cs).

Mongo e Mongo EF seguem a mesma organização. O subscriber separa sua inicialização e os endpoints de recebimento da mesma forma.

A criação do schema usa IOutboxSchemaInitializer por DI, sem um executável separado. EnsureCreated facilita a configuração local do playground; em produção, use migrations.

No Mongo EF, os tipos estão separados em [Models](MVFC.Outbox.Playground.MongoDB.EntityFrameworkCore/Models/Order.cs), um arquivo por tipo; nos demais exemplos, estão em SampleModels.cs.
