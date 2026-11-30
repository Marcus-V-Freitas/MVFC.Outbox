# Observação das entregas Pub/Sub

[English](README.pubsub.md)

Inicie o [playground Aspire](README.pt-BR.md) e abra o Scalar de qualquer API. No **pubsub-subscriber**, GET **/messages** mostra subscription, ID da mensagem no broker e payload decodificado das últimas 100 entregas. Use **pubsub-ui** para inspecionar tópicos e subscriptions.

POST /orders envia três mensagens pelo broker: orders-created, orders-audited e customers-registered. O quarto registro da Outbox executa ProcessOrderHandler localmente. Use GET /orders para consultar seu efeito.

O observador retorna HTTP 204 para confirmar entregas push. O histórico fica em memória e é apagado ao reiniciar. Ele mostra as entregas pelo broker. O handler que usa o banco mostra como gravar um efeito de negócio e evitar duplicações quando a mensagem é entregue novamente.
