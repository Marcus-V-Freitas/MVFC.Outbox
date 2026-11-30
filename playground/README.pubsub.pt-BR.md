# Observação das entregas Pub/Sub

[English](README.pubsub.md)

Inicie o [playground Aspire](README.pt-BR.md) e use o Scalar de qualquer API. No **pubsub-subscriber**, GET **/messages** mostra subscription, ID da mensagem no broker e payload decodificado das últimas 100 entregas. Use **pubsub-ui** para inspecionar tópicos e subscriptions.

POST /orders produz três entregas pelo broker: orders-created, orders-audited e customers-registered. A quarta intenção chama ProcessOrderHandler localmente; GET /orders mostra seu efeito.

O observador confirma entregas push com HTTP 204. Reiniciá-lo limpa o histórico em memória. Ele demonstra a fronteira com o broker; o handler apoiado no banco demonstra um efeito de negócio durável e idempotente.
