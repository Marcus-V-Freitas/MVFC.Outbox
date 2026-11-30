# Pub/Sub delivery observation

[Português](README.pubsub.pt-BR.md)

Start the [Aspire playground](README.md) and open Scalar on any API. In **pubsub-subscriber**, GET **/messages** shows subscription, broker message ID and decoded payload for the last 100 deliveries. Use **pubsub-ui** to inspect topics and subscriptions.

POST /orders produces three broker deliveries: orders-created, orders-audited and customers-registered. The fourth Outbox record runs ProcessOrderHandler locally. Use GET /orders to see its effect.

The observer acknowledges push deliveries with HTTP 204. Restarting it clears its in-memory history. It shows deliveries through the broker. The database-backed handler shows how to save a business effect and prevent duplicates when the message is delivered again.
