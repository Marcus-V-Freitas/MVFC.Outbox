# Pub/Sub delivery observation

[Português](README.pubsub.pt-BR.md)

Start the [Aspire playground](README.md) and open Scalar on any API. In **pubsub-subscriber**, GET **/messages** shows subscription, broker message ID and decoded payload for the last 100 deliveries. Use **pubsub-ui** to inspect topics and subscriptions.

POST /orders sends three messages through the broker: orders-created, orders-audited and customers-registered. The fourth Outbox record runs ProcessOrderHandler locally. Use GET /orders to see its effect.

The observer returns HTTP 204 to acknowledge push deliveries. Its history stays in memory and is cleared when it restarts. It shows deliveries through the broker. The database-backed handler shows how to save a business effect and prevent duplicates when the message is delivered again.
