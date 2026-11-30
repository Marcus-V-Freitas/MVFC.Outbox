# Pub/Sub delivery observation

[Português](README.pubsub.pt-BR.md)

Start the [Aspire playground](README.md) and use any API's Scalar UI. In **pubsub-subscriber**, GET **/messages** shows subscription, broker message ID and decoded payload for the last 100 deliveries. Use **pubsub-ui** to inspect topics and subscriptions.

POST /orders produces three broker deliveries: orders-created, orders-audited and customers-registered. The fourth intent invokes ProcessOrderHandler locally; GET /orders shows its effect.

The observer acknowledges push deliveries with HTTP 204. Restarting it clears its in-memory history. It demonstrates the broker boundary; the database-backed handler demonstrates a durable, idempotent business effect.
