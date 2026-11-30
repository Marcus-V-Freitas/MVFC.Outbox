# Security

Report vulnerabilities privately through the repository owner's GitHub profile. Do not include credentials or customer payloads in public issues.

For Pub/Sub, use Application Default Credentials and workload identity in production. Explicitly select `EmulatorDetection.ProductionOnly` where emulator environment variables must be rejected. Keep schema provisioning credentials separate from the runtime principal. The runtime needs data access and Pub/Sub publication when that transport is configured; handler-only applications do not need Google credentials. Provisioning additionally needs DDL or topic creation when enabled.

Payloads are JSON snapshots and can contain sensitive data. Apply database encryption, access controls and retention appropriate to the application. Pending and failed messages are retained until an explicit operational decision. Persisted error codes contain exception types only; restrict access to application logs, which may include broker diagnostics.

The compose configuration is for local development. Exposed ports and example passwords are not production settings.
