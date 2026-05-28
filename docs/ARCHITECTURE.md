# Architecture

This project models a long-running agent task as a durable server-side resource instead of a temporary HTTP response.

## Design principles

1. **Task ownership belongs to the worker.** The client can disconnect without canceling work.
2. **Streams are resumable delivery channels.** SSE carries ordered events; it does not own task lifecycle.
3. **Every recoverable event has a sequence id.** Clients persist `seq` and reconnect with `fromSeq`.
4. **Push notifications are asynchronous and durable.** State changes are written to an outbox before delivery.
5. **Tools are behind an MCP boundary.** The coordinator does not know how work is implemented.

## Runtime components

| Component | Responsibility |
|---|---|
| Coordinator | Demo A2A client that starts tasks and demonstrates disconnect/resubscribe behavior |
| Worker | Owns task lifecycle, event log, SSE streaming, push config, and tool orchestration |
| SQLite store | Persists task snapshots, replayable events, push configs, and notification deliveries |
| Outbox worker | Sends signed webhook notifications with retry/dead-letter behavior |
| Webhook receiver | Verifies JWTs, validates payload hashes, and rejects replayed `jti` values |
| MCP tools | Provide planning, step execution, and final report generation through a stable tool contract |
| Dashboard | Browser UI for simulating disconnect and reconnect recovery |

## Task lifecycle

```mermaid
stateDiagram-v2
    [*] --> submitted
    submitted --> working
    working --> input_required
    input_required --> working
    working --> completed
    working --> failed
    working --> canceled
    input_required --> canceled
    input_required --> failed
```

The state machine is enforced in `common/state_machine.py`. Invalid transitions raise an error before they can be stored.

## Resubscription sequence

```mermaid
sequenceDiagram
    participant C as Client
    participant W as Worker
    participant DB as SQLite Event Log
    participant O as Notification Outbox
    participant H as Webhook

    C->>W: POST /message:stream
    W->>DB: create task
    W-->>C: SSE snapshot
    W->>DB: append seq=1 working
    W-->>C: SSE seq=1
    W->>O: enqueue notification seq=1
    C-xW: client disconnects
    W->>DB: append seq=2 checkpoint
    W->>DB: append seq=3 checkpoint
    W->>DB: append seq=4 completed
    W->>O: enqueue notification seq=4
    O->>H: signed webhook POST
    H->>H: verify JWT + reject replay
    C->>W: POST /tasks/{id}:subscribe?fromSeq=1
    W->>DB: read events seq > 1
    W-->>C: replay seq=2,3,4
```

## Event log

Each event is stored in `task_events`:

```text
task_id | seq | response_json | created_at
```

`seq` is monotonic per task. Snapshots do not receive a sequence id because they are not replay cursors.

## Notification outbox

Webhook delivery uses a durable outbox table:

```text
id | task_id | seq | config_id | url | payload_json | status | attempts | next_attempt_at | last_error
```

Status values:

- `pending`
- `delivering`
- `delivered`
- `failed`
- `dead-lettered`

The worker writes notification intent first. A background loop drains due deliveries, signs the payload, sends the webhook, and updates delivery status.

## Security model

Each notification is signed with an HS256 JWT containing:

- `iss`
- `aud`
- `sub` = task id
- `jti` = replay nonce
- `exp` / `nbf` / `iat`
- `seq`
- `event_hash` = SHA-256 hash of the canonical payload

The webhook receiver verifies the token, recomputes the payload hash, and persists the `jti` until expiry.

## MCP boundary

The worker calls a tool gateway, not direct business logic. The gateway supports:

- local deterministic implementation for tests;
- remote MCP Streamable HTTP implementation for runtime integration.

This keeps the coordinator and worker orchestration decoupled from the actual work being performed.
