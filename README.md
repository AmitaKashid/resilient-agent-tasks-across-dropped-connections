# Resilient Agent Tasks Across Dropped Connections

**A production-shaped A2A/MCP agent runtime for long-running tasks that must survive broken client connections.**

Most agent demos assume the browser tab stays open until the task finishes. Real clients do not behave like that. Mobile apps go offline, vehicle networks hand over between cells, reverse proxies close idle streams, and laptops sleep while server-side work is still running.

This repository implements a practical recovery pattern: a coordinator starts a worker task over an A2A-style stream, the client disconnects, the worker keeps running, signed webhook notifications continue, and the client later resubscribes from the last sequence id to replay missed events.

## What makes it different

This is not a normal chatbot demo. It focuses on the reliability layer around agentic work:

- **Durable task ownership** — the worker owns task state; an SSE connection is only a delivery channel.
- **Replayable event log** — every streamed event gets a monotonic `seq` and is persisted in SQLite.
- **Task resubscription** — reconnect with `fromSeq=N` or `Last-Event-ID` to recover missed events.
- **JWT-signed push notifications** — state changes are delivered to a webhook with hash-bound JWTs.
- **Replay protection** — webhook `jti` values are stored durably and rejected on reuse.
- **Notification outbox** — webhook delivery is persisted, retried, and dead-lettered after repeated failure.
- **MCP tool boundary** — the worker calls task tools through a local or remote MCP-compatible gateway.
- **Observable execution points** — optional span-style tracing around task planning, tool calls, and report generation.
- **Browser dashboard** — simulate disconnect/reconnect visually without needing to read logs.

## Architecture

```mermaid
flowchart LR
    Browser[Dashboard / Demo Client] -->|start task| Worker[Worker Agent]
    Coordinator[Coordinator Agent] -->|A2A message:stream| Worker
    Worker -->|SSE events seq=1..N| Browser
    Worker -->|persist task + event log| Store[(SQLite)]
    Worker -->|enqueue notification| Outbox[(Notification Outbox)]
    Outbox -->|JWT-signed POST + retry| Webhook[Client Webhook]
    Webhook -->|durable jti replay check| Replay[(Replay Store)]
    Worker -->|local or remote tools/call| MCP[MCP Tool Server]
    Browser -->|tasks/{id}:subscribe?fromSeq=N| Worker
```

The central rule: **task lifecycle and stream lifecycle are separate**. Closing the stream never cancels the server-side task.

## Repository layout

```text
src/resilient_agents/
  common/          Shared models, settings, SSE encoder, security, tracing, state machine
  worker/          A2A-style worker, durable store, executor, MCP gateway, notification outbox
  coordinator/     Demo coordinator for start/drop/resubscribe flows
  webhook/         Client webhook receiver with JWT verification and durable replay protection
  mcp_tools/       MCP tool server plus deterministic local tool implementation
  frontend/        FastAPI static server for the browser dashboard

frontend/          Dashboard HTML/CSS/JS
scripts/           Local runner and CLI disconnect/reconnect demo
docs/              API, architecture, and operational notes
tests/             Persistence, event replay, state machine, JWT, outbox, MCP contract tests
```

## Run locally

```bash
python -m venv .venv
source .venv/bin/activate   # Windows: .venv\Scripts\activate
python -m pip install -e ".[dev]"
cp .env.example .env
```

Start the services:

```bash
./scripts/run_local.sh
```

Open the dashboard:

```text
http://localhost:8080
```

Or run the CLI recovery demo:

```bash
python scripts/demo_client.py --disconnect-after 3 --offline-seconds 1.2
```

Expected flow:

1. the client opens `/message:stream`;
2. the worker creates a durable task and streams events;
3. the client intentionally disconnects;
4. the worker continues execution server-side;
5. state changes are written to the notification outbox;
6. the outbox worker delivers JWT-signed webhooks;
7. the client reconnects through `/tasks/{id}:subscribe?fromSeq=N`;
8. missed events are replayed before live streaming continues.

## Run with Docker Compose

```bash
docker compose up --build
```

Then open:

```text
http://localhost:8080
```

The Docker stack includes the worker, webhook receiver, coordinator, frontend, and a persistent `resilient-runtime` volume for SQLite stores.

## Key APIs

| Endpoint | Purpose |
|---|---|
| `GET /.well-known/agent-card.json` | Worker capability discovery |
| `POST /message:stream` | Create a task and stream replayable SSE events |
| `POST /tasks/{id}:subscribe?fromSeq=N` | Reconnect and recover missed events |
| `GET /tasks/{id}` | Fetch the current task snapshot |
| `GET /tasks/{id}/events?fromSeq=N` | Fetch missed events without opening SSE |
| `GET /tasks/{id}/checkpoint` | Get latest sequence, state, artifact count, and recovery metadata |
| `POST /tasks/{id}/pushNotificationConfigs` | Register a webhook callback |
| `GET /admin/notification-outbox` | Inspect pending/delivered/dead-lettered notifications |
| `POST /admin/notification-outbox:drain` | Manually drain due notification deliveries |
| `POST /webhooks/a2a` | Receive signed worker notifications |

Full request/response examples are in [`docs/API.md`](docs/API.md).

## MCP tool modes

The worker supports two tool gateway modes:

```env
TOOL_GATEWAY_MODE=local
TOOL_GATEWAY_MODE=remote
```

`local` uses deterministic functions with the same contract as the MCP tools. This keeps tests reproducible.

`remote` uses the MCP Python SDK with Streamable HTTP and calls:

- `plan_resilient_task`
- `execute_resilient_step`
- `compile_resilient_report`

Run the MCP tool server separately:

```bash
python -m resilient_agents.mcp_tools.server
```

Then configure:

```env
TOOL_GATEWAY_MODE=remote
MCP_SERVER_URL=http://localhost:8002/mcp
```

## Tests

```bash
pytest -q
```

The test suite covers:

- valid and invalid state transitions;
- durable task/event persistence;
- reconnect and replay semantics;
- snapshot behavior;
- push config persistence;
- notification outbox retry and dead-letter behavior;
- JWT signing, hash binding, wrong audience/issuer rejection, expiration, and replay protection;
- MCP tool contract stability.

## Why this pattern matters

This architecture earns its complexity when the task is longer-lived than the connection:

- mobile AI assistants on unstable networks;
- in-vehicle assistants during connectivity handover;
- long-running research or analytics jobs;
- human-in-the-loop agent workflows paused in `input-required`;
- enterprise copilots where progress must be auditable and recoverable.

It is intentionally unnecessary for short synchronous prompts where a normal HTTP response is enough.

## Production hardening roadmap

The repository already includes durable SQLite persistence, replayable events, webhook retry, and remote MCP mode. For production, the next steps would be:

- replace SQLite with Postgres for multi-worker deployments;
- use row-level task authorization and tenant isolation;
- add distributed locks or a queue for exactly-once executor ownership;
- run the notification outbox as a separate worker process;
- export OpenTelemetry traces to a collector;
- add idempotency keys to task creation;
- add authentication to admin endpoints;
- add rate limits for webhook registration and replay reads.

## License

MIT
