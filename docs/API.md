# API Reference

Default local URLs:

```text
Worker:      http://localhost:8001
Coordinator: http://localhost:8000
Webhook:     http://localhost:8003
Dashboard:   http://localhost:8080
```

## Start and stream a task

```bash
curl -N -X POST http://localhost:8001/message:stream \
  -H "Content-Type: application/json" \
  -d '{
    "message": {
      "role": "user",
      "parts": [{"kind": "text", "text": "Build a resilient task"}]
    },
    "configuration": {
      "acceptedOutputModes": ["text/plain", "application/json"],
      "pushNotification": {
        "url": "http://localhost:8003/webhooks/a2a",
        "authentication": {"scheme": "Bearer"}
      }
    }
  }'
```

The stream returns SSE frames:

```text
event: task-update
id: 1
data: {"seq":1,"statusUpdate":{...}}
```

## Resubscribe after disconnect

```bash
curl -N -X POST "http://localhost:8001/tasks/{task_id}:subscribe?fromSeq=3"
```

The worker returns a current snapshot followed by all events with `seq > 3`.

## Fetch missed events without SSE

```bash
curl "http://localhost:8001/tasks/{task_id}/events?fromSeq=3"
```

Response:

```json
{
  "taskId": "...",
  "fromSeq": 3,
  "events": []
}
```

## Fetch task checkpoint

```bash
curl "http://localhost:8001/tasks/{task_id}/checkpoint"
```

Response:

```json
{
  "taskId": "...",
  "contextId": "...",
  "state": "working",
  "latestSeq": 4,
  "artifactCount": 2,
  "cancelRequested": false,
  "recentDeliveryCount": 1
}
```

## Register push notifications

```bash
curl -X POST "http://localhost:8001/tasks/{task_id}/pushNotificationConfigs" \
  -H "Content-Type: application/json" \
  -d '{"url":"http://localhost:8003/webhooks/a2a","authentication":{"scheme":"Bearer"}}'
```

## Inspect notification outbox

```bash
curl "http://localhost:8001/admin/notification-outbox"
curl "http://localhost:8001/admin/notification-outbox?status=dead-lettered"
```

Manually drain due deliveries:

```bash
curl -X POST "http://localhost:8001/admin/notification-outbox:drain"
```

## Webhook receiver

The worker sends:

```http
POST /webhooks/a2a
Authorization: Bearer <jwt>
Content-Type: application/a2a+json
X-A2A-Notification-Seq: 4
X-A2A-Delivery-Id: <delivery-id>
```

The webhook verifies the JWT, payload hash, issuer, audience, expiry, and replay nonce.

Inspect received notifications:

```bash
curl http://localhost:8003/notifications
```

## Demo coordinator

Start a task and intentionally disconnect after three events:

```bash
curl -X POST "http://localhost:8000/demo/start?disconnect_after=3"
```

Then resubscribe:

```bash
curl -X POST "http://localhost:8000/demo/resubscribe?task_id={task_id}&from_seq={seq}"
```
