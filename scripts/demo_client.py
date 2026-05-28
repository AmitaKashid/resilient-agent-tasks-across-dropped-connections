from __future__ import annotations

import argparse
import asyncio
import json
from typing import Any

import httpx


async def read_stream(response: httpx.Response, limit: int | None = None) -> tuple[str | None, int, list[dict[str, Any]]]:
    seen: list[dict[str, Any]] = []
    task_id = None
    last_seq = 0
    async for line in response.aiter_lines():
        if not line.startswith("data: "):
            continue
        event = json.loads(line.removeprefix("data: "))
        print(json.dumps(event, indent=2))
        seen.append(event)
        if task := event.get("task"):
            task_id = task["id"]
        if event.get("seq") is not None:
            last_seq = max(last_seq, int(event["seq"]))
        if limit and len(seen) >= limit:
            break
    return task_id, last_seq, seen


async def main() -> None:
    parser = argparse.ArgumentParser(description="Demonstrate A2A stream disconnect and resubscribe recovery")
    parser.add_argument("--worker", default="http://localhost:8001")
    parser.add_argument("--webhook", default="http://localhost:8003/webhooks/a2a")
    parser.add_argument("--goal", default="Build a resilient task that survives dropped connections")
    parser.add_argument("--disconnect-after", type=int, default=3)
    parser.add_argument("--offline-seconds", type=float, default=1.2)
    args = parser.parse_args()

    request = {
        "message": {"role": "user", "parts": [{"kind": "text", "text": args.goal}]},
        "configuration": {
            "acceptedOutputModes": ["text/plain", "application/json"],
            "pushNotification": {"url": args.webhook, "authentication": {"scheme": "Bearer"}},
        },
    }

    async with httpx.AsyncClient(timeout=None) as client:
        print("\n--- opening initial A2A stream ---")
        async with client.stream("POST", f"{args.worker}/message:stream", json=request) as response:
            response.raise_for_status()
            task_id, last_seq, _ = await read_stream(response, limit=args.disconnect_after)

        if not task_id:
            raise RuntimeError("No task id was received from the worker")

        print(f"\n--- simulated network drop: task={task_id}, last_seq={last_seq} ---")
        await asyncio.sleep(args.offline_seconds)

        print("\n--- reconnecting with task subscription replay ---")
        async with client.stream(
            "POST",
            f"{args.worker}/tasks/{task_id}:subscribe",
            params={"fromSeq": last_seq},
        ) as response:
            response.raise_for_status()
            await read_stream(response)

        print("\n--- webhook notifications received by client ---")
        try:
            result = await client.get(args.webhook.removesuffix("/webhooks/a2a") + "/notifications")
            print(json.dumps(result.json(), indent=2))
        except Exception as exc:
            print(f"Webhook service not reachable: {exc}")


if __name__ == "__main__":
    asyncio.run(main())
