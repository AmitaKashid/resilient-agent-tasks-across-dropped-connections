from __future__ import annotations

import json
from collections.abc import AsyncIterator

from resilient_agents.common.models import StreamResponse


def encode_sse(event: StreamResponse) -> bytes:
    """Encode an A2A StreamResponse as one Server-Sent Event frame."""
    payload = event.model_dump(by_alias=True, exclude_none=True)
    seq = payload.get("seq", "")
    return f"id: {seq}\nevent: a2a\ndata: {json.dumps(payload, separators=(',', ':'))}\n\n".encode()


async def as_sse_bytes(events: AsyncIterator[StreamResponse]) -> AsyncIterator[bytes]:
    async for event in events:
        yield encode_sse(event)
