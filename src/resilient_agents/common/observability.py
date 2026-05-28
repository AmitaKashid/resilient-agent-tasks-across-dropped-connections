from __future__ import annotations

import contextlib
import logging
import time
from collections.abc import Iterator
from typing import Any

logger = logging.getLogger("resilient_agents.trace")


class TraceRecorder:
    """Small tracing adapter with optional OpenTelemetry support.

    The project does not force an observability backend in local demos. If opentelemetry-api
    is installed and OTEL_ENABLED=true, spans are emitted through OpenTelemetry; otherwise the
    same span boundaries are logged as structured records.
    """

    def __init__(self, enabled: bool = False) -> None:
        self.enabled = enabled
        self._tracer = None
        if enabled:
            try:
                from opentelemetry import trace

                self._tracer = trace.get_tracer("resilient-agent-tasks")
            except Exception:
                self._tracer = None

    @contextlib.contextmanager
    def span(self, name: str, **attributes: Any) -> Iterator[None]:
        if self._tracer is not None:
            with self._tracer.start_as_current_span(name) as span:
                for key, value in attributes.items():
                    span.set_attribute(key, str(value))
                yield
            return

        started = time.perf_counter()
        try:
            logger.info("span.start", extra={"span": name, "attributes": attributes})
            yield
            elapsed_ms = round((time.perf_counter() - started) * 1000, 2)
            logger.info("span.end", extra={"span": name, "elapsed_ms": elapsed_ms, "attributes": attributes})
        except Exception:
            elapsed_ms = round((time.perf_counter() - started) * 1000, 2)
            logger.exception("span.error", extra={"span": name, "elapsed_ms": elapsed_ms, "attributes": attributes})
            raise
