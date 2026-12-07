# -*- coding: utf-8 -*-
"""
Structured Distributed Logging & Correlation ID Context for Lab 7.
Tracks:
- Which service executed the operation (`service`)
- End-to-end request trace (`correlation_id`) propagated across GraphQL -> gRPC -> Kafka
- Which inter-service calls were made (`event`, `target_service`, `method`, `topic`)
- Which errors occurred and at which scenario stage (`stage`, `error_type`, `error_message`)
"""

from collections import deque
from contextlib import contextmanager
from contextvars import ContextVar
from datetime import datetime, timezone
import json
import logging
import os
import threading
from typing import Any, Deque, Dict, Iterator, List, Optional, Tuple
import uuid

_correlation_id_var: ContextVar[str] = ContextVar("correlation_id", default="-")
_service_name_var: ContextVar[str] = ContextVar("service_name", default="distributed_system")
_stage_var: ContextVar[str] = ContextVar("scenario_stage", default="-")

_BUFFER_LOCK = threading.Lock()
_LOG_BUFFER: Deque[Dict[str, Any]] = deque(maxlen=2000)
_LOGGING_INITIALIZED = False
_INIT_LOCK = threading.Lock()

DEFAULT_LOG_PATH = os.getenv(
    "DISTRIBUTED_LOG_FILE",
    os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "..", "logs", "distributed_system.log")),
)


def generate_correlation_id(prefix: str = "req") -> str:
    return f"{prefix}-{uuid.uuid4().hex[:12]}"


def get_correlation_id() -> str:
    return _correlation_id_var.get()


def get_current_service() -> str:
    return _service_name_var.get()


def get_current_stage() -> str:
    return _stage_var.get()


@contextmanager
def correlation_scope(
    correlation_id: Optional[str] = None,
    service: Optional[str] = None,
    stage: Optional[str] = None,
) -> Iterator[str]:
    """Binds correlation_id, service, and stage to ContextVars for the current execution scope."""
    cid = correlation_id if (correlation_id and correlation_id != "-") else get_correlation_id()
    if not cid or cid == "-":
        cid = generate_correlation_id()

    t_cid = _correlation_id_var.set(cid)
    t_svc = _service_name_var.set(service) if service else None
    t_stg = _stage_var.set(stage) if stage else None
    try:
        yield cid
    finally:
        if t_stg is not None:
            _stage_var.reset(t_stg)
        if t_svc is not None:
            _service_name_var.reset(t_svc)
        _correlation_id_var.reset(t_cid)


def get_grpc_metadata(extra_metadata: Optional[Tuple[Tuple[str, str], ...]] = None) -> Tuple[Tuple[str, str], ...]:
    """Builds gRPC invocation metadata carrying correlation ID and caller service."""
    cid = get_correlation_id()
    if not cid or cid == "-":
        cid = generate_correlation_id()
    items: List[Tuple[str, str]] = [
        ("x-correlation-id", cid),
        ("x-caller-service", get_current_service()),
    ]
    if extra_metadata:
        items.extend(extra_metadata)
    return tuple(items)


@contextmanager
def grpc_server_context(context: Any, service_name: str, stage: str) -> Iterator[str]:
    """Extracts x-correlation-id from incoming gRPC ServicerContext metadata and binds logging scope."""
    cid = None
    if context is not None and hasattr(context, "invocation_metadata"):
        try:
            meta = dict(context.invocation_metadata() or ())
            raw_cid = meta.get("x-correlation-id")
            if raw_cid:
                cid = str(raw_cid)
        except Exception:
            pass
    with correlation_scope(correlation_id=cid, service=service_name, stage=stage) as active_cid:
        yield active_cid


class StructuredJsonFormatter(logging.Formatter):
    """Formats Python LogRecords as single-line structured JSON objects."""

    def format(self, record: logging.LogRecord) -> str:
        payload: Dict[str, Any] = {
            "timestamp": datetime.now(timezone.utc).isoformat().replace("+00:00", "Z"),
            "level": record.levelname,
            "service": getattr(record, "service", None) or get_current_service() or record.name,
            "correlation_id": getattr(record, "correlation_id", None) or get_correlation_id(),
            "stage": getattr(record, "stage", None) or get_current_stage(),
            "event": getattr(record, "event", None) or "log",
            "message": record.getMessage(),
        }
        for attr in (
            "target_service",
            "method",
            "topic",
            "attempt",
            "duration_ms",
            "status",
            "error_type",
            "error_message",
            "cache_key",
            "dlq_topic",
        ):
            val = getattr(record, attr, None)
            if val is not None:
                payload[attr] = val

        extra_fields = getattr(record, "extra_fields", None)
        if isinstance(extra_fields, dict):
            for k, v in extra_fields.items():
                if k not in payload:
                    payload[k] = v

        if record.exc_info and not payload.get("error_type"):
            exc_type = record.exc_info[0]
            exc_val = record.exc_info[1]
            payload["error_type"] = exc_type.__name__ if exc_type else "Exception"
            payload["error_message"] = str(exc_val) if exc_val else ""

        return json.dumps(payload, ensure_ascii=False, default=str)


class _InMemoryLogHandler(logging.Handler):
    """Thread-safe ring buffer handler enabling programmatic log inspection in tests and demos."""

    def __init__(self) -> None:
        super().__init__()
        self.setFormatter(StructuredJsonFormatter())

    def emit(self, record: logging.LogRecord) -> None:
        try:
            formatted = self.format(record)
            parsed = json.loads(formatted)
            with _BUFFER_LOCK:
                _LOG_BUFFER.append(parsed)
        except Exception:
            pass


def setup_distributed_logging(
    service_name: str = "distributed_system",
    level: int = logging.INFO,
    log_file: Optional[str] = DEFAULT_LOG_PATH,
) -> logging.Logger:
    """Idempotently configures structured JSON logging (memory buffer + file handler)."""
    global _LOGGING_INITIALIZED
    with _INIT_LOCK:
        root_dist = logging.getLogger("distributed")
        root_dist.setLevel(level)
        if not _LOGGING_INITIALIZED:
            root_dist.propagate = False
            root_dist.addHandler(_InMemoryLogHandler())

            if log_file:
                try:
                    os.makedirs(os.path.dirname(log_file), exist_ok=True)
                    fh = logging.FileHandler(log_file, encoding="utf-8")
                    fh.setLevel(level)
                    fh.setFormatter(StructuredJsonFormatter())
                    root_dist.addHandler(fh)
                except Exception:
                    pass

            if os.getenv("DISTRIBUTED_LOG_CONSOLE", "0") == "1":
                sh = logging.StreamHandler()
                sh.setLevel(level)
                sh.setFormatter(StructuredJsonFormatter())
                root_dist.addHandler(sh)

            _LOGGING_INITIALIZED = True

    return logging.getLogger(f"distributed.{service_name}")


def get_distributed_logger(service_name: str) -> logging.Logger:
    setup_distributed_logging(service_name=service_name)
    return logging.getLogger(f"distributed.{service_name}")


def log_event(
    logger: Optional[logging.Logger],
    level: int,
    message: str,
    *,
    service: Optional[str] = None,
    stage: Optional[str] = None,
    event: Optional[str] = None,
    target_service: Optional[str] = None,
    method: Optional[str] = None,
    topic: Optional[str] = None,
    attempt: Optional[int] = None,
    duration_ms: Optional[float] = None,
    status: Optional[str] = None,
    error_type: Optional[str] = None,
    error_message: Optional[str] = None,
    cache_key: Optional[str] = None,
    dlq_topic: Optional[str] = None,
    extra_fields: Optional[Dict[str, Any]] = None,
) -> None:
    """Emits a structured event log entry into the distributed logger."""
    target_logger = logger or get_distributed_logger(service or get_current_service())
    setup_distributed_logging()
    target_logger.log(
        level,
        message,
        extra={
            "service": service or get_current_service(),
            "correlation_id": get_correlation_id(),
            "stage": stage or get_current_stage(),
            "event": event or "operation",
            "target_service": target_service,
            "method": method,
            "topic": topic,
            "attempt": attempt,
            "duration_ms": round(duration_ms, 2) if duration_ms is not None else None,
            "status": status,
            "error_type": error_type,
            "error_message": error_message,
            "cache_key": cache_key,
            "dlq_topic": dlq_topic,
            "extra_fields": extra_fields,
        },
    )


def get_recent_logs(
    correlation_id: Optional[str] = None,
    service: Optional[str] = None,
    event: Optional[str] = None,
    level: Optional[str] = None,
    limit: int = 100,
) -> List[Dict[str, Any]]:
    """Returns matching structured log records from the in-memory ring buffer."""
    with _BUFFER_LOCK:
        items = list(_LOG_BUFFER)
    if correlation_id:
        items = [r for r in items if r.get("correlation_id") == correlation_id]
    if service:
        items = [r for r in items if r.get("service") == service]
    if event:
        items = [r for r in items if r.get("event") == event]
    if level:
        items = [r for r in items if r.get("level") == level.upper()]
    if limit > 0:
        items = items[-limit:]
    return items


def clear_log_buffer() -> None:
    with _BUFFER_LOCK:
        _LOG_BUFFER.clear()
