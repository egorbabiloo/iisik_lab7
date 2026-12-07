# -*- coding: utf-8 -*-
"""
Distributed Resilience Mechanisms for Lab 7:
- Explicit bounded timeouts for gRPC & HTTP inter-service calls
- Bounded exponential backoff + jitter retries ONLY for transient errors
- Immediate propagation of domain/client errors (no wasted retries)
- Structured logging of every call, retry, timeout, and failure
"""

import logging
import os
import random
import time
from typing import Any, Callable, FrozenSet, Optional, Tuple, TypeVar

import grpc
import httpx

from services.common.exceptions import (
    ServiceUnavailableError,
    UpstreamTimeoutError,
)
from services.common.grpc_config import reraise_domain_error
from services.common.logging_config import (
    get_correlation_id,
    get_distributed_logger,
    get_grpc_metadata,
    log_event,
)

T = TypeVar("T")

DEFAULT_GRPC_TIMEOUT_SEC = float(os.getenv("GRPC_DEFAULT_TIMEOUT_SEC", "5.0"))
DEFAULT_GRPC_MUTATION_TIMEOUT_SEC = float(os.getenv("GRPC_MUTATION_TIMEOUT_SEC", "10.0"))
DEFAULT_HTTP_TIMEOUT_SEC = float(os.getenv("HTTP_DEFAULT_TIMEOUT_SEC", "5.0"))
DEFAULT_RETRY_MAX_ATTEMPTS = min(max(int(os.getenv("GRPC_RETRY_MAX_ATTEMPTS", "3")), 1), 5)
DEFAULT_RETRY_BACKOFF_BASE_SEC = float(os.getenv("GRPC_RETRY_BACKOFF_BASE_SEC", "0.08"))
DEFAULT_RETRY_MAX_DELAY_SEC = float(os.getenv("GRPC_RETRY_MAX_DELAY_SEC", "0.8"))

# Only transient network/availability gRPC status codes may be retried
RETRYABLE_GRPC_CODES: FrozenSet[grpc.StatusCode] = frozenset(
    {
        grpc.StatusCode.UNAVAILABLE,
        grpc.StatusCode.DEADLINE_EXCEEDED,
        grpc.StatusCode.ABORTED,
        grpc.StatusCode.RESOURCE_EXHAUSTED,
    }
)

RETRYABLE_HTTP_STATUS_CODES: FrozenSet[int] = frozenset({502, 503, 504})


def _compute_backoff_delay(attempt: int, base_delay: float, max_delay: float) -> float:
    raw = base_delay * (2 ** max(0, attempt - 1))
    capped = min(max_delay, raw)
    jitter = random.uniform(0.0, min(0.05, capped * 0.25))
    return capped + jitter


def execute_grpc_with_retry(
    call_fn: Callable[..., T],
    *,
    service_name: str,
    target_service: str,
    method: str,
    timeout: Optional[float] = None,
    max_attempts: Optional[int] = None,
    backoff_base: Optional[float] = None,
    max_delay: Optional[float] = None,
    stage: Optional[str] = None,
    extra_metadata: Optional[Tuple[Tuple[str, str], ...]] = None,
) -> T:
    """
    Executes a gRPC unary RPC with explicit timeout, bounded retries on transient errors,
    x-correlation-id propagation, and structured JSON logging.
    """
    eff_timeout = float(timeout if timeout is not None else DEFAULT_GRPC_TIMEOUT_SEC)
    if eff_timeout <= 0:
        raise ValueError("gRPC timeout must be strictly positive")

    eff_attempts = int(max_attempts if max_attempts is not None else DEFAULT_RETRY_MAX_ATTEMPTS)
    # Enforce strict upper bound to prevent infinite retry loops
    eff_attempts = max(1, min(eff_attempts, 5))

    eff_base = float(backoff_base if backoff_base is not None else DEFAULT_RETRY_BACKOFF_BASE_SEC)
    eff_max_delay = float(max_delay if max_delay is not None else DEFAULT_RETRY_MAX_DELAY_SEC)
    eff_stage = stage or f"{target_service}.{method}"

    logger = get_distributed_logger(service_name)
    metadata = get_grpc_metadata(extra_metadata)

    last_rpc_error: Optional[grpc.RpcError] = None
    for attempt in range(1, eff_attempts + 1):
        start_ts = time.perf_counter()
        try:
            result = call_fn(timeout=eff_timeout, metadata=metadata)
            elapsed_ms = (time.perf_counter() - start_ts) * 1000.0
            log_event(
                logger,
                logging.INFO,
                f"gRPC {target_service}.{method} succeeded (attempt {attempt}/{eff_attempts})",
                service=service_name,
                stage=eff_stage,
                event="grpc.call",
                target_service=target_service,
                method=method,
                attempt=attempt,
                duration_ms=elapsed_ms,
                status="OK",
            )
            return result
        except grpc.RpcError as exc:
            elapsed_ms = (time.perf_counter() - start_ts) * 1000.0
            code = exc.code()
            details = exc.details() or str(exc)

            if code not in RETRYABLE_GRPC_CODES:
                log_event(
                    logger,
                    logging.WARNING,
                    f"gRPC {target_service}.{method} returned domain/client error {code.name}: {details}",
                    service=service_name,
                    stage=eff_stage,
                    event="grpc.call",
                    target_service=target_service,
                    method=method,
                    attempt=attempt,
                    duration_ms=elapsed_ms,
                    status="DOMAIN_ERROR",
                    error_type=code.name,
                    error_message=details,
                )
                reraise_domain_error(exc)

            last_rpc_error = exc
            if attempt < eff_attempts:
                delay = _compute_backoff_delay(attempt, eff_base, eff_max_delay)
                log_event(
                    logger,
                    logging.WARNING,
                    f"Transient gRPC error {code.name} on {target_service}.{method} "
                    f"(attempt {attempt}/{eff_attempts}), retrying in {delay:.3f}s: {details}",
                    service=service_name,
                    stage=eff_stage,
                    event="grpc.retry",
                    target_service=target_service,
                    method=method,
                    attempt=attempt,
                    duration_ms=elapsed_ms,
                    status="RETRY",
                    error_type=code.name,
                    error_message=details,
                )
                time.sleep(delay)
                continue

            log_event(
                logger,
                logging.ERROR,
                f"gRPC {target_service}.{method} failed after {eff_attempts} attempts ({code.name}): {details}",
                service=service_name,
                stage=eff_stage,
                event="grpc.error",
                target_service=target_service,
                method=method,
                attempt=attempt,
                duration_ms=elapsed_ms,
                status="ERROR",
                error_type=code.name,
                error_message=details,
            )

    cid = get_correlation_id()
    assert last_rpc_error is not None
    code = last_rpc_error.code()
    details = last_rpc_error.details() or str(last_rpc_error)
    if code == grpc.StatusCode.DEADLINE_EXCEEDED:
        raise UpstreamTimeoutError(
            f"Upstream timeout calling {target_service}.{method} after {eff_attempts} attempts "
            f"(timeout={eff_timeout}s, correlation_id={cid}): {details}"
        ) from last_rpc_error
    raise ServiceUnavailableError(
        f"Service '{target_service}' unavailable on {method} after {eff_attempts} attempts "
        f"(code={code.name}, correlation_id={cid}): {details}"
    ) from last_rpc_error


def execute_http_with_retry(
    call_fn: Callable[[float, dict], httpx.Response],
    *,
    service_name: str,
    target_service: str,
    method: str,
    timeout: Optional[float] = None,
    max_attempts: Optional[int] = None,
    backoff_base: Optional[float] = None,
    max_delay: Optional[float] = None,
    stage: Optional[str] = None,
) -> httpx.Response:
    """
    Executes an HTTP REST call (e.g. Gateway -> AuthService) with explicit timeout,
    bounded retries on transient transport/5xx errors, and correlation ID header propagation.
    """
    eff_timeout = float(timeout if timeout is not None else DEFAULT_HTTP_TIMEOUT_SEC)
    eff_attempts = max(1, min(int(max_attempts if max_attempts is not None else DEFAULT_RETRY_MAX_ATTEMPTS), 5))
    eff_base = float(backoff_base if backoff_base is not None else DEFAULT_RETRY_BACKOFF_BASE_SEC)
    eff_max_delay = float(max_delay if max_delay is not None else DEFAULT_RETRY_MAX_DELAY_SEC)
    eff_stage = stage or f"{target_service}.{method}"

    logger = get_distributed_logger(service_name)
    headers = {"X-Correlation-ID": get_correlation_id()}
    last_exc: Optional[Exception] = None

    for attempt in range(1, eff_attempts + 1):
        start_ts = time.perf_counter()
        try:
            resp = call_fn(eff_timeout, headers)
            elapsed_ms = (time.perf_counter() - start_ts) * 1000.0
            if resp.status_code in RETRYABLE_HTTP_STATUS_CODES:
                if attempt < eff_attempts:
                    delay = _compute_backoff_delay(attempt, eff_base, eff_max_delay)
                    log_event(
                        logger,
                        logging.WARNING,
                        f"HTTP {resp.status_code} from {target_service}.{method} "
                        f"(attempt {attempt}/{eff_attempts}), retrying in {delay:.3f}s",
                        service=service_name,
                        stage=eff_stage,
                        event="http.retry",
                        target_service=target_service,
                        method=method,
                        attempt=attempt,
                        duration_ms=elapsed_ms,
                        status="RETRY",
                        error_type=f"HTTP_{resp.status_code}",
                    )
                    time.sleep(delay)
                    continue
                raise ServiceUnavailableError(
                    f"Service '{target_service}' returned HTTP {resp.status_code} on {method} "
                    f"after {eff_attempts} attempts"
                )

            log_event(
                logger,
                logging.INFO,
                f"HTTP {target_service}.{method} -> {resp.status_code}",
                service=service_name,
                stage=eff_stage,
                event="http.call",
                target_service=target_service,
                method=method,
                attempt=attempt,
                duration_ms=elapsed_ms,
                status="OK",
            )
            return resp
        except (httpx.TimeoutException, httpx.ConnectError, httpx.TransportError) as exc:
            elapsed_ms = (time.perf_counter() - start_ts) * 1000.0
            last_exc = exc
            if attempt < eff_attempts:
                delay = _compute_backoff_delay(attempt, eff_base, eff_max_delay)
                log_event(
                    logger,
                    logging.WARNING,
                    f"Transient HTTP error on {target_service}.{method} "
                    f"(attempt {attempt}/{eff_attempts}), retrying in {delay:.3f}s: {exc}",
                    service=service_name,
                    stage=eff_stage,
                    event="http.retry",
                    target_service=target_service,
                    method=method,
                    attempt=attempt,
                    duration_ms=elapsed_ms,
                    status="RETRY",
                    error_type=type(exc).__name__,
                    error_message=str(exc),
                )
                time.sleep(delay)
                continue

            log_event(
                logger,
                logging.ERROR,
                f"HTTP {target_service}.{method} failed after {eff_attempts} attempts: {exc}",
                service=service_name,
                stage=eff_stage,
                event="http.error",
                target_service=target_service,
                method=method,
                attempt=attempt,
                duration_ms=elapsed_ms,
                status="ERROR",
                error_type=type(exc).__name__,
                error_message=str(exc),
            )

    if isinstance(last_exc, httpx.TimeoutException):
        raise UpstreamTimeoutError(
            f"HTTP timeout calling {target_service}.{method} after {eff_attempts} attempts: {last_exc}"
        ) from last_exc
    raise ServiceUnavailableError(
        f"HTTP service '{target_service}' unavailable on {method} after {eff_attempts} attempts: {last_exc}"
    ) from last_exc
