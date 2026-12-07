"""
FastAPI Gateway Application (BFF) for Lab 7.
Mounts Ariadne GraphQL endpoint at /graphql with:
- Auth Service JWT + Redis session context
- Correlation ID middleware & structured distributed logging
- Resilience error mapping (SERVICE_UNAVAILABLE, GATEWAY_TIMEOUT, BAD_GATEWAY)
"""

import logging
import time

from ariadne import format_error
from ariadne.asgi import GraphQL
from fastapi import FastAPI, Request

from gateway.auth import resolve_auth_context
from gateway.clients.container import GatewayContainer
from gateway.schema import schema
from services.common.exceptions import (
    AuthenticationError,
    AuthorizationError,
    BusinessRuleViolationError,
    EntityNotFoundError,
    ExternalServiceError,
    ServiceUnavailableError,
    UpstreamTimeoutError,
    ValidationError,
)
from services.common.logging_config import (
    correlation_scope,
    generate_correlation_id,
    get_distributed_logger,
    log_event,
    setup_distributed_logging,
)

setup_distributed_logging("gateway_bff")
logger = get_distributed_logger("gateway_bff")

app = FastAPI(
    title="Logistics Gateway BFF",
    description="Resilient distributed parcel logistics GraphQL BFF (gRPC + Kafka + Redis + Structured Logging)",
    version="3.0.0",
)

# Shared GatewayContainer instance
container = GatewayContainer()


@app.middleware("http")
async def correlation_logging_middleware(request: Request, call_next):
    incoming_cid = request.headers.get("x-correlation-id") or generate_correlation_id("gql")
    start_ts = time.perf_counter()
    with correlation_scope(correlation_id=incoming_cid, service="gateway_bff", stage="http.request") as cid:
        response = await call_next(request)
        elapsed_ms = (time.perf_counter() - start_ts) * 1000.0
        response.headers["X-Correlation-ID"] = cid
        log_event(
            logger,
            logging.INFO,
            f"{request.method} {request.url.path} -> {response.status_code}",
            service="gateway_bff",
            stage="http.response",
            event="gateway.http",
            duration_ms=elapsed_ms,
            status="OK" if response.status_code < 400 else "ERROR",
        )
        return response


def get_context_value(request=None, data=None):
    auth_ctx = resolve_auth_context(request, container)
    return {
        "request": request,
        "clients": container,
        **auth_ctx,
    }


def graphql_error_formatter(error, debug: bool = False):
    formatted = format_error(error, debug)
    original = getattr(error, "original_error", None)
    extensions = formatted.setdefault("extensions", {})
    if isinstance(original, AuthenticationError):
        extensions["code"] = "UNAUTHENTICATED"
    elif isinstance(original, AuthorizationError):
        extensions["code"] = "FORBIDDEN"
    elif isinstance(original, ValidationError):
        extensions["code"] = "BAD_USER_INPUT"
    elif isinstance(original, EntityNotFoundError):
        extensions["code"] = "NOT_FOUND"
    elif isinstance(original, BusinessRuleViolationError):
        extensions["code"] = "BUSINESS_RULE_VIOLATION"
    elif isinstance(original, UpstreamTimeoutError):
        extensions["code"] = "GATEWAY_TIMEOUT"
    elif isinstance(original, ServiceUnavailableError):
        extensions["code"] = "SERVICE_UNAVAILABLE"
    elif isinstance(original, ExternalServiceError):
        extensions["code"] = "BAD_GATEWAY"
    return formatted


# Ariadne ASGI GraphQL application
graphql_app = GraphQL(
    schema=schema,
    context_value=get_context_value,
    error_formatter=graphql_error_formatter,
    debug=True,
)

# Route /graphql directly to prevent 307 redirects from Mount
app.add_route("/graphql", graphql_app)
app.add_route("/graphql/", graphql_app)
app.mount("/graphql", graphql_app)


@app.get("/")
def health_check():
    return {"status": "ok", "service": "gateway_bff"}
