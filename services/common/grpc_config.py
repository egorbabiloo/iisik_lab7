# -*- coding: utf-8 -*-
"""
gRPC Configuration, Address Registry, and Lossless Domain Exception Codec.
"""

import json
import os
import socket
from typing import Dict, Optional, Type

import grpc

from services.common.exceptions import (
    ActiveDeliveriesPreventOfflineError,
    AuthenticationError,
    AuthorizationError,
    BusinessRuleViolationError,
    CourierBusyError,
    EntityNotFoundError,
    ExternalServiceError,
    InvalidOtpCodeError,
    InvalidStateTransitionError,
    PayloadCapacityExceededError,
    ServiceException,
    ServiceUnavailableError,
    UpstreamTimeoutError,
    ValidationError,
)
from services.common.security import AuthenticatedUser

# Default gRPC service ports (overridable via environment variables)
GRPC_PORTS: Dict[str, int] = {
    "user": int(os.getenv("USER_GRPC_PORT", "51051")),
    "tariff": int(os.getenv("TARIFF_GRPC_PORT", "51052")),
    "courier": int(os.getenv("COURIER_GRPC_PORT", "51053")),
    "route": int(os.getenv("ROUTE_GRPC_PORT", "51054")),
    "delivery": int(os.getenv("DELIVERY_GRPC_PORT", "51055")),
    "shipment": int(os.getenv("SHIPMENT_GRPC_PORT", "51056")),
    "analytics": int(os.getenv("ANALYTICS_GRPC_PORT", "51057")),
}


def get_grpc_address(service_name: str) -> str:
    env_key = f"{service_name.upper()}_GRPC_ADDR"
    if os.getenv(env_key):
        return os.environ[env_key]
    host = os.getenv("GRPC_HOST", "127.0.0.1")
    return f"{host}:{GRPC_PORTS[service_name]}"


def is_port_open(host: str, port: int, timeout: float = 0.2) -> bool:
    try:
        with socket.create_connection((host, port), timeout=timeout):
            return True
    except OSError:
        return False


_EXCEPTION_REGISTRY: Dict[str, Type[ServiceException]] = {
    "EntityNotFoundError": EntityNotFoundError,
    "ValidationError": ValidationError,
    "AuthorizationError": AuthorizationError,
    "AuthenticationError": AuthenticationError,
    "InvalidOtpCodeError": InvalidOtpCodeError,
    "PayloadCapacityExceededError": PayloadCapacityExceededError,
    "CourierBusyError": CourierBusyError,
    "ActiveDeliveriesPreventOfflineError": ActiveDeliveriesPreventOfflineError,
    "InvalidStateTransitionError": InvalidStateTransitionError,
    "BusinessRuleViolationError": BusinessRuleViolationError,
    "UpstreamTimeoutError": UpstreamTimeoutError,
    "ServiceUnavailableError": ServiceUnavailableError,
    "ExternalServiceError": ExternalServiceError,
    "ServiceException": ServiceException,
}


def _map_exception_to_status(exc: Exception) -> grpc.StatusCode:
    if isinstance(exc, EntityNotFoundError):
        return grpc.StatusCode.NOT_FOUND
    if isinstance(exc, AuthenticationError):
        return grpc.StatusCode.UNAUTHENTICATED
    if isinstance(exc, AuthorizationError):
        return grpc.StatusCode.PERMISSION_DENIED
    if isinstance(exc, (ValidationError, ValueError)):
        return grpc.StatusCode.INVALID_ARGUMENT
    if isinstance(exc, BusinessRuleViolationError):
        return grpc.StatusCode.FAILED_PRECONDITION
    if isinstance(exc, UpstreamTimeoutError):
        return grpc.StatusCode.DEADLINE_EXCEEDED
    if isinstance(exc, (ServiceUnavailableError, ExternalServiceError)):
        return grpc.StatusCode.UNAVAILABLE
    return grpc.StatusCode.INTERNAL


def abort_with_domain_error(context: grpc.ServicerContext, exc: Exception) -> None:
    """Encodes a Python domain exception into gRPC status + trailing metadata and aborts RPC."""
    status_code = _map_exception_to_status(exc)
    exc_name = type(exc).__name__
    if exc_name == "ValueError":
        exc_name = "ValidationError"
    payload = json.dumps({"exc_class": exc_name, "message": str(exc)}, ensure_ascii=False)
    context.set_trailing_metadata((("x-domain-error", payload),))
    context.abort(status_code, str(exc))


def reraise_domain_error(rpc_error: grpc.RpcError) -> None:
    """Decodes gRPC RpcError trailing metadata back into the exact Python domain exception."""
    metadata = dict(rpc_error.trailing_metadata() or ())
    raw_err = metadata.get("x-domain-error")
    if raw_err:
        try:
            data = json.loads(raw_err)
            exc_cls = _EXCEPTION_REGISTRY.get(data.get("exc_class", ""), ServiceException)
            raise exc_cls(data.get("message", rpc_error.details() or "gRPC service error")) from rpc_error
        except json.JSONDecodeError:
            pass

    code = rpc_error.code()
    details = rpc_error.details() or str(rpc_error)
    if code == grpc.StatusCode.NOT_FOUND:
        raise EntityNotFoundError(details) from rpc_error
    if code == grpc.StatusCode.UNAUTHENTICATED:
        raise AuthenticationError(details) from rpc_error
    if code == grpc.StatusCode.PERMISSION_DENIED:
        raise AuthorizationError(details) from rpc_error
    if code == grpc.StatusCode.INVALID_ARGUMENT:
        raise ValidationError(details) from rpc_error
    if code == grpc.StatusCode.FAILED_PRECONDITION:
        raise BusinessRuleViolationError(details) from rpc_error
    if code == grpc.StatusCode.DEADLINE_EXCEEDED:
        raise UpstreamTimeoutError(details) from rpc_error
    if code == grpc.StatusCode.UNAVAILABLE:
        raise ServiceUnavailableError(details) from rpc_error
    raise ServiceException(details) from rpc_error


def actor_from_proto(actor_msg) -> Optional[AuthenticatedUser]:
    """Converts a protobuf ActorContext message to AuthenticatedUser if user_id is populated."""
    if actor_msg is None or not getattr(actor_msg, "user_id", ""):
        return None
    from uuid import UUID

    return AuthenticatedUser(
        user_id=UUID(actor_msg.user_id),
        email=actor_msg.email,
        role=actor_msg.role,
        session_id=actor_msg.session_id,
        account_status=actor_msg.account_status or "ACTIVE",
    )


def actor_to_proto(actor: Optional[AuthenticatedUser], proto_cls):
    """Converts AuthenticatedUser to the given protobuf ActorContext class."""
    if actor is None:
        return None
    return proto_cls(
        user_id=str(actor.user_id),
        email=actor.email,
        role=str(actor.role),
        session_id=actor.session_id,
        account_status=actor.account_status,
    )
