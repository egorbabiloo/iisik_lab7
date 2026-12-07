# -*- coding: utf-8 -*-
"""
gRPC Server for UserService (delivery.user.v1.UserService).
"""

from concurrent import futures
import logging
import os
from typing import Optional

import grpc
import httpx

from generated import user_service_pb2 as pb2
from generated import user_service_pb2_grpc as pb2_grpc
from services.common.grpc_config import (
    GRPC_PORTS,
    abort_with_domain_error,
)
from services.common.logging_config import get_distributed_logger, grpc_server_context
from services.common.resilience import execute_http_with_retry
from services.user_service.service import UserService

logger = get_distributed_logger("user_service")
AUTH_SERVICE_URL = os.getenv("AUTH_SERVICE_URL", "http://127.0.0.1:8001").rstrip("/")


def _user_dto_to_proto(user) -> pb2.UserResponse:
    return pb2.UserResponse(
        user_id=str(user.id),
        email=user.email,
        phone=user.phone,
        first_name=user.first_name,
        last_name=user.last_name,
        role=str(user.role),
        account_status=user.account_status,
        created_at=user.created_at.isoformat() if user.created_at else "",
        found=True,
    )


class UserGrpcServicer(pb2_grpc.UserServiceServicer):
    def __init__(self, service: Optional[UserService] = None) -> None:
        self._service = service or UserService()

    def GetUserById(self, request, context):
        with grpc_server_context(context, "user_service", "GetUserById"):
            try:
                user = self._service.get_by_id(request.user_id)
                if not user:
                    return pb2.UserResponse(found=False)
                return _user_dto_to_proto(user)
            except Exception as exc:
                abort_with_domain_error(context, exc)

    def GetUserByEmail(self, request, context):
        with grpc_server_context(context, "user_service", "GetUserByEmail"):
            try:
                user = self._service.get_by_email(request.email)
                if not user:
                    return pb2.UserResponse(found=False)
                return _user_dto_to_proto(user)
            except Exception as exc:
                abort_with_domain_error(context, exc)

    def ListUsers(self, request, context):
        with grpc_server_context(context, "user_service", "ListUsers"):
            try:
                skip = request.skip if request.skip >= 0 else 0
                limit = request.limit if request.limit > 0 else 100
                users = self._service.list_users(skip=skip, limit=limit)
                return pb2.ListUsersResponse(users=[_user_dto_to_proto(u) for u in users])
            except Exception as exc:
                abort_with_domain_error(context, exc)

    def ValidateToken(self, request, context):
        with grpc_server_context(context, "user_service", "ValidateToken"):
            token = (request.access_token or "").strip()
            if not token:
                return pb2.ValidateTokenResponse(
                    is_valid=False,
                    error_message="Missing access token",
                )
            try:
                resp = execute_http_with_retry(
                    lambda t, hdrs: httpx.post(
                        f"{AUTH_SERVICE_URL}/auth/verify",
                        json={"token": token},
                        headers=hdrs,
                        timeout=t,
                    ),
                    service_name="user_service",
                    target_service="auth_service",
                    method="verify",
                    timeout=5.0,
                    max_attempts=3,
                    stage="ValidateToken",
                )
                if resp.status_code != 200:
                    detail = resp.json().get("detail", "Invalid or expired token")
                    return pb2.ValidateTokenResponse(is_valid=False, error_message=str(detail))
                data = resp.json()
                user = data.get("user", {})
                session = data.get("session", {})
                return pb2.ValidateTokenResponse(
                    is_valid=bool(data.get("valid", True)),
                    user_id=str(user.get("id", "")),
                    email=str(user.get("email", "")),
                    role=str(user.get("role", "")),
                    session_id=str(session.get("sessionId") or session.get("session_id", "")),
                    account_status=str(user.get("accountStatus") or user.get("account_status", "ACTIVE")),
                )
            except Exception as exc:
                return pb2.ValidateTokenResponse(
                    is_valid=False,
                    error_message=f"Token verification failed: {exc}",
                )


def create_server(port: Optional[int] = None, max_workers: int = 8) -> grpc.Server:
    bind_port = port or GRPC_PORTS["user"]
    server = grpc.server(futures.ThreadPoolExecutor(max_workers=max_workers))
    pb2_grpc.add_UserServiceServicer_to_server(UserGrpcServicer(), server)
    server.add_insecure_port(f"0.0.0.0:{bind_port}")
    return server


def serve() -> None:
    logging.basicConfig(level=logging.INFO)
    port = GRPC_PORTS["user"]
    server = create_server(port=port)
    server.start()
    logger.info("UserService gRPC server listening on 0.0.0.0:%s", port)
    server.wait_for_termination()


if __name__ == "__main__":
    serve()
