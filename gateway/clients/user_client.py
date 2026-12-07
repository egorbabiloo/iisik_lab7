# -*- coding: utf-8 -*-
"""
UserClient: resilient gRPC client for UserService (delivery.user.v1.UserService).
Includes timeout/retry resilience and Redis cache-aside for user profiles.
"""

from datetime import datetime, timezone
from typing import List, Optional
from uuid import UUID

import grpc

from generated import user_service_pb2 as pb2
from generated import user_service_pb2_grpc as pb2_grpc
from gateway.clients.base import UserClientProtocol
from services.common.cache import RedisCacheService, get_cache
from services.common.grpc_config import get_grpc_address
from services.common.resilience import execute_grpc_with_retry
from services.user_service.schemas import UserDTO

USER_CACHE_TTL_SEC = 120


def _parse_dt(raw: str) -> datetime:
    if raw:
        return datetime.fromisoformat(raw.replace("Z", "+00:00"))
    return datetime.now(timezone.utc)


def _proto_to_user_dto(resp: pb2.UserResponse) -> UserDTO:
    return UserDTO(
        id=UUID(resp.user_id),
        email=resp.email,
        phone=resp.phone,
        first_name=resp.first_name,
        last_name=resp.last_name,
        role=resp.role,
        account_status=resp.account_status,
        created_at=_parse_dt(resp.created_at),
    )


class UserClient(UserClientProtocol):
    def __init__(
        self,
        target: Optional[str] = None,
        channel: Optional[grpc.Channel] = None,
        timeout: Optional[float] = None,
        max_attempts: Optional[int] = None,
        cache: Optional[RedisCacheService] = None,
    ) -> None:
        self._target = target or get_grpc_address("user")
        self._channel = channel
        self._timeout = timeout
        self._max_attempts = max_attempts
        self._cache = cache

    def _get_cache(self) -> RedisCacheService:
        return self._cache or get_cache()

    def _stub(self) -> pb2_grpc.UserServiceStub:
        if self._channel is None:
            self._channel = grpc.insecure_channel(self._target)
        return pb2_grpc.UserServiceStub(self._channel)

    def get_user_by_id(self, user_id: UUID | str) -> Optional[UserDTO]:
        cache_key = f"user:id:{user_id}"
        cached = self._get_cache().get_json(cache_key, service="gateway_bff")
        if cached is not None:
            return UserDTO.model_validate(cached)

        resp = execute_grpc_with_retry(
            lambda **kw: self._stub().GetUserById(pb2.GetUserByIdRequest(user_id=str(user_id)), **kw),
            service_name="gateway_bff",
            target_service="user_service",
            method="GetUserById",
            timeout=self._timeout,
            max_attempts=self._max_attempts,
        )
        if not resp.found:
            return None
        dto = _proto_to_user_dto(resp)
        self._get_cache().set_json(cache_key, dto.model_dump(mode="json"), ttl_seconds=USER_CACHE_TTL_SEC)
        return dto

    def get_user_by_email(self, email: str) -> Optional[UserDTO]:
        norm_email = (email or "").strip().lower()
        cache_key = f"user:email:{norm_email}"
        cached = self._get_cache().get_json(cache_key, service="gateway_bff")
        if cached is not None:
            return UserDTO.model_validate(cached)

        resp = execute_grpc_with_retry(
            lambda **kw: self._stub().GetUserByEmail(pb2.GetUserByEmailRequest(email=email), **kw),
            service_name="gateway_bff",
            target_service="user_service",
            method="GetUserByEmail",
            timeout=self._timeout,
            max_attempts=self._max_attempts,
        )
        if not resp.found:
            return None
        dto = _proto_to_user_dto(resp)
        self._get_cache().set_json(cache_key, dto.model_dump(mode="json"), ttl_seconds=USER_CACHE_TTL_SEC)
        return dto

    def get_current_user(self) -> Optional[UserDTO]:
        return self.get_user_by_email("client@logistics.by")

    def list_users(self, skip: int = 0, limit: int = 100) -> List[UserDTO]:
        resp = execute_grpc_with_retry(
            lambda **kw: self._stub().ListUsers(pb2.ListUsersRequest(skip=skip, limit=limit), **kw),
            service_name="gateway_bff",
            target_service="user_service",
            method="ListUsers",
            timeout=self._timeout,
            max_attempts=self._max_attempts,
        )
        return [_proto_to_user_dto(u) for u in resp.users]
