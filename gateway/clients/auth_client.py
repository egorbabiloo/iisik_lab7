# -*- coding: utf-8 -*-
"""
AuthClient: resilient REST API client communicating with the standalone Auth Service.
Uses explicit bounded timeouts and retries on transient HTTP/transport failures.
"""

import os
from typing import Any, Optional

import httpx

from gateway.clients.base import AuthClientProtocol
from services.auth_service.config import AUTH_SERVICE_URL
from services.auth_service.schemas import (
    AuthTokenResponse,
    LoginRequest,
    RegisterRequest,
    SessionInfoDTO,
    VerifyTokenResponse,
)
from services.common.exceptions import (
    AuthenticationError,
    AuthorizationError,
    EntityNotFoundError,
    ValidationError,
)
from services.common.resilience import execute_http_with_retry


class AuthClient(AuthClientProtocol):
    """REST client for Auth Service endpoints (/auth/*) with timeout & retry resilience."""

    def __init__(
        self,
        base_url: Optional[str] = None,
        http_client: Optional[Any] = None,
        timeout: float = 5.0,
        max_attempts: int = 3,
    ) -> None:
        self._base_url = (base_url or AUTH_SERVICE_URL).rstrip("/")
        self._http_client = http_client
        self._timeout = timeout
        self._max_attempts = max_attempts

    def _get_client(self) -> Any:
        if self._http_client is not None:
            return self._http_client

        # Prefer live HTTP REST transport if Auth Service is running on AUTH_SERVICE_URL
        force_live = os.getenv("AUTH_SERVICE_LIVE") == "1"
        if force_live:
            self._http_client = httpx.Client(base_url=self._base_url, timeout=self._timeout)
            return self._http_client

        try:
            probe = httpx.get(f"{self._base_url}/health", timeout=0.4)
            if probe.status_code == 200:
                self._http_client = httpx.Client(base_url=self._base_url, timeout=self._timeout)
                return self._http_client
        except Exception:
            pass

        # In-process ASGI REST transport fallback (still executes full FastAPI REST routes)
        from fastapi.testclient import TestClient
        from services.auth_service.app import app as auth_app

        self._http_client = TestClient(auth_app)
        return self._http_client

    @staticmethod
    def _raise_for_error(response: httpx.Response) -> None:
        if response.status_code < 400:
            return
        try:
            payload = response.json()
            detail = payload.get("detail") or response.text
        except Exception:
            detail = response.text or f"Auth Service error ({response.status_code})"

        if response.status_code == 401:
            raise AuthenticationError(str(detail))
        if response.status_code == 403:
            raise AuthorizationError(str(detail))
        if response.status_code == 404:
            raise EntityNotFoundError(str(detail))
        raise ValidationError(str(detail))

    def _post(self, path: str, json_body: dict, method_name: str) -> httpx.Response:
        client = self._get_client()
        return execute_http_with_retry(
            lambda t, hdrs: client.post(path, json=json_body, headers=hdrs, timeout=t),
            service_name="gateway_bff",
            target_service="auth_service",
            method=method_name,
            timeout=self._timeout,
            max_attempts=self._max_attempts,
            stage=f"auth.{method_name}",
        )

    def _get(self, path: str, method_name: str) -> httpx.Response:
        client = self._get_client()
        return execute_http_with_retry(
            lambda t, hdrs: client.get(path, headers=hdrs, timeout=t),
            service_name="gateway_bff",
            target_service="auth_service",
            method=method_name,
            timeout=self._timeout,
            max_attempts=self._max_attempts,
            stage=f"auth.{method_name}",
        )

    def register(self, data: RegisterRequest) -> AuthTokenResponse:
        resp = self._post("/auth/register", data.model_dump(by_alias=True), "register")
        self._raise_for_error(resp)
        return AuthTokenResponse.model_validate(resp.json())

    def login(self, data: LoginRequest) -> AuthTokenResponse:
        resp = self._post("/auth/login", data.model_dump(), "login")
        self._raise_for_error(resp)
        return AuthTokenResponse.model_validate(resp.json())

    def verify_token(self, token: str) -> VerifyTokenResponse:
        resp = self._post("/auth/verify", {"token": token}, "verify_token")
        self._raise_for_error(resp)
        return VerifyTokenResponse.model_validate(resp.json())

    def logout(self, token: str) -> bool:
        resp = self._post("/auth/logout", {"token": token}, "logout")
        self._raise_for_error(resp)
        return bool(resp.json().get("revoked", False))

    def refresh(self, refresh_token: str) -> AuthTokenResponse:
        resp = self._post("/auth/refresh", {"refreshToken": refresh_token}, "refresh")
        self._raise_for_error(resp)
        return AuthTokenResponse.model_validate(resp.json())

    def get_session(self, session_id: str) -> Optional[SessionInfoDTO]:
        resp = self._get(f"/auth/sessions/{session_id}", "get_session")
        if resp.status_code == 404:
            return None
        self._raise_for_error(resp)
        return SessionInfoDTO.model_validate(resp.json())
