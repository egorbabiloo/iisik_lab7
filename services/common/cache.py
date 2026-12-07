# -*- coding: utf-8 -*-
"""
Redis Distributed Cache Service for Lab 7.
Implements cache-aside pattern with explicit TTL, pattern invalidation,
hit/miss metrics, and graceful fallback when Redis is temporarily unavailable.
"""

from datetime import date, datetime
from decimal import Decimal
import json
import logging
import os
import threading
from typing import Any, Dict, Optional
import uuid

import redis

from services.common.logging_config import get_distributed_logger, log_event

CACHE_REDIS_HOST = os.getenv("REDIS_HOST", "127.0.0.1")
CACHE_REDIS_PORT = int(os.getenv("REDIS_PORT", "6379"))
CACHE_REDIS_DB = int(os.getenv("REDIS_CACHE_DB", os.getenv("REDIS_DB", "0")))
CACHE_REDIS_PASSWORD = os.getenv("REDIS_PASSWORD") or None
CACHE_ENABLED = os.getenv("REDIS_CACHE_ENABLED", "1") == "1"


def _json_default(obj: Any) -> Any:
    if isinstance(obj, uuid.UUID):
        return str(obj)
    if isinstance(obj, Decimal):
        return str(obj)
    if isinstance(obj, (datetime, date)):
        return obj.isoformat()
    raise TypeError(f"Object of type {type(obj)} is not JSON serializable")


class RedisCacheService:
    """Thread-safe Redis cache wrapper with metrics and resilient degradation."""

    KEY_PREFIX = "cache:"

    def __init__(self, redis_client: Optional[redis.Redis] = None, enabled: bool = CACHE_ENABLED) -> None:
        self._enabled = enabled
        self._client = redis_client or redis.Redis(
            host=CACHE_REDIS_HOST,
            port=CACHE_REDIS_PORT,
            db=CACHE_REDIS_DB,
            password=CACHE_REDIS_PASSWORD,
            decode_responses=True,
            socket_connect_timeout=1.0,
            socket_timeout=1.0,
        )
        self._lock = threading.Lock()
        self._metrics: Dict[str, int] = {
            "hits": 0,
            "misses": 0,
            "sets": 0,
            "invalidations": 0,
            "errors": 0,
        }
        self._logger = get_distributed_logger("redis_cache")

    @classmethod
    def _full_key(cls, key: str) -> str:
        return key if key.startswith(cls.KEY_PREFIX) else f"{cls.KEY_PREFIX}{key}"

    def _inc(self, metric: str, delta: int = 1) -> None:
        with self._lock:
            self._metrics[metric] = self._metrics.get(metric, 0) + delta

    def get_metrics(self) -> Dict[str, int]:
        with self._lock:
            return dict(self._metrics)

    def reset_metrics(self) -> None:
        with self._lock:
            for k in self._metrics:
                self._metrics[k] = 0

    def ping(self) -> bool:
        if not self._enabled:
            return False
        try:
            return bool(self._client.ping())
        except Exception:
            return False

    def get_json(self, key: str, *, service: str = "gateway_bff") -> Optional[Any]:
        if not self._enabled:
            return None
        full_key = self._full_key(key)
        try:
            raw = self._client.get(full_key)
            if raw is None:
                self._inc("misses")
                log_event(
                    self._logger,
                    logging.DEBUG,
                    f"Redis cache MISS: {full_key}",
                    service=service,
                    stage="cache.lookup",
                    event="redis.cache",
                    target_service="redis",
                    status="CACHE_MISS",
                    cache_key=full_key,
                )
                return None
            self._inc("hits")
            log_event(
                self._logger,
                logging.INFO,
                f"Redis cache HIT: {full_key}",
                service=service,
                stage="cache.lookup",
                event="redis.cache",
                target_service="redis",
                status="CACHE_HIT",
                cache_key=full_key,
            )
            return json.loads(raw)
        except Exception as exc:
            self._inc("errors")
            log_event(
                self._logger,
                logging.WARNING,
                f"Redis cache read failed for {full_key}, degrading to source: {exc}",
                service=service,
                stage="cache.lookup",
                event="redis.error",
                target_service="redis",
                status="CACHE_ERROR",
                cache_key=full_key,
                error_type=type(exc).__name__,
                error_message=str(exc),
            )
            return None

    def set_json(
        self,
        key: str,
        value: Any,
        ttl_seconds: int = 60,
        *,
        service: str = "gateway_bff",
    ) -> bool:
        if not self._enabled or ttl_seconds <= 0:
            return False
        full_key = self._full_key(key)
        try:
            serialized = json.dumps(value, ensure_ascii=False, default=_json_default)
            self._client.set(full_key, serialized, ex=int(ttl_seconds))
            self._inc("sets")
            log_event(
                self._logger,
                logging.DEBUG,
                f"Redis cache SET: {full_key} (ttl={ttl_seconds}s)",
                service=service,
                stage="cache.store",
                event="redis.cache",
                target_service="redis",
                status="CACHE_SET",
                cache_key=full_key,
            )
            return True
        except Exception as exc:
            self._inc("errors")
            log_event(
                self._logger,
                logging.WARNING,
                f"Redis cache write failed for {full_key}: {exc}",
                service=service,
                stage="cache.store",
                event="redis.error",
                target_service="redis",
                status="CACHE_ERROR",
                cache_key=full_key,
                error_type=type(exc).__name__,
                error_message=str(exc),
            )
            return False

    def delete(self, *keys: str, service: str = "gateway_bff") -> int:
        if not self._enabled or not keys:
            return 0
        full_keys = [self._full_key(k) for k in keys if k]
        if not full_keys:
            return 0
        try:
            deleted = int(self._client.delete(*full_keys))
            if deleted > 0:
                self._inc("invalidations", deleted)
                log_event(
                    self._logger,
                    logging.INFO,
                    f"Redis cache INVALIDATE: {', '.join(full_keys)}",
                    service=service,
                    stage="cache.invalidate",
                    event="redis.invalidate",
                    target_service="redis",
                    status="CACHE_INVALIDATED",
                    cache_key=", ".join(full_keys),
                )
            return deleted
        except Exception as exc:
            self._inc("errors")
            log_event(
                self._logger,
                logging.WARNING,
                f"Redis cache delete failed: {exc}",
                service=service,
                stage="cache.invalidate",
                event="redis.error",
                target_service="redis",
                status="CACHE_ERROR",
                error_type=type(exc).__name__,
                error_message=str(exc),
            )
            return 0

    def delete_pattern(self, pattern: str, *, service: str = "gateway_bff") -> int:
        if not self._enabled:
            return 0
        full_pattern = self._full_key(pattern)
        try:
            matched = list(self._client.scan_iter(match=full_pattern, count=200))
            if not matched:
                return 0
            deleted = int(self._client.delete(*matched))
            self._inc("invalidations", deleted)
            log_event(
                self._logger,
                logging.INFO,
                f"Redis cache INVALIDATE pattern {full_pattern} ({deleted} keys)",
                service=service,
                stage="cache.invalidate",
                event="redis.invalidate",
                target_service="redis",
                status="CACHE_INVALIDATED",
                cache_key=full_pattern,
            )
            return deleted
        except Exception as exc:
            self._inc("errors")
            log_event(
                self._logger,
                logging.WARNING,
                f"Redis cache pattern delete failed for {full_pattern}: {exc}",
                service=service,
                stage="cache.invalidate",
                event="redis.error",
                target_service="redis",
                status="CACHE_ERROR",
                cache_key=full_pattern,
                error_type=type(exc).__name__,
                error_message=str(exc),
            )
            return 0

    def clear_all_cache(self) -> int:
        """Removes only cache:* keys without touching auth:session:* keys."""
        return self.delete_pattern("*")


_shared_cache: Optional[RedisCacheService] = None
_cache_lock = threading.Lock()


def get_cache() -> RedisCacheService:
    global _shared_cache
    with _cache_lock:
        if _shared_cache is None:
            _shared_cache = RedisCacheService()
        return _shared_cache
