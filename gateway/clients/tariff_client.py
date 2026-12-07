# -*- coding: utf-8 -*-
"""
TariffClient: resilient gRPC client for TariffService (delivery.tariff.v1.TariffService).
Includes timeout/retry resilience and Redis cache-aside for stable tariff catalog lookups.
"""

from decimal import Decimal
from typing import List, Optional
from uuid import UUID

import grpc

from generated import tariff_service_pb2 as pb2
from generated import tariff_service_pb2_grpc as pb2_grpc
from gateway.clients.base import TariffClientProtocol
from services.common.cache import RedisCacheService, get_cache
from services.common.grpc_config import get_grpc_address
from services.common.resilience import execute_grpc_with_retry
from services.tariff_service.schemas import (
    CalculatePriceInputDTO,
    PriceCalculationResultDTO,
    TariffDTO,
)

TARIFF_CACHE_TTL_SEC = 300


def _proto_to_tariff_dto(t: pb2.TariffItem) -> TariffDTO:
    return TariffDTO(
        id=UUID(t.tariff_id),
        code=t.code,
        name=t.name,
        description=t.description or None,
        base_price=Decimal(str(round(t.base_price, 2))),
        price_per_kg=Decimal(str(round(t.price_per_kg, 2))),
        price_per_km=Decimal(str(round(t.price_per_km, 2))),
        urgency_multiplier=Decimal(str(round(t.urgency_multiplier, 2))) if t.urgency_multiplier else Decimal("1.00"),
        max_delivery_days=int(t.max_delivery_days),
        is_active=bool(t.is_active),
    )


class TariffClient(TariffClientProtocol):
    def __init__(
        self,
        target: Optional[str] = None,
        channel: Optional[grpc.Channel] = None,
        timeout: Optional[float] = None,
        max_attempts: Optional[int] = None,
        cache: Optional[RedisCacheService] = None,
    ) -> None:
        self._target = target or get_grpc_address("tariff")
        self._channel = channel
        self._timeout = timeout
        self._max_attempts = max_attempts
        self._cache = cache

    def _get_cache(self) -> RedisCacheService:
        return self._cache or get_cache()

    def _stub(self) -> pb2_grpc.TariffServiceStub:
        if self._channel is None:
            self._channel = grpc.insecure_channel(self._target)
        return pb2_grpc.TariffServiceStub(self._channel)

    def get_tariff_by_id(self, tariff_id: UUID | str) -> Optional[TariffDTO]:
        cache_key = f"tariff:id:{tariff_id}"
        cached = self._get_cache().get_json(cache_key, service="gateway_bff")
        if cached is not None:
            return TariffDTO.model_validate(cached)

        resp = execute_grpc_with_retry(
            lambda **kw: self._stub().GetTariffById(
                pb2.GetTariffByIdRequest(tariff_id=str(tariff_id)), **kw
            ),
            service_name="gateway_bff",
            target_service="tariff_service",
            method="GetTariffById",
            timeout=self._timeout,
            max_attempts=self._max_attempts,
        )
        if not resp.found:
            return None
        dto = _proto_to_tariff_dto(resp.tariff)
        self._get_cache().set_json(cache_key, dto.model_dump(mode="json"), ttl_seconds=TARIFF_CACHE_TTL_SEC)
        return dto

    def list_active_tariffs(self) -> List[TariffDTO]:
        cache_key = "tariff:active"
        cached = self._get_cache().get_json(cache_key, service="gateway_bff")
        if cached is not None:
            return [TariffDTO.model_validate(item) for item in cached]

        resp = execute_grpc_with_retry(
            lambda **kw: self._stub().ListActiveTariffs(pb2.ListActiveTariffsRequest(), **kw),
            service_name="gateway_bff",
            target_service="tariff_service",
            method="ListActiveTariffs",
            timeout=self._timeout,
            max_attempts=self._max_attempts,
        )
        items = [_proto_to_tariff_dto(t) for t in resp.tariffs]
        if items:
            self._get_cache().set_json(
                cache_key,
                [item.model_dump(mode="json") for item in items],
                ttl_seconds=TARIFF_CACHE_TTL_SEC,
            )
        return items

    def calculate_price(self, data: CalculatePriceInputDTO) -> PriceCalculationResultDTO:
        resp = execute_grpc_with_retry(
            lambda **kw: self._stub().CalculatePrice(
                pb2.CalculatePriceRequest(
                    tariff_id=str(data.tariff_id),
                    weight_kg=float(data.weight_kg),
                    distance_km=float(data.distance_km),
                    origin_city=data.origin_city,
                    dest_city=data.dest_city,
                ),
                **kw,
            ),
            service_name="gateway_bff",
            target_service="tariff_service",
            method="CalculatePrice",
            timeout=self._timeout,
            max_attempts=self._max_attempts,
        )
        return PriceCalculationResultDTO(
            tariff_id=UUID(resp.tariff_id),
            tariff_name=resp.tariff_name,
            estimated_distance_km=float(resp.estimated_distance_km or data.distance_km),
            base_price=Decimal(str(round(resp.base_price, 2))),
            weight_price=Decimal(str(round(resp.weight_price, 2))),
            distance_price=Decimal(str(round(resp.distance_price, 2))),
            total_price=Decimal(str(round(resp.total_price, 2))),
            estimated_delivery_days=int(resp.estimated_delivery_days),
        )
