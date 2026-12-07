# -*- coding: utf-8 -*-
"""
RouteClient: resilient gRPC client for RouteService (delivery.route.v1.RouteService).
Includes timeout/retry resilience and Redis cache-aside with event-driven invalidation.
"""

from datetime import datetime, timezone
from decimal import Decimal
from typing import List, Optional
from uuid import UUID

import grpc

from generated import route_service_pb2 as pb2
from generated import route_service_pb2_grpc as pb2_grpc
from gateway.clients.base import RouteClientProtocol
from services.common.cache import RedisCacheService, get_cache
from services.common.grpc_config import get_grpc_address
from services.common.resilience import execute_grpc_with_retry
from services.route_service.schemas import RouteDTO, RouteStageDTO

ROUTE_CACHE_TTL_SEC = 60


def _parse_dt(raw: str) -> datetime:
    if raw:
        return datetime.fromisoformat(raw.replace("Z", "+00:00"))
    return datetime.now(timezone.utc)


def _proto_to_stage_dto(st: pb2.StageInfo) -> RouteStageDTO:
    return RouteStageDTO(
        id=UUID(st.stage_id),
        stage_order=int(st.stage_order),
        stage_type=st.stage_type,
        origin_point=st.origin_point,
        dest_point=st.dest_point,
        planned_start=_parse_dt(st.planned_start),
        planned_end=_parse_dt(st.planned_end),
        status=st.status,
    )


def _proto_to_route_dto(r: pb2.RouteDetailsResponse) -> RouteDTO:
    return RouteDTO(
        id=UUID(r.route_id),
        shipment_id=UUID(r.shipment_id),
        total_distance_km=Decimal(str(round(r.total_distance_km, 2))),
        estimated_duration_min=int(r.estimated_duration_min),
        current_stage_order=int(r.current_stage_order),
        status=r.status,
        created_at=_parse_dt(r.created_at),
        stages=[_proto_to_stage_dto(s) for s in r.stages],
    )


class RouteClient(RouteClientProtocol):
    def __init__(
        self,
        target: Optional[str] = None,
        channel: Optional[grpc.Channel] = None,
        timeout: Optional[float] = None,
        max_attempts: Optional[int] = None,
        cache: Optional[RedisCacheService] = None,
    ) -> None:
        self._target = target or get_grpc_address("route")
        self._channel = channel
        self._timeout = timeout
        self._max_attempts = max_attempts
        self._cache = cache

    def _get_cache(self) -> RedisCacheService:
        return self._cache or get_cache()

    def _stub(self) -> pb2_grpc.RouteServiceStub:
        if self._channel is None:
            self._channel = grpc.insecure_channel(self._target)
        return pb2_grpc.RouteServiceStub(self._channel)

    def get_route_by_id(self, route_id: UUID | str) -> Optional[RouteDTO]:
        cache_key = f"route:id:{route_id}"
        cached = self._get_cache().get_json(cache_key, service="gateway_bff")
        if cached is not None:
            return RouteDTO.model_validate(cached)

        resp = execute_grpc_with_retry(
            lambda **kw: self._stub().GetRouteById(pb2.GetRouteByIdRequest(route_id=str(route_id)), **kw),
            service_name="gateway_bff",
            target_service="route_service",
            method="GetRouteById",
            timeout=self._timeout,
            max_attempts=self._max_attempts,
        )
        if not resp.found:
            return None
        dto = _proto_to_route_dto(resp)
        self._get_cache().set_json(cache_key, dto.model_dump(mode="json"), ttl_seconds=ROUTE_CACHE_TTL_SEC)
        return dto

    def get_route_by_shipment_id(self, shipment_id: UUID | str) -> Optional[RouteDTO]:
        cache_key = f"route:shipment:{shipment_id}"
        cached = self._get_cache().get_json(cache_key, service="gateway_bff")
        if cached is not None:
            return RouteDTO.model_validate(cached)

        resp = execute_grpc_with_retry(
            lambda **kw: self._stub().GetRouteByShipmentId(
                pb2.GetRouteRequest(shipment_id=str(shipment_id)), **kw
            ),
            service_name="gateway_bff",
            target_service="route_service",
            method="GetRouteByShipmentId",
            timeout=self._timeout,
            max_attempts=self._max_attempts,
        )
        if not resp.found:
            return None
        dto = _proto_to_route_dto(resp)
        self._get_cache().set_json(cache_key, dto.model_dump(mode="json"), ttl_seconds=ROUTE_CACHE_TTL_SEC)
        return dto

    def get_stages_by_route_id(self, route_id: UUID | str) -> List[RouteStageDTO]:
        resp = execute_grpc_with_retry(
            lambda **kw: self._stub().GetStagesByRouteId(
                pb2.GetStagesByRouteIdRequest(route_id=str(route_id)), **kw
            ),
            service_name="gateway_bff",
            target_service="route_service",
            method="GetStagesByRouteId",
            timeout=self._timeout,
            max_attempts=self._max_attempts,
        )
        return [_proto_to_stage_dto(s) for s in resp.stages]
