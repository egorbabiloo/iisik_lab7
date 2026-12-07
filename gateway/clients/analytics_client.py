# -*- coding: utf-8 -*-
"""
AnalyticsClient: resilient gRPC client for AnalyticsService (delivery.analytics.v1.AnalyticsService).
Includes timeout/retry resilience and Redis cache-aside for heavy analytics aggregation queries.
"""

from datetime import date, datetime
from decimal import Decimal
from typing import Any, List, Optional
from uuid import UUID

import grpc

from generated import analytics_service_pb2 as pb2
from generated import analytics_service_pb2_grpc as pb2_grpc
from gateway.clients.base import AnalyticsClientProtocol
from services.analytics_service.schemas import (
    AnalyticsSummaryDTO,
    DailyDeliveryStatsDTO,
    DateRangeInputDTO,
    ShipmentStreamEventDTO,
)
from services.common.cache import RedisCacheService, get_cache
from services.common.grpc_config import actor_to_proto, get_grpc_address
from services.common.resilience import execute_grpc_with_retry
from services.common.security import ROLE_ADMIN, AuthenticatedUser, require_roles

ANALYTICS_CACHE_TTL_SEC = 45


class AnalyticsClient(AnalyticsClientProtocol):
    def __init__(
        self,
        target: Optional[str] = None,
        channel: Optional[grpc.Channel] = None,
        timeout: Optional[float] = None,
        max_attempts: Optional[int] = None,
        cache: Optional[RedisCacheService] = None,
    ) -> None:
        self._target = target or get_grpc_address("analytics")
        self._channel = channel
        self._timeout = timeout
        self._max_attempts = max_attempts
        self._cache = cache

    def _get_cache(self) -> RedisCacheService:
        return self._cache or get_cache()

    def _stub(self) -> pb2_grpc.AnalyticsServiceStub:
        if self._channel is None:
            self._channel = grpc.insecure_channel(self._target)
        return pb2_grpc.AnalyticsServiceStub(self._channel)

    def get_analytics_summary(
        self, range_dto: DateRangeInputDTO, actor: Optional[AuthenticatedUser] = None
    ) -> AnalyticsSummaryDTO:
        if actor is not None:
            require_roles(actor, [ROLE_ADMIN], "analyticsSummary")

        cache_key = f"analytics:summary:{range_dto.start_date.isoformat()}:{range_dto.end_date.isoformat()}"
        cached = self._get_cache().get_json(cache_key, service="gateway_bff")
        if cached is not None:
            return AnalyticsSummaryDTO.model_validate(cached)

        resp = execute_grpc_with_retry(
            lambda **kw: self._stub().GetAnalyticsSummary(
                pb2.GetAnalyticsSummaryRequest(
                    start_date=range_dto.start_date.isoformat(),
                    end_date=range_dto.end_date.isoformat(),
                    actor=actor_to_proto(actor, pb2.AnalyticsActorContext),
                ),
                **kw,
            ),
            service_name="gateway_bff",
            target_service="analytics_service",
            method="GetAnalyticsSummary",
            timeout=self._timeout,
            max_attempts=self._max_attempts,
        )
        dto = AnalyticsSummaryDTO(
            period_start=datetime.fromisoformat(resp.period_start.replace("Z", "+00:00")),
            period_end=datetime.fromisoformat(resp.period_end.replace("Z", "+00:00")),
            total_shipments=resp.total_shipments,
            delivered_shipments=resp.delivered_shipments,
            total_revenue=Decimal(str(round(resp.total_revenue, 2))),
            average_delivery_duration_min=float(resp.average_delivery_duration_min),
            sla_compliance_rate=float(resp.sla_compliance_rate),
            avg_delivery_duration_hours=float(resp.avg_delivery_duration_hours),
        )
        self._get_cache().set_json(cache_key, dto.model_dump(mode="json"), ttl_seconds=ANALYTICS_CACHE_TTL_SEC)
        return dto

    def list_stream_events(
        self,
        event_type: Optional[str] = None,
        shipment_id: Optional[UUID | str] = None,
        limit: int = 50,
        offset: int = 0,
    ) -> List[ShipmentStreamEventDTO]:
        resp = execute_grpc_with_retry(
            lambda **kw: self._stub().ListStreamEvents(
                pb2.ListStreamEventsRequest(
                    event_type=event_type or "",
                    shipment_id=str(shipment_id) if shipment_id else "",
                    limit=limit,
                ),
                **kw,
            ),
            service_name="gateway_bff",
            target_service="analytics_service",
            method="ListStreamEvents",
            timeout=self._timeout,
            max_attempts=self._max_attempts,
        )
        return [
            ShipmentStreamEventDTO(
                event_id=UUID(ev.event_id),
                event_time=datetime.fromisoformat(ev.event_time.replace("Z", "+00:00")),
                event_type=ev.event_type,
                shipment_id=UUID(ev.shipment_id),
                client_id=UUID(ev.client_id),
                tariff_id=UUID(ev.tariff_id),
                weight_kg=Decimal(str(round(ev.weight_kg, 2))),
                price=Decimal(str(round(ev.price, 2))),
                origin_city=ev.origin_city,
                dest_city=ev.dest_city,
                total_distance_km=Decimal(str(round(ev.total_distance_km, 2))),
                courier_id=UUID(ev.courier_id) if ev.courier_id else None,
                is_delayed=bool(ev.is_delayed),
            )
            for ev in resp.events
        ]

    def get_daily_stats(
        self, start_date: Any, end_date: Any
    ) -> List[DailyDeliveryStatsDTO]:
        s_str = start_date.isoformat() if hasattr(start_date, "isoformat") else str(start_date)
        e_str = end_date.isoformat() if hasattr(end_date, "isoformat") else str(end_date)
        resp = execute_grpc_with_retry(
            lambda **kw: self._stub().GetDailyStats(
                pb2.GetDailyStatsRequest(start_date=s_str, end_date=e_str), **kw
            ),
            service_name="gateway_bff",
            target_service="analytics_service",
            method="GetDailyStats",
            timeout=self._timeout,
            max_attempts=self._max_attempts,
        )
        return [
            DailyDeliveryStatsDTO(
                report_date=date.fromisoformat(st.report_date),
                tariff_code=st.tariff_code,
                shipments_count=st.shipments_count,
                delivered_count=st.delivered_count,
                total_revenue=Decimal(str(round(st.total_revenue, 2))),
                avg_delivery_time_min=Decimal(str(round(st.avg_delivery_time_min, 2))),
                sla_compliance_rate=Decimal(str(round(st.sla_compliance_rate, 4))),
            )
            for st in resp.stats
        ]
