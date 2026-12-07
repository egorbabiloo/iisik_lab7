# -*- coding: utf-8 -*-
"""
gRPC Server & Kafka Consumer Integration for AnalyticsService (delivery.analytics.v1.AnalyticsService).
Consumes `shipment.created`, `delivery.assigned`, `delivery.status_changed`, `delivery.completed`
and persists analytics stream events into analytics_db.
"""

from concurrent import futures
from datetime import date, datetime, timezone
from decimal import Decimal
import logging
from typing import Any, Dict, Optional
import uuid

import grpc

from generated import analytics_service_pb2 as pb2
from generated import analytics_service_pb2_grpc as pb2_grpc
from services.analytics_service.models import EventShipmentStream
from services.analytics_service.repository import AnalyticsRepository
from services.analytics_service.schemas import DateRangeInputDTO
from services.analytics_service.service import AnalyticsService
from services.common.cache import get_cache
from services.common.database import session_scope
from services.common.exceptions import ValidationError
from services.common.grpc_config import GRPC_PORTS, abort_with_domain_error, actor_from_proto
from services.common.kafka_bus import (
    TOPIC_DELIVERY_ASSIGNED,
    TOPIC_DELIVERY_COMPLETED,
    TOPIC_DELIVERY_STATUS_CHANGED,
    TOPIC_SHIPMENT_CREATED,
    KafkaConsumerWorker,
)
from services.common.logging_config import get_distributed_logger, grpc_server_context

logger = get_distributed_logger("analytics_service")


class AnalyticsKafkaHandlers:
    """Kafka consumer handlers recording real events in analytics_db."""

    def _record_event(
        self,
        event_id_str: Optional[str],
        event_type: str,
        payload: Dict[str, Any],
    ) -> None:
        if not isinstance(payload, dict):
            raise ValidationError("Analytics Kafka event payload must be a JSON object")
        shipment_id = payload.get("shipmentId")
        client_id = payload.get("clientId")
        tariff_id = payload.get("tariffId")
        if not shipment_id:
            raise ValidationError("Analytics Kafka event requires shipmentId")

        # Provide valid UUID fallbacks only if optional metadata omitted
        cid = uuid.UUID(str(client_id)) if client_id else uuid.UUID("3fa85f64-5717-4562-b3fc-2c963f66afa6")
        tid = uuid.UUID(str(tariff_id)) if tariff_id else uuid.UUID("7e4f1a20-3342-4f10-91ab-6b1e7c9f8001")
        courier_raw = payload.get("courierId")
        courier_uid = uuid.UUID(str(courier_raw)) if courier_raw else None

        ev_id = uuid.UUID(str(event_id_str)) if event_id_str else uuid.uuid4()

        with session_scope("analytics_db") as sess:
            repo = AnalyticsRepository(sess)
            ev = EventShipmentStream(
                event_id=ev_id,
                event_time=datetime.now(timezone.utc),
                event_type=event_type,
                shipment_id=uuid.UUID(str(shipment_id)),
                client_id=cid,
                tariff_id=tid,
                weight_kg=Decimal(str(payload.get("weightKg", 1.0))),
                price=Decimal(str(payload.get("price") or payload.get("calculatedPrice") or 0.0)),
                origin_city=str(payload.get("originCity") or "Минск"),
                dest_city=str(payload.get("destCity") or "Брест"),
                total_distance_km=Decimal(str(payload.get("totalDistanceKm", 350.0))),
                courier_id=courier_uid,
                is_delayed=False,
            )
            repo.record_stream_event(ev)

        get_cache().delete_pattern("analytics:summary:*", service="analytics_service")

    def on_shipment_created(self, envelope: Dict[str, Any]) -> None:
        self._record_event(envelope.get("eventId"), "CREATED", envelope.get("payload", {}))

    def on_delivery_assigned(self, envelope: Dict[str, Any]) -> None:
        self._record_event(envelope.get("eventId"), "ASSIGNED", envelope.get("payload", {}))

    def on_delivery_status_changed(self, envelope: Dict[str, Any]) -> None:
        payload = envelope.get("payload", {})
        ev_type = str(payload.get("newStatus") or "IN_TRANSIT").upper()
        self._record_event(envelope.get("eventId"), ev_type, payload)

    def on_delivery_completed(self, envelope: Dict[str, Any]) -> None:
        self._record_event(envelope.get("eventId"), "DELIVERED", envelope.get("payload", {}))


class AnalyticsGrpcServicer(pb2_grpc.AnalyticsServiceServicer):
    def __init__(self, service: Optional[AnalyticsService] = None) -> None:
        self._service = service or AnalyticsService()

    def GetAnalyticsSummary(self, request, context):
        with grpc_server_context(context, "analytics_service", "GetAnalyticsSummary"):
            try:
                actor = actor_from_proto(request.actor) if request.HasField("actor") else None
                range_dto = DateRangeInputDTO(
                    start_date=datetime.fromisoformat(request.start_date.replace("Z", "+00:00")),
                    end_date=datetime.fromisoformat(request.end_date.replace("Z", "+00:00")),
                )
                res = self._service.get_analytics_summary(range_dto, actor=actor)
                return pb2.AnalyticsSummaryResponse(
                    period_start=res.period_start.isoformat(),
                    period_end=res.period_end.isoformat(),
                    total_shipments=res.total_shipments,
                    delivered_shipments=res.delivered_shipments,
                    total_revenue=float(res.total_revenue),
                    average_delivery_duration_min=float(res.average_delivery_duration_min),
                    sla_compliance_rate=float(res.sla_compliance_rate),
                    avg_delivery_duration_hours=float(res.avg_delivery_duration_hours or 0.0),
                )
            except Exception as exc:
                abort_with_domain_error(context, exc)

    def ListStreamEvents(self, request, context):
        with grpc_server_context(context, "analytics_service", "ListStreamEvents"):
            try:
                events = self._service.list_stream_events(
                    event_type=request.event_type or None,
                    shipment_id=uuid.UUID(request.shipment_id) if request.shipment_id else None,
                    limit=request.limit or 50,
                )
                return pb2.ListStreamEventsResponse(
                    events=[
                        pb2.StreamEventItem(
                            event_id=str(e.event_id),
                            event_time=e.event_time.isoformat(),
                            event_type=e.event_type,
                            shipment_id=str(e.shipment_id),
                            client_id=str(e.client_id),
                            tariff_id=str(e.tariff_id),
                            weight_kg=float(e.weight_kg),
                            price=float(e.price),
                            origin_city=e.origin_city,
                            dest_city=e.dest_city,
                            total_distance_km=float(e.total_distance_km),
                            courier_id=str(e.courier_id) if e.courier_id else "",
                            is_delayed=bool(e.is_delayed),
                        )
                        for e in events
                    ]
                )
            except Exception as exc:
                abort_with_domain_error(context, exc)

    def GetDailyStats(self, request, context):
        with grpc_server_context(context, "analytics_service", "GetDailyStats"):
            try:
                s_date = date.fromisoformat(request.start_date)
                e_date = date.fromisoformat(request.end_date)
                stats = self._service.get_daily_stats(s_date, e_date)
                return pb2.GetDailyStatsResponse(
                    stats=[
                        pb2.DailyStatsItem(
                            report_date=st.report_date.isoformat(),
                            tariff_code=st.tariff_code,
                            shipments_count=st.shipments_count,
                            delivered_count=st.delivered_count,
                            total_revenue=float(st.total_revenue),
                            avg_delivery_time_min=float(st.avg_delivery_time_min),
                            sla_compliance_rate=float(st.sla_compliance_rate),
                        )
                        for st in stats
                    ]
                )
            except Exception as exc:
                abort_with_domain_error(context, exc)


def create_kafka_worker(group_id: str = "analytics-service-group") -> KafkaConsumerWorker:
    handlers = AnalyticsKafkaHandlers()
    return KafkaConsumerWorker(
        group_id=group_id,
        handlers={
            TOPIC_SHIPMENT_CREATED: handlers.on_shipment_created,
            TOPIC_DELIVERY_ASSIGNED: handlers.on_delivery_assigned,
            TOPIC_DELIVERY_STATUS_CHANGED: handlers.on_delivery_status_changed,
            TOPIC_DELIVERY_COMPLETED: handlers.on_delivery_completed,
        },
        service_name="analytics_service",
    )


def create_server(port: Optional[int] = None, max_workers: int = 8) -> grpc.Server:
    bind_port = port or GRPC_PORTS["analytics"]
    server = grpc.server(futures.ThreadPoolExecutor(max_workers=max_workers))
    pb2_grpc.add_AnalyticsServiceServicer_to_server(AnalyticsGrpcServicer(), server)
    server.add_insecure_port(f"0.0.0.0:{bind_port}")
    return server


def serve() -> None:
    logging.basicConfig(level=logging.INFO)
    port = GRPC_PORTS["analytics"]
    worker = create_kafka_worker()
    worker.start()
    server = create_server(port=port)
    server.start()
    logger.info("AnalyticsService gRPC server listening on 0.0.0.0:%s + Kafka consumer active", port)
    try:
        server.wait_for_termination()
    finally:
        worker.stop()


if __name__ == "__main__":
    serve()
