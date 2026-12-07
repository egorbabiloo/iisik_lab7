# -*- coding: utf-8 -*-
"""
gRPC Server & Kafka Consumer/Producer Integration for RouteService (delivery.route.v1.RouteService).
- Consumes `shipment.created` -> builds 3-stage route in route_db -> publishes `route.built`
- Consumes `delivery.status_changed` / `delivery.completed` -> updates route stages in route_db
"""

from concurrent import futures
from datetime import datetime, timedelta, timezone
from decimal import Decimal
import logging
import math
from typing import Any, Dict, Optional
from uuid import UUID

import grpc

from generated import route_service_pb2 as pb2
from generated import route_service_pb2_grpc as pb2_grpc
from services.common.cache import get_cache
from services.common.database import session_scope
from services.common.exceptions import ValidationError
from services.common.grpc_config import GRPC_PORTS, abort_with_domain_error
from services.common.kafka_bus import (
    TOPIC_DELIVERY_COMPLETED,
    TOPIC_DELIVERY_STATUS_CHANGED,
    TOPIC_ROUTE_BUILT,
    TOPIC_SHIPMENT_CREATED,
    KafkaConsumerWorker,
    KafkaEventProducer,
    get_shared_producer,
)
from services.common.logging_config import get_distributed_logger, grpc_server_context
from services.route_service.repository import RouteRepository
from services.route_service.schemas import CreateRouteInputDTO, CreateRouteStageInputDTO
from services.route_service.service import RouteService

logger = get_distributed_logger("route_service")


def _stage_dto_to_proto(st) -> pb2.StageInfo:
    return pb2.StageInfo(
        stage_id=str(st.id),
        stage_order=int(st.stage_order),
        stage_type=st.stage_type,
        origin_point=st.origin_point,
        dest_point=st.dest_point,
        status=st.status,
        planned_start=st.planned_start.isoformat() if st.planned_start else "",
        planned_end=st.planned_end.isoformat() if st.planned_end else "",
    )


def _route_dto_to_proto(r) -> pb2.RouteDetailsResponse:
    return pb2.RouteDetailsResponse(
        route_id=str(r.id),
        shipment_id=str(r.shipment_id),
        total_distance_km=float(r.total_distance_km),
        current_stage_order=int(r.current_stage_order),
        status=r.status,
        stages=[_stage_dto_to_proto(s) for s in (r.stages or [])],
        estimated_duration_min=int(r.estimated_duration_min),
        created_at=r.created_at.isoformat() if r.created_at else "",
        found=True,
    )


def _haversine_km(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    r = 6371.0
    p1, p2 = math.radians(lat1), math.radians(lat2)
    dp = math.radians(lat2 - lat1)
    dl = math.radians(lon2 - lon1)
    a = math.sin(dp / 2) ** 2 + math.cos(p1) * math.cos(p2) * math.sin(dl / 2) ** 2
    dist = 2 * r * math.atan2(math.sqrt(a), math.sqrt(1 - a))
    return round(max(dist, 15.0), 2)


def build_route_for_shipment(
    service: RouteService,
    shipment_id: str,
    origin_city: str,
    dest_city: str,
    origin_address: str = "",
    dest_address: str = "",
    origin_lat: float = 53.9006,
    origin_lon: float = 27.5590,
    dest_lat: float = 52.0976,
    dest_lon: float = 23.7341,
):
    """Idempotently builds route and 3 stages (PICKUP, MAIN_TRANSIT, LAST_MILE) in route_db."""
    existing = service.get_by_shipment_id(shipment_id)
    if existing:
        return existing

    if origin_city.strip().lower() == dest_city.strip().lower():
        dist_km = 25.0
    else:
        dist_km = _haversine_km(origin_lat, origin_lon, dest_lat, dest_lon)
        if dist_km < 50.0:
            dist_km = 350.0

    est_min = int(dist_km * 1.1)
    now = datetime.now(timezone.utc)

    route = service.create_route(
        CreateRouteInputDTO(
            shipment_id=UUID(str(shipment_id)),
            total_distance_km=Decimal(str(dist_km)),
            estimated_duration_min=est_min,
            current_stage_order=1,
            status="ACTIVE",
        )
    )

    origin_label = f"{origin_city}, {origin_address}".strip(", ")
    dest_label = f"{dest_city}, {dest_address}".strip(", ")

    stages = []
    s1 = service.add_route_stage(
        CreateRouteStageInputDTO(
            route_id=route.id,
            stage_order=1,
            stage_type="PICKUP",
            origin_point=origin_label,
            dest_point=f"Сортировочный хаб {origin_city}",
            planned_start=now + timedelta(minutes=30),
            planned_end=now + timedelta(hours=2),
            status="PENDING",
        )
    )
    stages.append(s1)

    if origin_city.strip().lower() != dest_city.strip().lower():
        s2 = service.add_route_stage(
            CreateRouteStageInputDTO(
                route_id=route.id,
                stage_order=2,
                stage_type="MAIN_TRANSIT",
                origin_point=f"Хаб {origin_city}",
                dest_point=f"Хаб {dest_city}",
                planned_start=now + timedelta(hours=3),
                planned_end=now + timedelta(hours=8),
                status="PENDING",
            )
        )
        s3 = service.add_route_stage(
            CreateRouteStageInputDTO(
                route_id=route.id,
                stage_order=3,
                stage_type="LAST_MILE",
                origin_point=f"Хаб {dest_city}",
                dest_point=dest_label,
                planned_start=now + timedelta(hours=9),
                planned_end=now + timedelta(hours=12),
                status="PENDING",
            )
        )
        stages.extend([s2, s3])
    else:
        s2 = service.add_route_stage(
            CreateRouteStageInputDTO(
                route_id=route.id,
                stage_order=2,
                stage_type="LAST_MILE",
                origin_point=f"Хаб {origin_city}",
                dest_point=dest_label,
                planned_start=now + timedelta(hours=2),
                planned_end=now + timedelta(hours=4),
                status="PENDING",
            )
        )
        stages.append(s2)

    return service.get_by_id(route.id)


class RouteKafkaHandlers:
    """Kafka consumer handlers for RouteService."""

    def __init__(
        self,
        service: Optional[RouteService] = None,
        producer: Optional[KafkaEventProducer] = None,
    ) -> None:
        self._service = service or RouteService()
        self._producer = producer

    def _get_producer(self) -> KafkaEventProducer:
        return self._producer or get_shared_producer()

    def on_shipment_created(self, envelope: Dict[str, Any]) -> None:
        payload = envelope.get("payload")
        if not isinstance(payload, dict):
            raise ValidationError("ShipmentCreatedEvent payload must be a JSON object")
        shipment_id = payload.get("shipmentId")
        if not shipment_id:
            raise ValidationError("ShipmentCreatedEvent requires shipmentId")
        UUID(str(shipment_id))
        existing = self._service.get_by_shipment_id(shipment_id)
        if existing:
            return

        route = build_route_for_shipment(
            service=self._service,
            shipment_id=shipment_id,
            origin_city=payload.get("originCity", "Минск"),
            dest_city=payload.get("destCity", "Брест"),
            origin_address=payload.get("originAddress", ""),
            dest_address=payload.get("destAddress", ""),
            origin_lat=float(payload.get("originLat", 53.9006)),
            origin_lon=float(payload.get("originLon", 27.5590)),
            dest_lat=float(payload.get("destLat", 52.0976)),
            dest_lon=float(payload.get("destLon", 23.7341)),
        )
        first_stage = route.stages[0] if route and route.stages else None
        if route and first_stage:
            self._get_producer().publish(
                topic=TOPIC_ROUTE_BUILT,
                event_type="RouteBuiltEvent",
                key=str(shipment_id),
                payload={
                    "routeId": str(route.id),
                    "shipmentId": str(shipment_id),
                    "totalDistanceKm": float(route.total_distance_km),
                    "estimatedDurationMin": int(route.estimated_duration_min),
                    "firstStageId": str(first_stage.id),
                    "firstStageType": first_stage.stage_type,
                },
            )

    def on_delivery_status_changed(self, envelope: Dict[str, Any]) -> None:
        payload = envelope.get("payload", {})
        shipment_id = payload.get("shipmentId")
        new_status = str(payload.get("newStatus", "")).upper()
        if not shipment_id:
            return
        route = self._service.get_by_shipment_id(shipment_id)
        if not route or not route.stages:
            return
        if new_status == "PICKED_UP":
            self._service.update_stage_status(route.stages[0].id, "COMPLETED")
            if len(route.stages) > 1:
                self._service.update_stage_status(route.stages[1].id, "IN_PROGRESS")
                with session_scope("route_db") as sess:
                    RouteRepository(sess).update_route_status(route.id, "ACTIVE", current_stage_order=2)
            get_cache().delete(f"route:shipment:{shipment_id}", f"route:id:{route.id}", service="route_service")
        elif new_status in ("IN_TRANSIT", "AT_HUB") and len(route.stages) > 1:
            self._service.update_stage_status(route.stages[0].id, "COMPLETED")
            self._service.update_stage_status(route.stages[1].id, "IN_PROGRESS")
            get_cache().delete(f"route:shipment:{shipment_id}", f"route:id:{route.id}", service="route_service")

    def on_delivery_completed(self, envelope: Dict[str, Any]) -> None:
        payload = envelope.get("payload", {})
        shipment_id = payload.get("shipmentId")
        if not shipment_id:
            return
        route = self._service.get_by_shipment_id(shipment_id)
        if not route:
            return
        for st in route.stages or []:
            self._service.update_stage_status(st.id, "COMPLETED")
        with session_scope("route_db") as sess:
            RouteRepository(sess).update_route_status(
                route.id, "COMPLETED", current_stage_order=len(route.stages or []) or 1
            )
        get_cache().delete(f"route:shipment:{shipment_id}", f"route:id:{route.id}", service="route_service")


class RouteGrpcServicer(pb2_grpc.RouteServiceServicer):
    def __init__(self, service: Optional[RouteService] = None) -> None:
        self._service = service or RouteService()

    def BuildRoute(self, request, context):
        with grpc_server_context(context, "route_service", "BuildRoute"):
            try:
                route = build_route_for_shipment(
                    service=self._service,
                    shipment_id=request.shipment_id,
                    origin_city=request.origin_city or "Минск",
                    dest_city=request.dest_city or "Брест",
                    origin_lat=float(request.origin_lat or 53.9006),
                    origin_lon=float(request.origin_lon or 27.5590),
                    dest_lat=float(request.dest_lat or 52.0976),
                    dest_lon=float(request.dest_lon or 23.7341),
                )
                return pb2.BuildRouteResponse(
                    route_id=str(route.id),
                    shipment_id=str(route.shipment_id),
                    total_distance_km=float(route.total_distance_km),
                    estimated_duration_min=int(route.estimated_duration_min),
                    stages=[_stage_dto_to_proto(s) for s in (route.stages or [])],
                )
            except Exception as exc:
                abort_with_domain_error(context, exc)

    def GetRouteByShipmentId(self, request, context):
        with grpc_server_context(context, "route_service", "GetRouteByShipmentId"):
            try:
                r = self._service.get_by_shipment_id(request.shipment_id)
                if not r:
                    return pb2.RouteDetailsResponse(found=False)
                return _route_dto_to_proto(r)
            except Exception as exc:
                abort_with_domain_error(context, exc)

    def GetRouteById(self, request, context):
        with grpc_server_context(context, "route_service", "GetRouteById"):
            try:
                r = self._service.get_by_id(request.route_id)
                if not r:
                    return pb2.RouteDetailsResponse(found=False)
                return _route_dto_to_proto(r)
            except Exception as exc:
                abort_with_domain_error(context, exc)

    def GetStagesByRouteId(self, request, context):
        with grpc_server_context(context, "route_service", "GetStagesByRouteId"):
            try:
                stages = self._service.get_stages_by_route_id(request.route_id)
                return pb2.GetStagesByRouteIdResponse(
                    stages=[_stage_dto_to_proto(s) for s in stages]
                )
            except Exception as exc:
                abort_with_domain_error(context, exc)

    def UpdateStageStatus(self, request, context):
        with grpc_server_context(context, "route_service", "UpdateStageStatus"):
            try:
                updated = self._service.update_stage_status(request.stage_id, request.status)
                if updated is not None:
                    get_cache().delete_pattern("route:*", service="route_service")
                return pb2.RouteStageResponse(
                    stage_id=request.stage_id,
                    success=updated is not None,
                )
            except Exception as exc:
                abort_with_domain_error(context, exc)


def create_kafka_worker(group_id: str = "route-service-group") -> KafkaConsumerWorker:
    handlers = RouteKafkaHandlers()
    return KafkaConsumerWorker(
        group_id=group_id,
        handlers={
            TOPIC_SHIPMENT_CREATED: handlers.on_shipment_created,
            TOPIC_DELIVERY_STATUS_CHANGED: handlers.on_delivery_status_changed,
            TOPIC_DELIVERY_COMPLETED: handlers.on_delivery_completed,
        },
        service_name="route_service",
    )


def create_server(port: Optional[int] = None, max_workers: int = 8) -> grpc.Server:
    bind_port = port or GRPC_PORTS["route"]
    server = grpc.server(futures.ThreadPoolExecutor(max_workers=max_workers))
    pb2_grpc.add_RouteServiceServicer_to_server(RouteGrpcServicer(), server)
    server.add_insecure_port(f"0.0.0.0:{bind_port}")
    return server


def serve() -> None:
    logging.basicConfig(level=logging.INFO)
    port = GRPC_PORTS["route"]
    worker = create_kafka_worker()
    worker.start()
    server = create_server(port=port)
    server.start()
    logger.info("RouteService gRPC server listening on 0.0.0.0:%s + Kafka consumer active", port)
    try:
        server.wait_for_termination()
    finally:
        worker.stop()


if __name__ == "__main__":
    serve()
