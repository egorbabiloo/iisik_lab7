# -*- coding: utf-8 -*-
"""
gRPC Server & Kafka Producer Integration for CourierService (delivery.courier.v1.CourierService).
Publishes CourierLocationUpdatedEvent to Kafka topic `courier.location_updated`.
"""

from concurrent import futures
import logging
from typing import Optional

import grpc

from generated import courier_service_pb2 as pb2
from generated import courier_service_pb2_grpc as pb2_grpc
from services.common.grpc_config import (
    GRPC_PORTS,
    abort_with_domain_error,
    actor_from_proto,
)
from services.common.kafka_bus import (
    TOPIC_COURIER_LOCATION_UPDATED,
    KafkaEventProducer,
    get_shared_producer,
)
from services.common.logging_config import get_distributed_logger, grpc_server_context, log_event
from services.courier_service.schemas import CourierFilterDTO, CourierSortDTO
from services.courier_service.service import CourierService

logger = get_distributed_logger("courier_service")


def _courier_dto_to_proto(c) -> pb2.CourierInfo:
    has_loc = c.current_lat is not None and c.current_lon is not None
    return pb2.CourierInfo(
        id=str(c.id),
        user_id=str(c.user_id),
        transport_type=c.transport_type,
        vehicle_plate=c.vehicle_plate or "",
        max_payload_kg=float(c.max_payload_kg),
        current_status=c.current_status,
        has_location=has_loc,
        current_lat=float(c.current_lat) if c.current_lat is not None else 0.0,
        current_lon=float(c.current_lon) if c.current_lon is not None else 0.0,
        rating=float(c.rating),
        total_deliveries=int(c.total_deliveries),
        updated_at=c.updated_at.isoformat() if c.updated_at else "",
    )


class CourierGrpcServicer(pb2_grpc.CourierServiceServicer):
    def __init__(
        self,
        service: Optional[CourierService] = None,
        producer: Optional[KafkaEventProducer] = None,
    ) -> None:
        self._service = service or CourierService()
        self._producer = producer

    def _get_producer(self) -> KafkaEventProducer:
        return self._producer or get_shared_producer()

    def CheckCourierAvailability(self, request, context):
        with grpc_server_context(context, "courier_service", "CheckCourierAvailability"):
            try:
                res = self._service.check_availability(request.courier_id, float(request.parcel_weight_kg))
                return pb2.CheckAvailabilityResponse(
                    courier_id=str(res["courier_id"]),
                    is_available=bool(res["is_available"]),
                    current_status=res["current_status"],
                    max_payload_kg=float(res["max_payload_kg"]),
                )
            except Exception as exc:
                abort_with_domain_error(context, exc)

    def SetCourierBusy(self, request, context):
        with grpc_server_context(context, "courier_service", "SetCourierBusy"):
            try:
                updated = self._service.update_status(request.courier_id, "BUSY")
                return pb2.CourierStatusResponse(
                    courier_id=str(updated.id),
                    updated_status=updated.current_status,
                    success=True,
                )
            except Exception as exc:
                abort_with_domain_error(context, exc)

    def ReleaseCourier(self, request, context):
        with grpc_server_context(context, "courier_service", "ReleaseCourier"):
            try:
                updated = self._service.update_status(request.courier_id, "AVAILABLE")
                if request.increment_deliveries:
                    updated = self._service.increment_deliveries(request.courier_id)
                return pb2.CourierStatusResponse(
                    courier_id=str(updated.id),
                    updated_status=updated.current_status,
                    success=True,
                )
            except Exception as exc:
                abort_with_domain_error(context, exc)

    def GetCourierLocation(self, request, context):
        with grpc_server_context(context, "courier_service", "GetCourierLocation"):
            try:
                loc = self._service.get_location(request.courier_id)
                if not loc or loc.latitude is None or loc.longitude is None:
                    return pb2.CourierLocationResponse(
                        courier_id=request.courier_id,
                        latitude=0.0,
                        longitude=0.0,
                        has_location=False,
                    )
                return pb2.CourierLocationResponse(
                    courier_id=str(loc.courier_id),
                    latitude=float(loc.latitude),
                    longitude=float(loc.longitude),
                    has_location=True,
                )
            except Exception as exc:
                abort_with_domain_error(context, exc)

    def GetCourierById(self, request, context):
        with grpc_server_context(context, "courier_service", "GetCourierById"):
            try:
                c = self._service.get_by_id(request.courier_id)
                if not c:
                    return pb2.CourierResponse(found=False)
                return pb2.CourierResponse(found=True, courier=_courier_dto_to_proto(c))
            except Exception as exc:
                abort_with_domain_error(context, exc)

    def GetCourierByUserId(self, request, context):
        with grpc_server_context(context, "courier_service", "GetCourierByUserId"):
            try:
                c = self._service.get_by_user_id(request.user_id)
                if not c:
                    return pb2.CourierResponse(found=False)
                return pb2.CourierResponse(found=True, courier=_courier_dto_to_proto(c))
            except Exception as exc:
                abort_with_domain_error(context, exc)

    def ListCouriers(self, request, context):
        with grpc_server_context(context, "courier_service", "ListCouriers"):
            try:
                if request.status:
                    items = self._service.list_by_status(request.status)
                else:
                    items = self._service.list_all()
                return pb2.ListCouriersResponse(couriers=[_courier_dto_to_proto(c) for c in items])
            except Exception as exc:
                abort_with_domain_error(context, exc)

    def FilterAndSortCouriers(self, request, context):
        with grpc_server_context(context, "courier_service", "FilterAndSortCouriers"):
            try:
                actor = actor_from_proto(request.actor) if request.HasField("actor") else None
                filter_dto = CourierFilterDTO(
                    status=request.status or None,
                    transport_type=request.transport_type or None,
                    min_payload_kg=request.min_payload_kg if request.has_min_payload_kg else None,
                    min_rating=request.min_rating if request.has_min_rating else None,
                )
                sort_dto = CourierSortDTO(
                    field=request.sort_field or "RATING",
                    direction=request.sort_direction or "DESC",
                )
                items = self._service.filter_and_sort_couriers(
                    filter_dto=filter_dto, sort_dto=sort_dto, actor=actor
                )
                return pb2.ListCouriersResponse(couriers=[_courier_dto_to_proto(c) for c in items])
            except Exception as exc:
                abort_with_domain_error(context, exc)

    def UpdateCourierStatus(self, request, context):
        with grpc_server_context(context, "courier_service", "UpdateCourierStatus"):
            try:
                actor = actor_from_proto(request.actor) if request.HasField("actor") else None
                updated = self._service.update_status(request.courier_id, request.status, actor=actor)
                return pb2.CourierResponse(found=True, courier=_courier_dto_to_proto(updated))
            except Exception as exc:
                abort_with_domain_error(context, exc)

    def UpdateCourierLocation(self, request, context):
        with grpc_server_context(context, "courier_service", "UpdateCourierLocation"):
            try:
                actor = actor_from_proto(request.actor) if request.HasField("actor") else None
                ok = self._service.update_location(
                    request.courier_id, float(request.latitude), float(request.longitude), actor=actor
                )
                if ok:
                    try:
                        self._get_producer().publish(
                            topic=TOPIC_COURIER_LOCATION_UPDATED,
                            event_type="CourierLocationUpdatedEvent",
                            key=str(request.courier_id),
                            service_name="courier_service",
                            payload={
                                "courierId": str(request.courier_id),
                                "latitude": float(request.latitude),
                                "longitude": float(request.longitude),
                            },
                        )
                    except Exception as k_exc:
                        log_event(
                            logger,
                            logging.WARNING,
                            f"Kafka publish courier.location_updated degraded: {k_exc}",
                            service="courier_service",
                            stage="UpdateCourierLocation.KafkaPublish",
                            event="graceful_degradation",
                            topic=TOPIC_COURIER_LOCATION_UPDATED,
                            status="DEGRADED",
                            error_type=type(k_exc).__name__,
                            error_message=str(k_exc),
                        )
                return pb2.UpdateCourierLocationResponse(success=bool(ok))
            except Exception as exc:
                abort_with_domain_error(context, exc)

    def GetPerformanceStats(self, request, context):
        with grpc_server_context(context, "courier_service", "GetPerformanceStats"):
            try:
                actor = actor_from_proto(request.actor) if request.HasField("actor") else None
                stats = self._service.get_performance_stats(actor=actor)
                resp = pb2.PerformanceStatsResponse(
                    total_couriers=stats.total_couriers,
                    available_couriers=stats.available_couriers,
                    busy_couriers=stats.busy_couriers,
                    offline_couriers=stats.offline_couriers,
                    average_rating=float(stats.average_rating),
                    total_delivered_count=stats.total_delivered_count,
                    has_top_performer=stats.top_performer is not None,
                )
                if stats.top_performer is not None:
                    resp.top_performer.CopyFrom(_courier_dto_to_proto(stats.top_performer))
                return resp
            except Exception as exc:
                abort_with_domain_error(context, exc)


def create_server(port: Optional[int] = None, max_workers: int = 8) -> grpc.Server:
    bind_port = port or GRPC_PORTS["courier"]
    server = grpc.server(futures.ThreadPoolExecutor(max_workers=max_workers))
    pb2_grpc.add_CourierServiceServicer_to_server(CourierGrpcServicer(), server)
    server.add_insecure_port(f"0.0.0.0:{bind_port}")
    return server


def serve() -> None:
    logging.basicConfig(level=logging.INFO)
    port = GRPC_PORTS["courier"]
    server = create_server(port=port)
    server.start()
    logger.info("CourierService gRPC server listening on 0.0.0.0:%s", port)
    server.wait_for_termination()


if __name__ == "__main__":
    serve()
