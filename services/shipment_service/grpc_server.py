# -*- coding: utf-8 -*-
"""
gRPC Server & Kafka Producer Integration for ShipmentService (delivery.shipment.v1.ShipmentService).
Lab 7 enhancements:
- Cross-service gRPC calls use explicit bounded timeouts, retries, and correlation ID propagation
- Structured logging across every RPC and Kafka publish
- Graceful handling of partial downstream failures (Kafka / ReleaseCourier)
"""

from concurrent import futures
from datetime import datetime
from decimal import Decimal
import logging
from typing import Optional
import uuid

import grpc

from generated import courier_service_pb2 as courier_pb2
from generated import courier_service_pb2_grpc as courier_pb2_grpc
from generated import delivery_service_pb2 as delivery_pb2
from generated import delivery_service_pb2_grpc as delivery_pb2_grpc
from generated import shipment_service_pb2 as pb2
from generated import shipment_service_pb2_grpc as pb2_grpc
from generated import tariff_service_pb2 as tariff_pb2
from generated import tariff_service_pb2_grpc as tariff_pb2_grpc
from services.common.exceptions import (
    AuthorizationError,
    ExternalServiceError,
    ValidationError,
)
from services.common.grpc_config import (
    GRPC_PORTS,
    abort_with_domain_error,
    actor_from_proto,
    get_grpc_address,
)
from services.common.kafka_bus import (
    TOPIC_SHIPMENT_CREATED,
    KafkaEventProducer,
    get_shared_producer,
)
from services.common.logging_config import (
    get_distributed_logger,
    grpc_server_context,
    log_event,
)
from services.common.resilience import execute_grpc_with_retry
from services.common.security import ROLE_ADMIN, ROLE_CLIENT, require_roles
from services.shipment_service.schemas import (
    CreateShipmentInputDTO,
    ShipmentFilterDTO,
    ShipmentSortDTO,
)
from services.shipment_service.service import ShipmentService

logger = get_distributed_logger("shipment_service")


def _shipment_dto_to_proto(s) -> pb2.ShipmentResponse:
    return pb2.ShipmentResponse(
        shipment_id=str(s.id),
        tracking_number=s.tracking_number,
        client_id=str(s.client_id),
        current_status=s.current_status,
        origin_city=s.origin_city,
        origin_address=s.origin_address,
        dest_city=s.dest_city,
        dest_address=s.dest_address,
        weight_kg=float(s.weight_kg),
        calculated_price=float(s.calculated_price),
        tariff_id=str(s.tariff_id),
        length_cm=float(s.length_cm),
        width_cm=float(s.width_cm),
        height_cm=float(s.height_cm),
        origin_lat=float(s.origin_lat),
        origin_lon=float(s.origin_lon),
        dest_lat=float(s.dest_lat),
        dest_lon=float(s.dest_lon),
        recipient_name=s.recipient_name,
        recipient_phone=s.recipient_phone,
        created_at=s.created_at.isoformat() if s.created_at else "",
        updated_at=s.updated_at.isoformat() if s.updated_at else "",
        found=True,
    )


class _CrossServiceGrpcClients:
    """Resilient gRPC client helper inside ShipmentService."""

    def __init__(self) -> None:
        self._tariff_ch: Optional[grpc.Channel] = None
        self._delivery_ch: Optional[grpc.Channel] = None
        self._courier_ch: Optional[grpc.Channel] = None

    def _tariff_stub(self) -> tariff_pb2_grpc.TariffServiceStub:
        if self._tariff_ch is None:
            self._tariff_ch = grpc.insecure_channel(get_grpc_address("tariff"))
        return tariff_pb2_grpc.TariffServiceStub(self._tariff_ch)

    def _delivery_stub(self) -> delivery_pb2_grpc.DeliveryServiceStub:
        if self._delivery_ch is None:
            self._delivery_ch = grpc.insecure_channel(get_grpc_address("delivery"))
        return delivery_pb2_grpc.DeliveryServiceStub(self._delivery_ch)

    def _courier_stub(self) -> courier_pb2_grpc.CourierServiceStub:
        if self._courier_ch is None:
            self._courier_ch = grpc.insecure_channel(get_grpc_address("courier"))
        return courier_pb2_grpc.CourierServiceStub(self._courier_ch)

    def calculate_price(
        self, tariff_id: str, weight_kg: float, distance_km: float, origin_city: str, dest_city: str
    ) -> tariff_pb2.CalculatePriceResponse:
        return execute_grpc_with_retry(
            lambda **kw: self._tariff_stub().CalculatePrice(
                tariff_pb2.CalculatePriceRequest(
                    tariff_id=str(tariff_id),
                    weight_kg=float(weight_kg),
                    distance_km=float(distance_km),
                    origin_city=origin_city,
                    dest_city=dest_city,
                ),
                **kw,
            ),
            service_name="shipment_service",
            target_service="tariff_service",
            method="CalculatePrice",
            timeout=5.0,
            max_attempts=3,
            stage="CreateShipment.CalculatePrice",
        )

    def cancel_delivery_for_shipment(self, shipment_id: str) -> Optional[str]:
        resp = execute_grpc_with_retry(
            lambda **kw: self._delivery_stub().CancelDeliveryForShipment(
                delivery_pb2.CancelDeliveryForShipmentRequest(shipment_id=str(shipment_id)),
                **kw,
            ),
            service_name="shipment_service",
            target_service="delivery_service",
            method="CancelDeliveryForShipment",
            timeout=5.0,
            max_attempts=3,
            stage="CancelShipment.CancelDelivery",
        )
        return resp.courier_id or None

    def release_courier(self, courier_id: str) -> None:
        execute_grpc_with_retry(
            lambda **kw: self._courier_stub().ReleaseCourier(
                courier_pb2.ReleaseCourierRequest(courier_id=str(courier_id), increment_deliveries=False),
                **kw,
            ),
            service_name="shipment_service",
            target_service="courier_service",
            method="ReleaseCourier",
            timeout=5.0,
            max_attempts=3,
            stage="CancelShipment.ReleaseCourier",
        )


class ShipmentGrpcServicer(pb2_grpc.ShipmentServiceServicer):
    def __init__(
        self,
        service: Optional[ShipmentService] = None,
        producer: Optional[KafkaEventProducer] = None,
    ) -> None:
        self._service = service or ShipmentService()
        self._producer = producer
        self._clients = _CrossServiceGrpcClients()

    def _get_producer(self) -> KafkaEventProducer:
        return self._producer or get_shared_producer()

    def _check_client_ownership(self, shipment, actor) -> None:
        if actor is None:
            return
        if actor.role == ROLE_ADMIN:
            return
        if actor.role == ROLE_CLIENT and shipment.client_id != actor.user_id:
            raise AuthorizationError(
                f"Access denied: client '{actor.email}' cannot access shipment '{shipment.tracking_number}'"
            )

    def GetShipmentByTracking(self, request, context):
        with grpc_server_context(context, "shipment_service", "GetShipmentByTracking"):
            try:
                actor = actor_from_proto(request.actor) if request.HasField("actor") else None
                s = self._service.get_by_tracking_number(request.tracking_number)
                if not s:
                    return pb2.ShipmentResponse(found=False)
                self._check_client_ownership(s, actor)
                return _shipment_dto_to_proto(s)
            except Exception as exc:
                abort_with_domain_error(context, exc)

    def GetShipmentById(self, request, context):
        with grpc_server_context(context, "shipment_service", "GetShipmentById"):
            try:
                actor = actor_from_proto(request.actor) if request.HasField("actor") else None
                s = self._service.get_by_id(request.shipment_id)
                if not s:
                    return pb2.ShipmentResponse(found=False)
                self._check_client_ownership(s, actor)
                return _shipment_dto_to_proto(s)
            except Exception as exc:
                abort_with_domain_error(context, exc)

    def UpdateShipmentStatus(self, request, context):
        with grpc_server_context(context, "shipment_service", "UpdateShipmentStatus"):
            try:
                updated = self._service.update_shipment_status(
                    request.shipment_id, request.new_status, comment=request.comment or None
                )
                return pb2.StatusResponse(
                    shipment_id=request.shipment_id,
                    success=updated is not None,
                )
            except Exception as exc:
                abort_with_domain_error(context, exc)

    def CreateShipment(self, request, context):
        with grpc_server_context(context, "shipment_service", "CreateShipment"):
            try:
                actor = actor_from_proto(request.actor) if request.HasField("actor") else None
                if actor is not None:
                    require_roles(actor, [ROLE_CLIENT, ROLE_ADMIN], "createShipment")

                if not request.tariff_id:
                    raise ValidationError("tariffId is required")
                if request.weight_kg <= 0:
                    raise ValidationError("Parcel weight must be strictly positive")
                if request.length_cm <= 0 or request.width_cm <= 0 or request.height_cm <= 0:
                    raise ValidationError("Parcel dimensions must be strictly positive")

                origin_city = request.origin_city or "Минск"
                dest_city = request.dest_city or "Брест"
                est_distance = 350.0 if origin_city.lower() != dest_city.lower() else 25.0

                # Resilient synchronous gRPC call to TariffService.CalculatePrice
                calc_res = self._clients.calculate_price(
                    tariff_id=request.tariff_id,
                    weight_kg=request.weight_kg,
                    distance_km=est_distance,
                    origin_city=origin_city,
                    dest_city=dest_city,
                )
                calculated_price = Decimal(str(round(calc_res.total_price, 2)))

                client_id = (
                    actor.user_id
                    if actor is not None
                    else uuid.UUID("3fa85f64-5717-4562-b3fc-2c963f66afa6")
                )
                tracking_number = f"PKG-BY-2026-{uuid.uuid4().hex[:6].upper()}"

                dto = CreateShipmentInputDTO(
                    client_id=client_id,
                    tariff_id=uuid.UUID(request.tariff_id),
                    weight_kg=float(request.weight_kg),
                    length_cm=float(request.length_cm),
                    width_cm=float(request.width_cm),
                    height_cm=float(request.height_cm),
                    calculated_price=calculated_price,
                    origin_city=origin_city,
                    origin_address=request.origin_address or "ул. Ленина, 1",
                    origin_lat=float(request.origin_lat or 53.9006),
                    origin_lon=float(request.origin_lon or 27.5590),
                    dest_city=dest_city,
                    dest_address=request.dest_address or "ул. Советская, 10",
                    dest_lat=float(request.dest_lat or 52.0976),
                    dest_lon=float(request.dest_lon or 23.7341),
                    recipient_name=request.recipient_name or "Получатель",
                    recipient_phone=request.recipient_phone or "+375291234567",
                )
                shipment = self._service.create_shipment(dto, tracking_number=tracking_number)

                # Publish ShipmentCreatedEvent to Kafka -> triggers RouteService, AnalyticsService, NotificationService
                try:
                    self._get_producer().publish(
                        topic=TOPIC_SHIPMENT_CREATED,
                        event_type="ShipmentCreatedEvent",
                        key=str(shipment.id),
                        service_name="shipment_service",
                        payload={
                            "shipmentId": str(shipment.id),
                            "trackingNumber": shipment.tracking_number,
                            "clientId": str(shipment.client_id),
                            "tariffId": str(shipment.tariff_id),
                            "weightKg": float(shipment.weight_kg),
                            "originCity": shipment.origin_city,
                            "originAddress": shipment.origin_address,
                            "originLat": float(shipment.origin_lat),
                            "originLon": float(shipment.origin_lon),
                            "destCity": shipment.dest_city,
                            "destAddress": shipment.dest_address,
                            "destLat": float(shipment.dest_lat),
                            "destLon": float(shipment.dest_lon),
                            "calculatedPrice": float(shipment.calculated_price),
                            "recipientName": shipment.recipient_name,
                            "recipientPhone": shipment.recipient_phone,
                        },
                    )
                except Exception as k_exc:
                    log_event(
                        logger,
                        logging.WARNING,
                        f"Kafka publish shipment.created degraded: {k_exc}",
                        service="shipment_service",
                        stage="CreateShipment.KafkaPublish",
                        event="graceful_degradation",
                        topic=TOPIC_SHIPMENT_CREATED,
                        status="DEGRADED",
                        error_type=type(k_exc).__name__,
                        error_message=str(k_exc),
                    )

                return _shipment_dto_to_proto(shipment)
            except Exception as exc:
                abort_with_domain_error(context, exc)

    def CancelShipment(self, request, context):
        with grpc_server_context(context, "shipment_service", "CancelShipment"):
            try:
                actor = actor_from_proto(request.actor) if request.HasField("actor") else None
                cancelled = self._service.cancel_shipment(
                    request.tracking_number, reason=request.reason or None, actor=actor
                )
                courier_id: Optional[str] = None
                try:
                    courier_id = self._clients.cancel_delivery_for_shipment(str(cancelled.id))
                except ExternalServiceError as deliv_exc:
                    log_event(
                        logger,
                        logging.WARNING,
                        f"CancelShipment degraded: DeliveryService unavailable ({deliv_exc})",
                        service="shipment_service",
                        stage="CancelShipment.CancelDelivery",
                        event="graceful_degradation",
                        target_service="delivery_service",
                        status="DEGRADED",
                        error_type=type(deliv_exc).__name__,
                        error_message=str(deliv_exc),
                    )
                if courier_id:
                    try:
                        self._clients.release_courier(courier_id)
                    except ExternalServiceError as cour_exc:
                        log_event(
                            logger,
                            logging.WARNING,
                            f"CancelShipment degraded: CourierService unavailable ({cour_exc})",
                            service="shipment_service",
                            stage="CancelShipment.ReleaseCourier",
                            event="graceful_degradation",
                            target_service="courier_service",
                            status="DEGRADED",
                            error_type=type(cour_exc).__name__,
                            error_message=str(cour_exc),
                        )
                return pb2.CancelShipmentResponse(success=True)
            except Exception as exc:
                abort_with_domain_error(context, exc)

    def GetClientShipments(self, request, context):
        with grpc_server_context(context, "shipment_service", "GetClientShipments"):
            try:
                conn = self._service.get_client_shipments(
                    request.client_id,
                    limit=request.limit or 50,
                    offset=request.offset or 0,
                )
                return pb2.ShipmentConnectionResponse(
                    items=[_shipment_dto_to_proto(s) for s in conn.items],
                    total_count=conn.total_count,
                )
            except Exception as exc:
                abort_with_domain_error(context, exc)

    def _parse_filter(self, f: pb2.ShipmentFilter) -> Optional[ShipmentFilterDTO]:
        if f is None:
            return None
        return ShipmentFilterDTO(
            status=list(f.status) if f.status else None,
            origin_city=f.origin_city or None,
            dest_city=f.dest_city or None,
            tariff_id=uuid.UUID(f.tariff_id) if f.tariff_id else None,
            date_from=datetime.fromisoformat(f.date_from) if f.date_from else None,
            date_to=datetime.fromisoformat(f.date_to) if f.date_to else None,
            min_price=Decimal(str(f.min_price)) if f.has_min_price else None,
            max_price=Decimal(str(f.max_price)) if f.has_max_price else None,
            min_weight=float(f.min_weight) if f.has_min_weight else None,
            max_weight=float(f.max_weight) if f.has_max_weight else None,
            search_query=f.search_query or None,
        )

    def FilterAndSortShipments(self, request, context):
        with grpc_server_context(context, "shipment_service", "FilterAndSortShipments"):
            try:
                actor = actor_from_proto(request.actor) if request.HasField("actor") else None
                filter_dto = self._parse_filter(request.filter) if request.HasField("filter") else None
                sort_dto = ShipmentSortDTO(
                    field=request.sort_field or "CREATED_AT",
                    direction=request.sort_direction or "DESC",
                )
                conn = self._service.filter_and_sort_shipments(
                    filter_dto=filter_dto,
                    sort_dto=sort_dto,
                    limit=request.limit or 50,
                    offset=request.offset or 0,
                    actor=actor,
                )
                return pb2.ShipmentConnectionResponse(
                    items=[_shipment_dto_to_proto(s) for s in conn.items],
                    total_count=conn.total_count,
                )
            except Exception as exc:
                abort_with_domain_error(context, exc)

    def GetShipmentStats(self, request, context):
        with grpc_server_context(context, "shipment_service", "GetShipmentStats"):
            try:
                actor = actor_from_proto(request.actor) if request.HasField("actor") else None
                filter_dto = self._parse_filter(request.filter) if request.HasField("filter") else None
                stats = self._service.get_shipment_stats(filter_dto=filter_dto, actor=actor)
                return pb2.ShipmentStatsResponse(
                    total_count=stats.total_count,
                    total_revenue=float(stats.total_revenue),
                    average_price=float(stats.average_price),
                    min_price=float(stats.min_price),
                    max_price=float(stats.max_price),
                    average_weight=float(stats.average_weight),
                    status_breakdown=[
                        pb2.StatusCountItem(status=sb.status, count=sb.count)
                        for sb in stats.status_breakdown
                    ],
                    city_breakdown=[
                        pb2.CityRevenueStatsItem(
                            city=cb.city,
                            shipment_count=cb.shipment_count,
                            total_revenue=float(cb.total_revenue),
                        )
                        for cb in stats.city_breakdown
                    ],
                    tariff_breakdown=[
                        pb2.TariffUsageStatsItem(
                            tariff_name=tb.tariff_name,
                            count=tb.count,
                            revenue=float(tb.revenue),
                        )
                        for tb in stats.tariff_breakdown
                    ],
                )
            except Exception as exc:
                abort_with_domain_error(context, exc)

    def GetStatusHistory(self, request, context):
        with grpc_server_context(context, "shipment_service", "GetStatusHistory"):
            try:
                history = self._service.get_status_history(request.shipment_id)
                return pb2.GetStatusHistoryResponse(
                    history=[
                        pb2.StatusHistoryItem(
                            id=str(h.id),
                            shipment_id=str(h.shipment_id),
                            status=h.status,
                            comment=h.comment or "",
                            changed_at=h.changed_at.isoformat() if h.changed_at else "",
                        )
                        for h in history
                    ]
                )
            except Exception as exc:
                abort_with_domain_error(context, exc)


def create_server(port: Optional[int] = None, max_workers: int = 8) -> grpc.Server:
    bind_port = port or GRPC_PORTS["shipment"]
    server = grpc.server(futures.ThreadPoolExecutor(max_workers=max_workers))
    pb2_grpc.add_ShipmentServiceServicer_to_server(ShipmentGrpcServicer(), server)
    server.add_insecure_port(f"0.0.0.0:{bind_port}")
    return server


def serve() -> None:
    logging.basicConfig(level=logging.INFO)
    port = GRPC_PORTS["shipment"]
    server = create_server(port=port)
    server.start()
    logger.info("ShipmentService gRPC server listening on 0.0.0.0:%s", port)
    server.wait_for_termination()


if __name__ == "__main__":
    serve()
