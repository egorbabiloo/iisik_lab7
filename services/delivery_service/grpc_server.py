# -*- coding: utf-8 -*-
"""
gRPC Server & Kafka Consumer/Producer Integration for DeliveryService (delivery.delivery.v1.DeliveryService).
Lab 7 enhancements:
- Cross-service gRPC calls use explicit bounded timeouts, retries, and correlation ID propagation
- Structured logging across RPC handlers and Kafka workers
- Strict Kafka payload validation (routed to DLQ on malformed messages)
- Graceful handling of partial downstream failures
"""

from concurrent import futures
from datetime import datetime, timedelta, timezone
import hashlib
import logging
from typing import Any, Dict, Optional
from uuid import UUID

import grpc

from generated import courier_service_pb2 as courier_pb2
from generated import courier_service_pb2_grpc as courier_pb2_grpc
from generated import delivery_service_pb2 as pb2
from generated import delivery_service_pb2_grpc as pb2_grpc
from generated import shipment_service_pb2 as shipment_pb2
from generated import shipment_service_pb2_grpc as shipment_pb2_grpc
from services.common.exceptions import (
    AuthorizationError,
    CourierBusyError,
    EntityNotFoundError,
    ExternalServiceError,
    PayloadCapacityExceededError,
    ValidationError,
)
from services.common.grpc_config import (
    GRPC_PORTS,
    abort_with_domain_error,
    actor_from_proto,
    get_grpc_address,
)
from services.common.kafka_bus import (
    TOPIC_DELIVERY_ASSIGNED,
    TOPIC_DELIVERY_COMPLETED,
    TOPIC_DELIVERY_STATUS_CHANGED,
    TOPIC_ROUTE_BUILT,
    KafkaConsumerWorker,
    KafkaEventProducer,
    get_shared_producer,
)
from services.common.logging_config import (
    get_distributed_logger,
    grpc_server_context,
    log_event,
)
from services.common.resilience import execute_grpc_with_retry
from services.common.security import ROLE_ADMIN, ROLE_COURIER, require_roles
from services.delivery_service.schemas import AddCheckpointInputDTO, CreateDeliveryInputDTO
from services.delivery_service.service import DeliveryService

logger = get_distributed_logger("delivery_service")


def _cp_dto_to_proto(cp) -> pb2.CheckpointInfo:
    return pb2.CheckpointInfo(
        id=str(cp.id),
        status=cp.status,
        recorded_at=cp.recorded_at.isoformat() if cp.recorded_at else "",
        location_name=cp.location_name,
        notes=cp.notes or "",
    )


def _delivery_dto_to_proto(d) -> pb2.DeliveryTaskResponse:
    return pb2.DeliveryTaskResponse(
        delivery_id=str(d.id),
        shipment_id=str(d.shipment_id),
        courier_id=str(d.courier_id) if d.courier_id else "",
        status=d.status,
        route_stage_id=str(d.route_stage_id),
        delivery_type=d.delivery_type,
        window_start=d.window_start.isoformat() if d.window_start else "",
        window_end=d.window_end.isoformat() if d.window_end else "",
        actual_delivered_at=d.actual_delivered_at.isoformat() if d.actual_delivered_at else "",
        checkpoints=[_cp_dto_to_proto(cp) for cp in (d.checkpoints or [])],
        found=True,
    )


class _CrossServiceGrpcClients:
    """Resilient gRPC client helper inside DeliveryService."""

    def __init__(self) -> None:
        self._courier_channel: Optional[grpc.Channel] = None
        self._shipment_channel: Optional[grpc.Channel] = None

    def _courier_stub(self) -> courier_pb2_grpc.CourierServiceStub:
        if self._courier_channel is None:
            self._courier_channel = grpc.insecure_channel(get_grpc_address("courier"))
        return courier_pb2_grpc.CourierServiceStub(self._courier_channel)

    def _shipment_stub(self) -> shipment_pb2_grpc.ShipmentServiceStub:
        if self._shipment_channel is None:
            self._shipment_channel = grpc.insecure_channel(get_grpc_address("shipment"))
        return shipment_pb2_grpc.ShipmentServiceStub(self._shipment_channel)

    def get_shipment_by_id(self, shipment_id: str) -> Optional[shipment_pb2.ShipmentResponse]:
        resp = execute_grpc_with_retry(
            lambda **kw: self._shipment_stub().GetShipmentById(
                shipment_pb2.GetShipmentByIdRequest(shipment_id=str(shipment_id)), **kw
            ),
            service_name="delivery_service",
            target_service="shipment_service",
            method="GetShipmentById",
            timeout=5.0,
            max_attempts=3,
        )
        return resp if resp.found else None

    def update_shipment_status(self, shipment_id: str, new_status: str, comment: str = "") -> bool:
        resp = execute_grpc_with_retry(
            lambda **kw: self._shipment_stub().UpdateShipmentStatus(
                shipment_pb2.UpdateStatusRequest(
                    shipment_id=str(shipment_id),
                    new_status=new_status,
                    comment=comment,
                ),
                **kw,
            ),
            service_name="delivery_service",
            target_service="shipment_service",
            method="UpdateShipmentStatus",
            timeout=5.0,
            max_attempts=3,
        )
        return bool(resp.success)

    def get_courier_by_user_id(self, user_id: str) -> Optional[courier_pb2.CourierInfo]:
        resp = execute_grpc_with_retry(
            lambda **kw: self._courier_stub().GetCourierByUserId(
                courier_pb2.GetCourierByUserIdRequest(user_id=str(user_id)), **kw
            ),
            service_name="delivery_service",
            target_service="courier_service",
            method="GetCourierByUserId",
            timeout=5.0,
            max_attempts=3,
        )
        return resp.courier if resp.found else None

    def check_courier_availability(
        self, courier_id: str, parcel_weight_kg: float
    ) -> courier_pb2.CheckAvailabilityResponse:
        return execute_grpc_with_retry(
            lambda **kw: self._courier_stub().CheckCourierAvailability(
                courier_pb2.CheckAvailabilityRequest(
                    courier_id=str(courier_id),
                    parcel_weight_kg=float(parcel_weight_kg),
                ),
                **kw,
            ),
            service_name="delivery_service",
            target_service="courier_service",
            method="CheckCourierAvailability",
            timeout=5.0,
            max_attempts=3,
        )

    def set_courier_busy(self, courier_id: str) -> None:
        execute_grpc_with_retry(
            lambda **kw: self._courier_stub().SetCourierBusy(
                courier_pb2.SetCourierBusyRequest(courier_id=str(courier_id)), **kw
            ),
            service_name="delivery_service",
            target_service="courier_service",
            method="SetCourierBusy",
            timeout=5.0,
            max_attempts=3,
        )

    def release_courier(self, courier_id: str, increment_deliveries: bool = False) -> None:
        execute_grpc_with_retry(
            lambda **kw: self._courier_stub().ReleaseCourier(
                courier_pb2.ReleaseCourierRequest(
                    courier_id=str(courier_id),
                    increment_deliveries=increment_deliveries,
                ),
                **kw,
            ),
            service_name="delivery_service",
            target_service="courier_service",
            method="ReleaseCourier",
            timeout=5.0,
            max_attempts=3,
        )


class DeliveryKafkaHandlers:
    """Kafka consumer handlers for DeliveryService."""

    def __init__(self, service: Optional[DeliveryService] = None) -> None:
        self._service = service or DeliveryService()

    def on_route_built(self, envelope: Dict[str, Any]) -> None:
        payload = envelope.get("payload")
        if not isinstance(payload, dict):
            raise ValidationError("RouteBuiltEvent payload must be a JSON object")
        shipment_id = payload.get("shipmentId")
        stage_id = payload.get("firstStageId")
        if not shipment_id or not stage_id:
            raise ValidationError("RouteBuiltEvent requires shipmentId and firstStageId")

        ship_uid = UUID(str(shipment_id))
        stage_uid = UUID(str(stage_id))

        existing = self._service.get_active_by_shipment_id(ship_uid)
        if existing:
            return

        now = datetime.now(timezone.utc)
        default_otp = "123456"
        otp_hash = hashlib.sha256(default_otp.encode("utf-8")).hexdigest()
        dto = CreateDeliveryInputDTO(
            shipment_id=ship_uid,
            route_stage_id=stage_uid,
            delivery_type="FIRST_MILE_PICKUP",
            status="PENDING_ASSIGNMENT",
            window_start=now + timedelta(minutes=30),
            window_end=now + timedelta(hours=2),
            otp_code_hash=otp_hash,
        )
        self._service.create_delivery(dto)


class DeliveryGrpcServicer(pb2_grpc.DeliveryServiceServicer):
    def __init__(
        self,
        service: Optional[DeliveryService] = None,
        producer: Optional[KafkaEventProducer] = None,
    ) -> None:
        self._service = service or DeliveryService()
        self._producer = producer
        self._clients = _CrossServiceGrpcClients()

    def _get_producer(self) -> KafkaEventProducer:
        return self._producer or get_shared_producer()

    def _verify_courier_ownership(self, delivery_courier_id: Optional[UUID], actor, operation: str) -> None:
        if actor is None:
            return
        require_roles(actor, [ROLE_COURIER, ROLE_ADMIN], operation)
        if actor.role == ROLE_ADMIN:
            return
        courier = self._clients.get_courier_by_user_id(str(actor.user_id))
        if not courier or not delivery_courier_id or str(courier.id) != str(delivery_courier_id):
            raise AuthorizationError(
                f"Access denied: courier '{actor.email}' cannot execute '{operation}' for another courier's delivery"
            )

    def CreateDeliveryTask(self, request, context):
        with grpc_server_context(context, "delivery_service", "CreateDeliveryTask"):
            try:
                now = datetime.now(timezone.utc)
                w_start = (
                    datetime.fromisoformat(request.window_start.replace("Z", "+00:00"))
                    if request.window_start
                    else now + timedelta(minutes=30)
                )
                w_end = (
                    datetime.fromisoformat(request.window_end.replace("Z", "+00:00"))
                    if request.window_end
                    else now + timedelta(hours=2)
                )
                otp_hash = request.otp_code_hash or hashlib.sha256(b"123456").hexdigest()
                dto = CreateDeliveryInputDTO(
                    shipment_id=UUID(request.shipment_id),
                    route_stage_id=UUID(request.route_stage_id),
                    delivery_type=request.delivery_type or "FIRST_MILE_PICKUP",
                    status="PENDING_ASSIGNMENT",
                    window_start=w_start,
                    window_end=w_end,
                    otp_code_hash=otp_hash,
                )
                created = self._service.create_delivery(dto)
                return _delivery_dto_to_proto(created)
            except Exception as exc:
                abort_with_domain_error(context, exc)

    def GetDeliveryByShipment(self, request, context):
        with grpc_server_context(context, "delivery_service", "GetDeliveryByShipment"):
            try:
                d = self._service.get_active_by_shipment_id(request.shipment_id)
                if not d:
                    return pb2.DeliveryTaskResponse(found=False)
                return _delivery_dto_to_proto(d)
            except Exception as exc:
                abort_with_domain_error(context, exc)

    def GetDeliveryById(self, request, context):
        with grpc_server_context(context, "delivery_service", "GetDeliveryById"):
            try:
                d = self._service.get_by_id(request.delivery_id)
                if not d:
                    return pb2.DeliveryTaskResponse(found=False)
                return _delivery_dto_to_proto(d)
            except Exception as exc:
                abort_with_domain_error(context, exc)

    def ListDeliveriesByCourier(self, request, context):
        with grpc_server_context(context, "delivery_service", "ListDeliveriesByCourier"):
            try:
                actor = actor_from_proto(request.actor) if request.HasField("actor") else None
                if actor is not None:
                    require_roles(actor, [ROLE_COURIER, ROLE_ADMIN], "courierDeliveries")
                    if actor.role == ROLE_COURIER:
                        own_courier = self._clients.get_courier_by_user_id(str(actor.user_id))
                        if not own_courier or str(own_courier.id) != str(request.courier_id):
                            raise AuthorizationError("Access denied: courier can only inspect their own deliveries")
                items = self._service.list_by_courier_id(
                    request.courier_id, status=request.status or None
                )
                return pb2.ListDeliveriesResponse(
                    deliveries=[_delivery_dto_to_proto(d) for d in items]
                )
            except Exception as exc:
                abort_with_domain_error(context, exc)

    def GetCheckpointsByDelivery(self, request, context):
        with grpc_server_context(context, "delivery_service", "GetCheckpointsByDelivery"):
            try:
                cps = self._service.get_checkpoints_by_delivery_id(request.delivery_id)
                return pb2.ListCheckpointsResponse(
                    checkpoints=[_cp_dto_to_proto(cp) for cp in cps]
                )
            except Exception as exc:
                abort_with_domain_error(context, exc)

    def GetCheckpointsForShipment(self, request, context):
        with grpc_server_context(context, "delivery_service", "GetCheckpointsForShipment"):
            try:
                cps = self._service.get_checkpoints_for_shipment(request.shipment_id)
                return pb2.ListCheckpointsResponse(
                    checkpoints=[_cp_dto_to_proto(cp) for cp in cps]
                )
            except Exception as exc:
                abort_with_domain_error(context, exc)

    def AssignCourier(self, request, context):
        with grpc_server_context(context, "delivery_service", "AssignCourier"):
            try:
                actor = actor_from_proto(request.actor) if request.HasField("actor") else None
                if actor is not None:
                    require_roles(actor, [ROLE_ADMIN], "assignCourier")

                deliv = self._service.get_by_id(request.delivery_id)
                if not deliv:
                    raise EntityNotFoundError(f"Delivery with id '{request.delivery_id}' not found")

                shipment = self._clients.get_shipment_by_id(str(deliv.shipment_id))
                weight_kg = float(shipment.weight_kg) if shipment else 0.0

                # Resilient synchronous gRPC availability + payload check in CourierService
                avail = self._clients.check_courier_availability(request.courier_id, weight_kg)
                if shipment and float(avail.max_payload_kg) < weight_kg:
                    raise PayloadCapacityExceededError(
                        f"Parcel weight {weight_kg} kg exceeds courier payload capacity {avail.max_payload_kg} kg"
                    )
                if avail.current_status != "AVAILABLE":
                    raise CourierBusyError(
                        f"Courier '{request.courier_id}' is currently '{avail.current_status}' and cannot accept deliveries"
                    )

                updated_delivery = self._service.assign_courier(request.delivery_id, request.courier_id)
                self._clients.set_courier_busy(request.courier_id)

                if shipment:
                    try:
                        self._clients.update_shipment_status(
                            str(deliv.shipment_id), "ASSIGNED", comment=f"Assigned to courier {request.courier_id}"
                        )
                    except ExternalServiceError as sync_exc:
                        log_event(
                            logger,
                            logging.WARNING,
                            f"AssignCourier degraded: ShipmentService status sync failed ({sync_exc})",
                            service="delivery_service",
                            stage="AssignCourier.SyncShipmentStatus",
                            event="graceful_degradation",
                            target_service="shipment_service",
                            status="DEGRADED",
                            error_type=type(sync_exc).__name__,
                            error_message=str(sync_exc),
                        )

                try:
                    self._get_producer().publish(
                        topic=TOPIC_DELIVERY_ASSIGNED,
                        event_type="DeliveryAssignedEvent",
                        key=str(request.courier_id),
                        service_name="delivery_service",
                        payload={
                            "deliveryId": str(updated_delivery.id),
                            "shipmentId": str(updated_delivery.shipment_id),
                            "courierId": str(request.courier_id),
                            "clientId": str(shipment.client_id) if shipment else "",
                            "tariffId": str(shipment.tariff_id) if shipment else "",
                            "weightKg": weight_kg,
                            "price": float(shipment.calculated_price) if shipment else 0.0,
                            "originCity": shipment.origin_city if shipment else "",
                            "destCity": shipment.dest_city if shipment else "",
                            "deliveryType": updated_delivery.delivery_type,
                        },
                    )
                except Exception as k_exc:
                    log_event(
                        logger,
                        logging.WARNING,
                        f"Kafka publish delivery.assigned degraded: {k_exc}",
                        service="delivery_service",
                        stage="AssignCourier.KafkaPublish",
                        event="graceful_degradation",
                        topic=TOPIC_DELIVERY_ASSIGNED,
                        status="DEGRADED",
                        error_type=type(k_exc).__name__,
                        error_message=str(k_exc),
                    )

                return _delivery_dto_to_proto(updated_delivery)
            except Exception as exc:
                abort_with_domain_error(context, exc)

    def UpdateCheckpoint(self, request, context):
        with grpc_server_context(context, "delivery_service", "UpdateCheckpoint"):
            try:
                actor = actor_from_proto(request.actor) if request.HasField("actor") else None
                if actor is not None:
                    require_roles(actor, [ROLE_COURIER, ROLE_ADMIN], "updateDeliveryCheckpoint")

                deliv = self._service.get_by_id(request.delivery_id)
                if not deliv:
                    raise EntityNotFoundError(f"Delivery with id '{request.delivery_id}' not found")

                self._verify_courier_ownership(deliv.courier_id, actor, "updateDeliveryCheckpoint")

                norm_status = request.status.upper().strip()
                cp_dto = AddCheckpointInputDTO(
                    delivery_id=deliv.id,
                    status=norm_status,
                    location_name=request.location_name,
                    notes=request.notes or None,
                )
                checkpoint = self._service.add_checkpoint(cp_dto)

                if norm_status in ("PICKED_UP", "IN_TRANSIT"):
                    self._service.update_delivery_status(deliv.id, "PICKED_UP")
                    try:
                        self._clients.update_shipment_status(
                            str(deliv.shipment_id),
                            norm_status,
                            comment=f"Checkpoint recorded at {request.location_name}",
                        )
                    except ExternalServiceError as sync_exc:
                        log_event(
                            logger,
                            logging.WARNING,
                            f"UpdateCheckpoint degraded: ShipmentService status sync failed ({sync_exc})",
                            service="delivery_service",
                            stage="UpdateCheckpoint.SyncShipmentStatus",
                            event="graceful_degradation",
                            target_service="shipment_service",
                            status="DEGRADED",
                            error_type=type(sync_exc).__name__,
                            error_message=str(sync_exc),
                        )

                shipment = None
                try:
                    shipment = self._clients.get_shipment_by_id(str(deliv.shipment_id))
                except ExternalServiceError as s_exc:
                    log_event(
                        logger,
                        logging.WARNING,
                        f"UpdateCheckpoint degraded: failed enriching shipment metadata ({s_exc})",
                        service="delivery_service",
                        stage="UpdateCheckpoint.FetchShipmentMeta",
                        event="graceful_degradation",
                        target_service="shipment_service",
                        status="DEGRADED",
                        error_type=type(s_exc).__name__,
                        error_message=str(s_exc),
                    )

                try:
                    self._get_producer().publish(
                        topic=TOPIC_DELIVERY_STATUS_CHANGED,
                        event_type="DeliveryStatusChangedEvent",
                        key=str(deliv.shipment_id),
                        service_name="delivery_service",
                        payload={
                            "deliveryId": str(deliv.id),
                            "shipmentId": str(deliv.shipment_id),
                            "courierId": str(deliv.courier_id) if deliv.courier_id else "",
                            "clientId": str(shipment.client_id) if shipment else "",
                            "tariffId": str(shipment.tariff_id) if shipment else "",
                            "weightKg": float(shipment.weight_kg) if shipment else 0.0,
                            "price": float(shipment.calculated_price) if shipment else 0.0,
                            "originCity": shipment.origin_city if shipment else "",
                            "destCity": shipment.dest_city if shipment else "",
                            "newStatus": norm_status,
                            "locationName": request.location_name,
                        },
                    )
                except Exception as k_exc:
                    log_event(
                        logger,
                        logging.WARNING,
                        f"Kafka publish delivery.status_changed degraded: {k_exc}",
                        service="delivery_service",
                        stage="UpdateCheckpoint.KafkaPublish",
                        event="graceful_degradation",
                        topic=TOPIC_DELIVERY_STATUS_CHANGED,
                        status="DEGRADED",
                        error_type=type(k_exc).__name__,
                        error_message=str(k_exc),
                    )

                return _cp_dto_to_proto(checkpoint)
            except Exception as exc:
                abort_with_domain_error(context, exc)

    def VerifyDeliveryCode(self, request, context):
        with grpc_server_context(context, "delivery_service", "VerifyDeliveryCode"):
            try:
                actor = actor_from_proto(request.actor) if request.HasField("actor") else None
                if actor is not None:
                    require_roles(actor, [ROLE_COURIER, ROLE_ADMIN], "verifyAndCompleteDelivery")
                    deliv = self._service.get_by_id(request.delivery_id)
                    if not deliv:
                        raise EntityNotFoundError(f"Delivery with id '{request.delivery_id}' not found")
                    self._verify_courier_ownership(deliv.courier_id, actor, "verifyAndCompleteDelivery")

                delivery = self._service.verify_and_complete_delivery(
                    request.delivery_id, request.plain_otp_code
                )

                try:
                    self._clients.update_shipment_status(
                        str(delivery.shipment_id), "DELIVERED", comment="Successfully delivered to recipient"
                    )
                except ExternalServiceError as sync_exc:
                    log_event(
                        logger,
                        logging.WARNING,
                        f"VerifyDeliveryCode degraded: ShipmentService status sync failed ({sync_exc})",
                        service="delivery_service",
                        stage="VerifyDeliveryCode.SyncShipmentStatus",
                        event="graceful_degradation",
                        target_service="shipment_service",
                        status="DEGRADED",
                        error_type=type(sync_exc).__name__,
                        error_message=str(sync_exc),
                    )

                if delivery.courier_id:
                    try:
                        self._clients.release_courier(str(delivery.courier_id), increment_deliveries=True)
                    except Exception as rel_exc:
                        log_event(
                            logger,
                            logging.WARNING,
                            f"VerifyDeliveryCode degraded: ReleaseCourier failed ({rel_exc})",
                            service="delivery_service",
                            stage="VerifyDeliveryCode.ReleaseCourier",
                            event="graceful_degradation",
                            target_service="courier_service",
                            status="DEGRADED",
                            error_type=type(rel_exc).__name__,
                            error_message=str(rel_exc),
                        )

                shipment = None
                try:
                    shipment = self._clients.get_shipment_by_id(str(delivery.shipment_id))
                except ExternalServiceError as s_exc:
                    log_event(
                        logger,
                        logging.WARNING,
                        f"VerifyDeliveryCode degraded: failed enriching shipment metadata ({s_exc})",
                        service="delivery_service",
                        stage="VerifyDeliveryCode.FetchShipmentMeta",
                        event="graceful_degradation",
                        target_service="shipment_service",
                        status="DEGRADED",
                        error_type=type(s_exc).__name__,
                        error_message=str(s_exc),
                    )

                try:
                    self._get_producer().publish(
                        topic=TOPIC_DELIVERY_COMPLETED,
                        event_type="DeliveryCompletedEvent",
                        key=str(delivery.shipment_id),
                        service_name="delivery_service",
                        payload={
                            "deliveryId": str(delivery.id),
                            "shipmentId": str(delivery.shipment_id),
                            "courierId": str(delivery.courier_id) if delivery.courier_id else "",
                            "clientId": str(shipment.client_id) if shipment else "",
                            "tariffId": str(shipment.tariff_id) if shipment else "",
                            "weightKg": float(shipment.weight_kg) if shipment else 0.0,
                            "price": float(shipment.calculated_price) if shipment else 0.0,
                            "originCity": shipment.origin_city if shipment else "",
                            "destCity": shipment.dest_city if shipment else "",
                            "deliveredAt": (
                                delivery.actual_delivered_at.isoformat()
                                if delivery.actual_delivered_at
                                else datetime.now(timezone.utc).isoformat()
                            ),
                        },
                    )
                except Exception as k_exc:
                    log_event(
                        logger,
                        logging.WARNING,
                        f"Kafka publish delivery.completed degraded: {k_exc}",
                        service="delivery_service",
                        stage="VerifyDeliveryCode.KafkaPublish",
                        event="graceful_degradation",
                        topic=TOPIC_DELIVERY_COMPLETED,
                        status="DEGRADED",
                        error_type=type(k_exc).__name__,
                        error_message=str(k_exc),
                    )

                return pb2.VerifyDeliveryCodeResponse(
                    delivery_id=str(delivery.id),
                    is_verified=True,
                    delivery=_delivery_dto_to_proto(delivery),
                )
            except Exception as exc:
                abort_with_domain_error(context, exc)

    def CancelDeliveryForShipment(self, request, context):
        with grpc_server_context(context, "delivery_service", "CancelDeliveryForShipment"):
            try:
                active = self._service.get_active_by_shipment_id(request.shipment_id)
                if not active:
                    return pb2.CancelDeliveryResponse(cancelled=False, courier_id="")
                courier_id = str(active.courier_id) if active.courier_id else ""
                self._service.update_delivery_status(active.id, "FAILED")
                return pb2.CancelDeliveryResponse(cancelled=True, courier_id=courier_id)
            except Exception as exc:
                abort_with_domain_error(context, exc)


def create_kafka_worker(group_id: str = "delivery-service-group") -> KafkaConsumerWorker:
    handlers = DeliveryKafkaHandlers()
    return KafkaConsumerWorker(
        group_id=group_id,
        handlers={TOPIC_ROUTE_BUILT: handlers.on_route_built},
        service_name="delivery_service",
    )


def create_server(port: Optional[int] = None, max_workers: int = 8) -> grpc.Server:
    bind_port = port or GRPC_PORTS["delivery"]
    server = grpc.server(futures.ThreadPoolExecutor(max_workers=max_workers))
    pb2_grpc.add_DeliveryServiceServicer_to_server(DeliveryGrpcServicer(), server)
    server.add_insecure_port(f"0.0.0.0:{bind_port}")
    return server


def serve() -> None:
    logging.basicConfig(level=logging.INFO)
    port = GRPC_PORTS["delivery"]
    worker = create_kafka_worker()
    worker.start()
    server = create_server(port=port)
    server.start()
    logger.info("DeliveryService gRPC server listening on 0.0.0.0:%s + Kafka consumer active", port)
    try:
        server.wait_for_termination()
    finally:
        worker.stop()


if __name__ == "__main__":
    serve()
