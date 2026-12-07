# -*- coding: utf-8 -*-
"""
DeliveryClient: resilient gRPC client for DeliveryService (delivery.delivery.v1.DeliveryService).
Includes bounded timeouts, transient retries, correlation ID propagation, and cache invalidation.
"""

from datetime import datetime, timezone
from typing import List, Optional
from uuid import UUID

import grpc

from generated import delivery_service_pb2 as pb2
from generated import delivery_service_pb2_grpc as pb2_grpc
from gateway.clients.base import DeliveryClientProtocol
from services.common.cache import RedisCacheService, get_cache
from services.common.grpc_config import actor_to_proto, get_grpc_address
from services.common.resilience import (
    DEFAULT_GRPC_MUTATION_TIMEOUT_SEC,
    execute_grpc_with_retry,
)
from services.common.security import AuthenticatedUser
from services.delivery_service.schemas import DeliveryCheckpointDTO, DeliveryDTO


def _parse_dt(raw: str) -> datetime:
    if raw:
        return datetime.fromisoformat(raw.replace("Z", "+00:00"))
    return datetime.now(timezone.utc)


def _proto_to_checkpoint_dto(cp: pb2.CheckpointInfo) -> DeliveryCheckpointDTO:
    return DeliveryCheckpointDTO(
        id=UUID(cp.id),
        status=cp.status,
        recorded_at=_parse_dt(cp.recorded_at),
        location_name=cp.location_name,
        notes=cp.notes or None,
    )


def _proto_to_delivery_dto(d: pb2.DeliveryTaskResponse) -> DeliveryDTO:
    return DeliveryDTO(
        id=UUID(d.delivery_id),
        shipment_id=UUID(d.shipment_id),
        route_stage_id=UUID(d.route_stage_id),
        courier_id=UUID(d.courier_id) if d.courier_id else None,
        delivery_type=d.delivery_type,
        status=d.status,
        window_start=_parse_dt(d.window_start),
        window_end=_parse_dt(d.window_end),
        actual_delivered_at=_parse_dt(d.actual_delivered_at) if d.actual_delivered_at else None,
        checkpoints=[_proto_to_checkpoint_dto(cp) for cp in d.checkpoints],
    )


class DeliveryClient(DeliveryClientProtocol):
    def __init__(
        self,
        target: Optional[str] = None,
        channel: Optional[grpc.Channel] = None,
        timeout: Optional[float] = None,
        max_attempts: Optional[int] = None,
        cache: Optional[RedisCacheService] = None,
    ) -> None:
        self._target = target or get_grpc_address("delivery")
        self._channel = channel
        self._timeout = timeout
        self._max_attempts = max_attempts
        self._cache = cache

    def _get_cache(self) -> RedisCacheService:
        return self._cache or get_cache()

    def _stub(self) -> pb2_grpc.DeliveryServiceStub:
        if self._channel is None:
            self._channel = grpc.insecure_channel(self._target)
        return pb2_grpc.DeliveryServiceStub(self._channel)

    def _invalidate_caches(self, shipment_id: Optional[UUID | str] = None) -> None:
        cache = self._get_cache()
        if shipment_id:
            cache.delete(f"route:shipment:{shipment_id}", service="gateway_bff")
        cache.delete_pattern("route:id:*", service="gateway_bff")
        cache.delete_pattern("analytics:summary:*", service="gateway_bff")

    def get_delivery_by_id(self, delivery_id: UUID | str) -> Optional[DeliveryDTO]:
        resp = execute_grpc_with_retry(
            lambda **kw: self._stub().GetDeliveryById(
                pb2.GetDeliveryByIdRequest(delivery_id=str(delivery_id)), **kw
            ),
            service_name="gateway_bff",
            target_service="delivery_service",
            method="GetDeliveryById",
            timeout=self._timeout,
            max_attempts=self._max_attempts,
        )
        return _proto_to_delivery_dto(resp) if resp.found else None

    def get_active_delivery_by_shipment_id(self, shipment_id: UUID | str) -> Optional[DeliveryDTO]:
        resp = execute_grpc_with_retry(
            lambda **kw: self._stub().GetDeliveryByShipment(
                pb2.GetDeliveryByShipmentRequest(shipment_id=str(shipment_id)), **kw
            ),
            service_name="gateway_bff",
            target_service="delivery_service",
            method="GetDeliveryByShipment",
            timeout=self._timeout,
            max_attempts=self._max_attempts,
        )
        return _proto_to_delivery_dto(resp) if resp.found else None

    def get_deliveries_by_courier(
        self,
        courier_id: UUID | str,
        status: Optional[str] = None,
        actor: Optional[AuthenticatedUser] = None,
    ) -> List[DeliveryDTO]:
        resp = execute_grpc_with_retry(
            lambda **kw: self._stub().ListDeliveriesByCourier(
                pb2.ListDeliveriesByCourierRequest(
                    courier_id=str(courier_id),
                    status=status or "",
                    actor=actor_to_proto(actor, pb2.DeliveryActorContext),
                ),
                **kw,
            ),
            service_name="gateway_bff",
            target_service="delivery_service",
            method="ListDeliveriesByCourier",
            timeout=self._timeout,
            max_attempts=self._max_attempts,
        )
        return [_proto_to_delivery_dto(d) for d in resp.deliveries]

    def get_checkpoints_by_delivery_id(self, delivery_id: UUID | str) -> List[DeliveryCheckpointDTO]:
        resp = execute_grpc_with_retry(
            lambda **kw: self._stub().GetCheckpointsByDelivery(
                pb2.GetCheckpointsByDeliveryRequest(delivery_id=str(delivery_id)), **kw
            ),
            service_name="gateway_bff",
            target_service="delivery_service",
            method="GetCheckpointsByDelivery",
            timeout=self._timeout,
            max_attempts=self._max_attempts,
        )
        return [_proto_to_checkpoint_dto(cp) for cp in resp.checkpoints]

    def get_checkpoints_for_shipment(self, shipment_id: UUID | str) -> List[DeliveryCheckpointDTO]:
        resp = execute_grpc_with_retry(
            lambda **kw: self._stub().GetCheckpointsForShipment(
                pb2.GetCheckpointsForShipmentRequest(shipment_id=str(shipment_id)), **kw
            ),
            service_name="gateway_bff",
            target_service="delivery_service",
            method="GetCheckpointsForShipment",
            timeout=self._timeout,
            max_attempts=self._max_attempts,
        )
        return [_proto_to_checkpoint_dto(cp) for cp in resp.checkpoints]

    def assign_courier(
        self,
        delivery_id: UUID | str,
        courier_id: UUID | str,
        actor: Optional[AuthenticatedUser] = None,
    ) -> DeliveryDTO:
        mut_timeout = self._timeout if self._timeout is not None else DEFAULT_GRPC_MUTATION_TIMEOUT_SEC
        resp = execute_grpc_with_retry(
            lambda **kw: self._stub().AssignCourier(
                pb2.AssignCourierRequest(
                    delivery_id=str(delivery_id),
                    courier_id=str(courier_id),
                    actor=actor_to_proto(actor, pb2.DeliveryActorContext),
                ),
                **kw,
            ),
            service_name="gateway_bff",
            target_service="delivery_service",
            method="AssignCourier",
            timeout=mut_timeout,
            max_attempts=self._max_attempts,
        )
        dto = _proto_to_delivery_dto(resp)
        self._invalidate_caches(dto.shipment_id)
        return dto

    def update_checkpoint(
        self,
        delivery_id: UUID | str,
        status: str,
        location_name: str,
        notes: Optional[str] = None,
        actor: Optional[AuthenticatedUser] = None,
    ) -> DeliveryCheckpointDTO:
        mut_timeout = self._timeout if self._timeout is not None else DEFAULT_GRPC_MUTATION_TIMEOUT_SEC
        resp = execute_grpc_with_retry(
            lambda **kw: self._stub().UpdateCheckpoint(
                pb2.UpdateCheckpointRequest(
                    delivery_id=str(delivery_id),
                    status=status,
                    location_name=location_name,
                    notes=notes or "",
                    actor=actor_to_proto(actor, pb2.DeliveryActorContext),
                ),
                **kw,
            ),
            service_name="gateway_bff",
            target_service="delivery_service",
            method="UpdateCheckpoint",
            timeout=mut_timeout,
            max_attempts=self._max_attempts,
        )
        self._invalidate_caches()
        return _proto_to_checkpoint_dto(resp)

    def verify_and_complete_delivery(
        self,
        delivery_id: UUID | str,
        plain_otp_code: str,
        actor: Optional[AuthenticatedUser] = None,
    ) -> DeliveryDTO:
        mut_timeout = self._timeout if self._timeout is not None else DEFAULT_GRPC_MUTATION_TIMEOUT_SEC
        resp = execute_grpc_with_retry(
            lambda **kw: self._stub().VerifyDeliveryCode(
                pb2.VerifyDeliveryCodeRequest(
                    delivery_id=str(delivery_id),
                    plain_otp_code=plain_otp_code,
                    actor=actor_to_proto(actor, pb2.DeliveryActorContext),
                ),
                **kw,
            ),
            service_name="gateway_bff",
            target_service="delivery_service",
            method="VerifyDeliveryCode",
            timeout=mut_timeout,
            max_attempts=self._max_attempts,
        )
        dto = _proto_to_delivery_dto(resp.delivery)
        self._invalidate_caches(dto.shipment_id)
        return dto
