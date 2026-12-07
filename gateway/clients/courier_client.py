# -*- coding: utf-8 -*-
"""
CourierClient: resilient gRPC client for CourierService (delivery.courier.v1.CourierService).
Uses explicit bounded timeouts, retries on transient errors, and correlation ID propagation.
"""

from datetime import datetime
from decimal import Decimal
from typing import Any, Dict, List, Optional
from uuid import UUID

import grpc

from generated import courier_service_pb2 as pb2
from generated import courier_service_pb2_grpc as pb2_grpc
from gateway.clients.base import CourierClientProtocol
from services.common.grpc_config import actor_to_proto, get_grpc_address
from services.common.resilience import execute_grpc_with_retry
from services.common.security import AuthenticatedUser
from services.courier_service.schemas import (
    CourierDTO,
    CourierFilterDTO,
    CourierPerformanceStatsDTO,
    CourierSortDTO,
)


def _proto_to_courier_dto(c: pb2.CourierInfo) -> CourierDTO:
    return CourierDTO(
        id=UUID(c.id),
        user_id=UUID(c.user_id),
        transport_type=c.transport_type,
        vehicle_plate=c.vehicle_plate or None,
        max_payload_kg=Decimal(str(round(c.max_payload_kg, 2))),
        current_status=c.current_status,
        current_lat=Decimal(str(c.current_lat)) if c.has_location else None,
        current_lon=Decimal(str(c.current_lon)) if c.has_location else None,
        rating=Decimal(str(round(c.rating, 2))),
        total_deliveries=int(c.total_deliveries),
        updated_at=datetime.fromisoformat(c.updated_at.replace("Z", "+00:00")) if c.updated_at else None,
    )


class CourierClient(CourierClientProtocol):
    def __init__(
        self,
        target: Optional[str] = None,
        channel: Optional[grpc.Channel] = None,
        timeout: Optional[float] = None,
        max_attempts: Optional[int] = None,
    ) -> None:
        self._target = target or get_grpc_address("courier")
        self._channel = channel
        self._timeout = timeout
        self._max_attempts = max_attempts

    def _stub(self) -> pb2_grpc.CourierServiceStub:
        if self._channel is None:
            self._channel = grpc.insecure_channel(self._target)
        return pb2_grpc.CourierServiceStub(self._channel)

    def get_courier_by_id(self, courier_id: UUID | str) -> Optional[CourierDTO]:
        resp = execute_grpc_with_retry(
            lambda **kw: self._stub().GetCourierById(pb2.GetCourierByIdRequest(courier_id=str(courier_id)), **kw),
            service_name="gateway_bff",
            target_service="courier_service",
            method="GetCourierById",
            timeout=self._timeout,
            max_attempts=self._max_attempts,
        )
        return _proto_to_courier_dto(resp.courier) if resp.found else None

    def get_courier_by_user_id(self, user_id: UUID | str) -> Optional[CourierDTO]:
        resp = execute_grpc_with_retry(
            lambda **kw: self._stub().GetCourierByUserId(pb2.GetCourierByUserIdRequest(user_id=str(user_id)), **kw),
            service_name="gateway_bff",
            target_service="courier_service",
            method="GetCourierByUserId",
            timeout=self._timeout,
            max_attempts=self._max_attempts,
        )
        return _proto_to_courier_dto(resp.courier) if resp.found else None

    def list_couriers(self, status: Optional[str] = None) -> List[CourierDTO]:
        resp = execute_grpc_with_retry(
            lambda **kw: self._stub().ListCouriers(pb2.ListCouriersRequest(status=status or ""), **kw),
            service_name="gateway_bff",
            target_service="courier_service",
            method="ListCouriers",
            timeout=self._timeout,
            max_attempts=self._max_attempts,
        )
        return [_proto_to_courier_dto(c) for c in resp.couriers]

    def filter_and_sort_couriers(
        self,
        filter_dto: Optional[CourierFilterDTO] = None,
        sort_dto: Optional[CourierSortDTO] = None,
        actor: Optional[AuthenticatedUser] = None,
    ) -> List[CourierDTO]:
        req = pb2.FilterAndSortCouriersRequest(
            status=(filter_dto.status or "") if filter_dto else "",
            transport_type=(filter_dto.transport_type or "") if filter_dto else "",
            has_min_payload_kg=filter_dto is not None and filter_dto.min_payload_kg is not None,
            min_payload_kg=float(filter_dto.min_payload_kg) if (filter_dto and filter_dto.min_payload_kg is not None) else 0.0,
            has_min_rating=filter_dto is not None and filter_dto.min_rating is not None,
            min_rating=float(filter_dto.min_rating) if (filter_dto and filter_dto.min_rating is not None) else 0.0,
            sort_field=sort_dto.field if sort_dto else "RATING",
            sort_direction=sort_dto.direction if sort_dto else "DESC",
            actor=actor_to_proto(actor, pb2.ActorContext),
        )
        resp = execute_grpc_with_retry(
            lambda **kw: self._stub().FilterAndSortCouriers(req, **kw),
            service_name="gateway_bff",
            target_service="courier_service",
            method="FilterAndSortCouriers",
            timeout=self._timeout,
            max_attempts=self._max_attempts,
        )
        return [_proto_to_courier_dto(c) for c in resp.couriers]

    def check_availability(self, courier_id: UUID | str, weight_kg: float) -> Dict[str, Any]:
        resp = execute_grpc_with_retry(
            lambda **kw: self._stub().CheckCourierAvailability(
                pb2.CheckAvailabilityRequest(
                    courier_id=str(courier_id),
                    parcel_weight_kg=float(weight_kg),
                ),
                **kw,
            ),
            service_name="gateway_bff",
            target_service="courier_service",
            method="CheckCourierAvailability",
            timeout=self._timeout,
            max_attempts=self._max_attempts,
        )
        return {
            "courier_id": UUID(resp.courier_id),
            "is_available": bool(resp.is_available),
            "current_status": resp.current_status,
            "max_payload_kg": float(resp.max_payload_kg),
        }

    def get_location(self, courier_id: UUID | str) -> Dict[str, Optional[float]]:
        resp = execute_grpc_with_retry(
            lambda **kw: self._stub().GetCourierLocation(
                pb2.GetCourierLocationRequest(courier_id=str(courier_id)), **kw
            ),
            service_name="gateway_bff",
            target_service="courier_service",
            method="GetCourierLocation",
            timeout=self._timeout,
            max_attempts=self._max_attempts,
        )
        if not resp.has_location:
            return {"latitude": None, "longitude": None}
        return {"latitude": float(resp.latitude), "longitude": float(resp.longitude)}

    def update_status(
        self, courier_id: UUID | str, status: str, actor: Optional[AuthenticatedUser] = None
    ) -> CourierDTO:
        resp = execute_grpc_with_retry(
            lambda **kw: self._stub().UpdateCourierStatus(
                pb2.UpdateCourierStatusRequest(
                    courier_id=str(courier_id),
                    status=status,
                    actor=actor_to_proto(actor, pb2.ActorContext),
                ),
                **kw,
            ),
            service_name="gateway_bff",
            target_service="courier_service",
            method="UpdateCourierStatus",
            timeout=self._timeout,
            max_attempts=self._max_attempts,
        )
        return _proto_to_courier_dto(resp.courier)

    def update_location(
        self,
        courier_id: UUID | str,
        lat: float,
        lon: float,
        actor: Optional[AuthenticatedUser] = None,
    ) -> bool:
        resp = execute_grpc_with_retry(
            lambda **kw: self._stub().UpdateCourierLocation(
                pb2.UpdateCourierLocationRequest(
                    courier_id=str(courier_id),
                    latitude=float(lat),
                    longitude=float(lon),
                    actor=actor_to_proto(actor, pb2.ActorContext),
                ),
                **kw,
            ),
            service_name="gateway_bff",
            target_service="courier_service",
            method="UpdateCourierLocation",
            timeout=self._timeout,
            max_attempts=self._max_attempts,
        )
        return bool(resp.success)

    def get_performance_stats(
        self, actor: Optional[AuthenticatedUser] = None
    ) -> CourierPerformanceStatsDTO:
        resp = execute_grpc_with_retry(
            lambda **kw: self._stub().GetPerformanceStats(
                pb2.GetPerformanceStatsRequest(actor=actor_to_proto(actor, pb2.ActorContext)), **kw
            ),
            service_name="gateway_bff",
            target_service="courier_service",
            method="GetPerformanceStats",
            timeout=self._timeout,
            max_attempts=self._max_attempts,
        )
        return CourierPerformanceStatsDTO(
            total_couriers=resp.total_couriers,
            available_couriers=resp.available_couriers,
            busy_couriers=resp.busy_couriers,
            offline_couriers=resp.offline_couriers,
            average_rating=float(resp.average_rating),
            total_delivered_count=resp.total_delivered_count,
            top_performer=_proto_to_courier_dto(resp.top_performer) if resp.has_top_performer else None,
        )
