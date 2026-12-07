# -*- coding: utf-8 -*-
"""
ShipmentClient: resilient gRPC client communicating with ShipmentService (delivery.shipment.v1.ShipmentService),
with timeout/retry resilience, graceful degradation on tracking aggregation, and cache invalidation.
"""

from datetime import datetime, timezone
from decimal import Decimal
import logging
import time
from typing import List, Optional
from uuid import UUID

import grpc

from generated import shipment_service_pb2 as pb2
from generated import shipment_service_pb2_grpc as pb2_grpc
from gateway.clients.base import (
    CourierClientProtocol,
    DeliveryClientProtocol,
    RouteClientProtocol,
    ShipmentClientProtocol,
)
from services.common.cache import RedisCacheService, get_cache
from services.common.exceptions import (
    AuthorizationError,
    ExternalServiceError,
    ValidationError,
)
from services.common.grpc_config import actor_to_proto, get_grpc_address
from services.common.logging_config import get_distributed_logger, log_event
from services.common.resilience import (
    DEFAULT_GRPC_MUTATION_TIMEOUT_SEC,
    execute_grpc_with_retry,
)
from services.common.security import (
    ROLE_ADMIN,
    ROLE_CLIENT,
    ROLE_COURIER,
    AuthenticatedUser,
    require_authenticated,
)
from services.shipment_service.schemas import (
    CityRevenueStatsDTO,
    ShipmentConnectionDTO,
    ShipmentDTO,
    ShipmentFilterDTO,
    ShipmentSortDTO,
    ShipmentStatsDTO,
    StatusCountDTO,
    TariffUsageStatsDTO,
    TrackingEventDTO,
    TrackingTimelineDTO,
)

logger = get_distributed_logger("gateway_bff")


def _parse_dt(raw: str) -> datetime:
    if raw:
        return datetime.fromisoformat(raw.replace("Z", "+00:00"))
    return datetime.now(timezone.utc)


def _proto_to_shipment_dto(s: pb2.ShipmentResponse) -> ShipmentDTO:
    return ShipmentDTO(
        id=UUID(s.shipment_id),
        tracking_number=s.tracking_number,
        client_id=UUID(s.client_id),
        tariff_id=UUID(s.tariff_id),
        weight_kg=float(s.weight_kg),
        length_cm=float(s.length_cm),
        width_cm=float(s.width_cm),
        height_cm=float(s.height_cm),
        calculated_price=Decimal(str(round(s.calculated_price, 2))),
        current_status=s.current_status,
        origin_city=s.origin_city,
        origin_address=s.origin_address,
        origin_lat=float(s.origin_lat),
        origin_lon=float(s.origin_lon),
        dest_city=s.dest_city,
        dest_address=s.dest_address,
        dest_lat=float(s.dest_lat),
        dest_lon=float(s.dest_lon),
        recipient_name=s.recipient_name,
        recipient_phone=s.recipient_phone,
        created_at=_parse_dt(s.created_at),
        updated_at=_parse_dt(s.updated_at),
    )


class ShipmentClient(ShipmentClientProtocol):
    def __init__(
        self,
        delivery_client: Optional[DeliveryClientProtocol] = None,
        courier_client: Optional[CourierClientProtocol] = None,
        route_client: Optional[RouteClientProtocol] = None,
        target: Optional[str] = None,
        channel: Optional[grpc.Channel] = None,
        timeout: Optional[float] = None,
        max_attempts: Optional[int] = None,
        cache: Optional[RedisCacheService] = None,
    ) -> None:
        self._target = target or get_grpc_address("shipment")
        self._channel = channel
        self._delivery_client = delivery_client
        self._courier_client = courier_client
        self._route_client = route_client
        self._timeout = timeout
        self._max_attempts = max_attempts
        self._cache = cache

    def _get_cache(self) -> RedisCacheService:
        return self._cache or get_cache()

    def _stub(self) -> pb2_grpc.ShipmentServiceStub:
        if self._channel is None:
            self._channel = grpc.insecure_channel(self._target)
        return pb2_grpc.ShipmentServiceStub(self._channel)

    def _authorize_shipment_access(self, shipment: ShipmentDTO, actor: Optional[AuthenticatedUser]) -> None:
        if actor is None:
            return
        require_authenticated(actor)
        if actor.role == ROLE_ADMIN:
            return
        if actor.role == ROLE_CLIENT:
            if shipment.client_id != actor.user_id:
                raise AuthorizationError(
                    f"Access denied: client '{actor.email}' cannot access shipment '{shipment.tracking_number}'"
                )
            return
        if actor.role == ROLE_COURIER:
            courier = self._courier_client.get_courier_by_user_id(actor.user_id) if self._courier_client else None
            active_delivery = (
                self._delivery_client.get_active_delivery_by_shipment_id(shipment.id)
                if self._delivery_client
                else None
            )
            if not courier or not active_delivery or active_delivery.courier_id != courier.id:
                raise AuthorizationError(
                    f"Access denied: shipment '{shipment.tracking_number}' is not assigned to courier '{actor.email}'"
                )
            return
        raise AuthorizationError(f"Access denied for role '{actor.role}'")

    def get_shipment_by_id(
        self, shipment_id: UUID | str, actor: Optional[AuthenticatedUser] = None
    ) -> Optional[ShipmentDTO]:
        resp = execute_grpc_with_retry(
            lambda **kw: self._stub().GetShipmentById(
                pb2.GetShipmentByIdRequest(
                    shipment_id=str(shipment_id),
                    actor=actor_to_proto(actor, pb2.ShipmentActorContext),
                ),
                **kw,
            ),
            service_name="gateway_bff",
            target_service="shipment_service",
            method="GetShipmentById",
            timeout=self._timeout,
            max_attempts=self._max_attempts,
        )
        if not resp.found:
            return None
        dto = _proto_to_shipment_dto(resp)
        if actor is not None:
            self._authorize_shipment_access(dto, actor)
        return dto

    def get_by_tracking_number(
        self, tracking_number: str, actor: Optional[AuthenticatedUser] = None
    ) -> Optional[ShipmentDTO]:
        clean_num = (tracking_number or "").strip()
        if not clean_num:
            return None
        resp = execute_grpc_with_retry(
            lambda **kw: self._stub().GetShipmentByTracking(
                pb2.GetShipmentRequest(
                    tracking_number=clean_num,
                    actor=actor_to_proto(actor, pb2.ShipmentActorContext),
                ),
                **kw,
            ),
            service_name="gateway_bff",
            target_service="shipment_service",
            method="GetShipmentByTracking",
            timeout=self._timeout,
            max_attempts=self._max_attempts,
        )
        if not resp.found:
            return None
        dto = _proto_to_shipment_dto(resp)
        if actor is not None:
            self._authorize_shipment_access(dto, actor)
        return dto

    def list_shipments_by_client(
        self, client_id: UUID | str, limit: int = 50, offset: int = 0
    ) -> List[ShipmentDTO]:
        return self.get_client_shipments(client_id, limit=limit, offset=offset).items

    def get_client_shipments(
        self, client_id: UUID | str, limit: int = 50, offset: int = 0
    ) -> ShipmentConnectionDTO:
        resp = execute_grpc_with_retry(
            lambda **kw: self._stub().GetClientShipments(
                pb2.GetClientShipmentsRequest(
                    client_id=str(client_id), limit=limit, offset=offset
                ),
                **kw,
            ),
            service_name="gateway_bff",
            target_service="shipment_service",
            method="GetClientShipments",
            timeout=self._timeout,
            max_attempts=self._max_attempts,
        )
        return ShipmentConnectionDTO(
            items=[_proto_to_shipment_dto(s) for s in resp.items],
            total_count=resp.total_count,
        )

    def _filter_to_proto(self, f: Optional[ShipmentFilterDTO]) -> Optional[pb2.ShipmentFilter]:
        if f is None:
            return None
        return pb2.ShipmentFilter(
            status=list(f.status) if f.status else [],
            origin_city=f.origin_city or "",
            dest_city=f.dest_city or "",
            tariff_id=str(f.tariff_id) if f.tariff_id else "",
            date_from=f.date_from.isoformat() if f.date_from else "",
            date_to=f.date_to.isoformat() if f.date_to else "",
            has_min_price=f.min_price is not None,
            min_price=float(f.min_price) if f.min_price is not None else 0.0,
            has_max_price=f.max_price is not None,
            max_price=float(f.max_price) if f.max_price is not None else 0.0,
            has_min_weight=f.min_weight is not None,
            min_weight=float(f.min_weight) if f.min_weight is not None else 0.0,
            has_max_weight=f.max_weight is not None,
            max_weight=float(f.max_weight) if f.max_weight is not None else 0.0,
            search_query=f.search_query or "",
        )

    def filter_and_sort_shipments(
        self,
        filter_dto: Optional[ShipmentFilterDTO] = None,
        sort_dto: Optional[ShipmentSortDTO] = None,
        limit: int = 50,
        offset: int = 0,
        actor: Optional[AuthenticatedUser] = None,
    ) -> ShipmentConnectionDTO:
        req = pb2.FilterAndSortShipmentsRequest(
            filter=self._filter_to_proto(filter_dto),
            sort_field=sort_dto.field if sort_dto else "CREATED_AT",
            sort_direction=sort_dto.direction if sort_dto else "DESC",
            limit=limit,
            offset=offset,
            actor=actor_to_proto(actor, pb2.ShipmentActorContext),
        )
        resp = execute_grpc_with_retry(
            lambda **kw: self._stub().FilterAndSortShipments(req, **kw),
            service_name="gateway_bff",
            target_service="shipment_service",
            method="FilterAndSortShipments",
            timeout=self._timeout,
            max_attempts=self._max_attempts,
        )
        return ShipmentConnectionDTO(
            items=[_proto_to_shipment_dto(s) for s in resp.items],
            total_count=resp.total_count,
        )

    def get_shipment_stats(
        self,
        filter_dto: Optional[ShipmentFilterDTO] = None,
        actor: Optional[AuthenticatedUser] = None,
    ) -> ShipmentStatsDTO:
        resp = execute_grpc_with_retry(
            lambda **kw: self._stub().GetShipmentStats(
                pb2.GetShipmentStatsRequest(
                    filter=self._filter_to_proto(filter_dto),
                    actor=actor_to_proto(actor, pb2.ShipmentActorContext),
                ),
                **kw,
            ),
            service_name="gateway_bff",
            target_service="shipment_service",
            method="GetShipmentStats",
            timeout=self._timeout,
            max_attempts=self._max_attempts,
        )
        return ShipmentStatsDTO(
            total_count=resp.total_count,
            total_revenue=Decimal(str(round(resp.total_revenue, 2))),
            average_price=Decimal(str(round(resp.average_price, 2))),
            min_price=Decimal(str(round(resp.min_price, 2))),
            max_price=Decimal(str(round(resp.max_price, 2))),
            average_weight=float(resp.average_weight),
            status_breakdown=[
                StatusCountDTO(status=sb.status, count=sb.count)
                for sb in resp.status_breakdown
            ],
            city_breakdown=[
                CityRevenueStatsDTO(
                    city=cb.city,
                    shipment_count=cb.shipment_count,
                    total_revenue=Decimal(str(round(cb.total_revenue, 2))),
                )
                for cb in resp.city_breakdown
            ],
            tariff_breakdown=[
                TariffUsageStatsDTO(
                    tariff_name=tb.tariff_name,
                    count=tb.count,
                    revenue=Decimal(str(round(tb.revenue, 2))),
                )
                for tb in resp.tariff_breakdown
            ],
        )

    def get_tracking_timeline(
        self, tracking_number: str, actor: Optional[AuthenticatedUser] = None
    ) -> Optional[TrackingTimelineDTO]:
        """
        Scenario 4.8: Gateway BFF aggregates tracking across Shipment, Delivery, and Courier gRPC services.
        Implements graceful degradation: if CourierService or DeliveryService is temporarily unavailable,
        logs the degradation and falls back to available ShipmentService status history.
        """
        clean_num = (tracking_number or "").strip()
        if not clean_num:
            return None

        shipment = self.get_by_tracking_number(clean_num, actor=actor)
        if not shipment:
            return None

        courier_lat: Optional[float] = None
        courier_lon: Optional[float] = None
        checkpoints = []

        if self._delivery_client:
            try:
                active_delivery = self._delivery_client.get_active_delivery_by_shipment_id(shipment.id)
                if active_delivery and active_delivery.courier_id and self._courier_client:
                    try:
                        loc = self._courier_client.get_location(active_delivery.courier_id)
                        courier_lat = loc.get("latitude")
                        courier_lon = loc.get("longitude")
                    except ExternalServiceError as loc_exc:
                        log_event(
                            logger,
                            logging.WARNING,
                            f"Graceful degradation in tracking: CourierService unavailable ({loc_exc})",
                            service="gateway_bff",
                            stage="tracking.courier_location",
                            event="graceful_degradation",
                            target_service="courier_service",
                            method="GetCourierLocation",
                            status="DEGRADED",
                            error_type=type(loc_exc).__name__,
                            error_message=str(loc_exc),
                        )

                checkpoints = self._delivery_client.get_checkpoints_for_shipment(shipment.id)
            except ExternalServiceError as deliv_exc:
                log_event(
                    logger,
                    logging.WARNING,
                    f"Graceful degradation in tracking: DeliveryService unavailable, using Shipment history ({deliv_exc})",
                    service="gateway_bff",
                    stage="tracking.delivery_checkpoints",
                    event="graceful_degradation",
                    target_service="delivery_service",
                    method="GetCheckpointsForShipment",
                    status="DEGRADED",
                    error_type=type(deliv_exc).__name__,
                    error_message=str(deliv_exc),
                )
                checkpoints = []

        events: List[TrackingEventDTO] = [
            TrackingEventDTO(
                timestamp=cp.recorded_at,
                status=cp.status,
                location_name=cp.location_name,
                description=cp.notes,
            )
            for cp in checkpoints
        ]

        if not events:
            hist_resp = execute_grpc_with_retry(
                lambda **kw: self._stub().GetStatusHistory(
                    pb2.GetStatusHistoryRequest(shipment_id=str(shipment.id)), **kw
                ),
                service_name="gateway_bff",
                target_service="shipment_service",
                method="GetStatusHistory",
                timeout=self._timeout,
                max_attempts=self._max_attempts,
            )
            for h in hist_resp.history:
                events.append(
                    TrackingEventDTO(
                        timestamp=_parse_dt(h.changed_at),
                        status=h.status,
                        location_name=shipment.origin_city,
                        description=h.comment or None,
                    )
                )

        events.sort(key=lambda ev: ev.timestamp)

        return TrackingTimelineDTO(
            tracking_number=shipment.tracking_number,
            status=shipment.current_status,
            origin_city=shipment.origin_city,
            dest_city=shipment.dest_city,
            courier_lat=courier_lat,
            courier_lon=courier_lon,
            events=events,
        )

    def create_shipment(
        self, input_data: dict, actor: Optional[AuthenticatedUser] = None
    ) -> ShipmentDTO:
        tariff_id = input_data.get("tariff_id") or input_data.get("tariffId")
        if not tariff_id:
            raise ValidationError("tariffId is required")

        dims = input_data.get("dimensions", {})
        req = pb2.CreateShipmentRequest(
            tariff_id=str(tariff_id),
            weight_kg=float(input_data.get("weight_kg") or input_data.get("weightKg", 1.0)),
            length_cm=float(dims.get("length_cm") or dims.get("lengthCm", 10.0)),
            width_cm=float(dims.get("width_cm") or dims.get("widthCm", 10.0)),
            height_cm=float(dims.get("height_cm") or dims.get("heightCm", 10.0)),
            origin_city=input_data.get("origin_city") or input_data.get("originCity", "Минск"),
            origin_address=input_data.get("origin_address") or input_data.get("originAddress", "ул. Ленина, 1"),
            origin_lat=float(input_data.get("origin_lat") or input_data.get("originLat", 53.9006)),
            origin_lon=float(input_data.get("origin_lon") or input_data.get("originLon", 27.5590)),
            dest_city=input_data.get("dest_city") or input_data.get("destCity", "Брест"),
            dest_address=input_data.get("dest_address") or input_data.get("destAddress", "ул. Советская, 10"),
            dest_lat=float(input_data.get("dest_lat") or input_data.get("destLat", 52.0976)),
            dest_lon=float(input_data.get("dest_lon") or input_data.get("destLon", 23.7341)),
            recipient_name=input_data.get("recipient_name") or input_data.get("recipientName", "Получатель"),
            recipient_phone=input_data.get("recipient_phone") or input_data.get("recipientPhone", "+375291234567"),
            actor=actor_to_proto(actor, pb2.ShipmentActorContext),
        )
        mut_timeout = self._timeout if self._timeout is not None else DEFAULT_GRPC_MUTATION_TIMEOUT_SEC
        resp = execute_grpc_with_retry(
            lambda **kw: self._stub().CreateShipment(req, **kw),
            service_name="gateway_bff",
            target_service="shipment_service",
            method="CreateShipment",
            timeout=mut_timeout,
            max_attempts=self._max_attempts,
            stage="createShipment.rpc",
        )
        shipment = _proto_to_shipment_dto(resp)
        self._get_cache().delete_pattern("analytics:summary:*", service="gateway_bff")

        # Wait briefly for async Kafka consumers (shipment.created -> RouteService -> route.built -> DeliveryService)
        if self._route_client and self._delivery_client:
            deadline = time.monotonic() + 6.0
            while time.monotonic() < deadline:
                try:
                    route_ok = self._route_client.get_route_by_shipment_id(shipment.id) is not None
                    deliv_ok = self._delivery_client.get_active_delivery_by_shipment_id(shipment.id) is not None
                    if route_ok and deliv_ok:
                        break
                except ExternalServiceError as poll_exc:
                    log_event(
                        logger,
                        logging.WARNING,
                        f"Transient poll error waiting for async route/delivery creation: {poll_exc}",
                        service="gateway_bff",
                        stage="createShipment.kafka_settle",
                        event="graceful_degradation",
                        status="DEGRADED",
                        error_type=type(poll_exc).__name__,
                        error_message=str(poll_exc),
                    )
                    break
                time.sleep(0.05)

        return shipment

    def cancel_shipment(
        self,
        tracking_number: str,
        reason: Optional[str] = None,
        actor: Optional[AuthenticatedUser] = None,
    ) -> bool:
        mut_timeout = self._timeout if self._timeout is not None else DEFAULT_GRPC_MUTATION_TIMEOUT_SEC
        resp = execute_grpc_with_retry(
            lambda **kw: self._stub().CancelShipment(
                pb2.CancelShipmentRequest(
                    tracking_number=tracking_number,
                    reason=reason or "",
                    actor=actor_to_proto(actor, pb2.ShipmentActorContext),
                ),
                **kw,
            ),
            service_name="gateway_bff",
            target_service="shipment_service",
            method="CancelShipment",
            timeout=mut_timeout,
            max_attempts=self._max_attempts,
            stage="cancelShipment.rpc",
        )
        self._get_cache().delete_pattern("analytics:summary:*", service="gateway_bff")
        self._get_cache().delete_pattern("route:*", service="gateway_bff")
        return bool(resp.success)
