# -*- coding: utf-8 -*-
"""
GatewayContainer: dependency injection container holding real network clients (gRPC + REST) for BFF.
Zero mock services or in-process cross-service wiring.
"""

from typing import Optional

from gateway.clients.analytics_client import AnalyticsClient
from gateway.clients.auth_client import AuthClient
from gateway.clients.base import (
    AnalyticsClientProtocol,
    AuthClientProtocol,
    CourierClientProtocol,
    DeliveryClientProtocol,
    RouteClientProtocol,
    ShipmentClientProtocol,
    TariffClientProtocol,
    UserClientProtocol,
)
from gateway.clients.courier_client import CourierClient
from gateway.clients.delivery_client import DeliveryClient
from gateway.clients.route_client import RouteClient
from gateway.clients.shipment_client import ShipmentClient
from gateway.clients.tariff_client import TariffClient
from gateway.clients.user_client import UserClient


class GatewayContainer:
    """Central registry of real gRPC & REST microservice clients."""

    def __init__(
        self,
        auth_client: Optional[AuthClientProtocol] = None,
        user_client: Optional[UserClientProtocol] = None,
        tariff_client: Optional[TariffClientProtocol] = None,
        courier_client: Optional[CourierClientProtocol] = None,
        shipment_client: Optional[ShipmentClientProtocol] = None,
        route_client: Optional[RouteClientProtocol] = None,
        delivery_client: Optional[DeliveryClientProtocol] = None,
        analytics_client: Optional[AnalyticsClientProtocol] = None,
    ) -> None:
        self.auth_client = auth_client or AuthClient()
        self.user_client = user_client or UserClient()
        self.tariff_client = tariff_client or TariffClient()
        self.courier_client = courier_client or CourierClient()
        self.route_client = route_client or RouteClient()
        self.delivery_client = delivery_client or DeliveryClient()
        self.analytics_client = analytics_client or AnalyticsClient()
        self.shipment_client = shipment_client or ShipmentClient(
            delivery_client=self.delivery_client,
            courier_client=self.courier_client,
            route_client=self.route_client,
        )
