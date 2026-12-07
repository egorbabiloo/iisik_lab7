# -*- coding: utf-8 -*-
"""
Comprehensive gRPC & Apache Kafka Integration Tests for Lab 6.
Verifies:
1. Absence of mock in-process service wiring in GatewayContainer.
2. All 7 gRPC servers adhere to LR2 protobuf contracts and domain exception propagation.
3. All 6 Apache Kafka topics exist and carry LR2-compliant JSON event envelopes.
4. End-to-end execution flow: GraphQL -> gRPC -> Kafka Producer -> Kafka Consumers -> DB persistence
   across ShipmentService, TariffService, RouteService, DeliveryService, CourierService,
   AnalyticsService, and NotificationService.
"""

import json
import time
import uuid

from confluent_kafka import Consumer
import grpc
import pytest
from sqlalchemy import text

from generated import analytics_service_pb2, analytics_service_pb2_grpc
from generated import courier_service_pb2, courier_service_pb2_grpc
from generated import delivery_service_pb2, delivery_service_pb2_grpc
from generated import route_service_pb2, route_service_pb2_grpc
from generated import shipment_service_pb2, shipment_service_pb2_grpc
from generated import tariff_service_pb2, tariff_service_pb2_grpc
from generated import user_service_pb2, user_service_pb2_grpc
from gateway.clients.container import GatewayContainer
from services.common.database import get_engine_for_db
from services.common.grpc_config import get_grpc_address
from services.common.kafka_bus import (
    ALL_TOPICS,
    KAFKA_BOOTSTRAP_SERVERS,
    TOPIC_COURIER_LOCATION_UPDATED,
    TOPIC_DELIVERY_ASSIGNED,
    TOPIC_DELIVERY_COMPLETED,
    TOPIC_DELIVERY_STATUS_CHANGED,
    TOPIC_ROUTE_BUILT,
    TOPIC_SHIPMENT_CREATED,
    ensure_kafka_topics,
    is_kafka_available,
)
from tests.test_graphql_e2e.conftest import (
    GraphQLExecutor,
    KNOWN_CLIENT_ID,
    KNOWN_COURIER_ID,
    KNOWN_TARIFF_ID,
    KNOWN_TRACKING_NUMBER,
)


def _poll_kafka_for_match(topic: str, predicate, timeout_sec: float = 8.0) -> dict | None:
    """Consumes from earliest on a fresh test group_id until predicate(envelope) matches."""
    consumer = Consumer(
        {
            "bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS,
            "group.id": f"test-verifier-{uuid.uuid4().hex[:8]}",
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
        }
    )
    consumer.subscribe([topic])
    deadline = time.monotonic() + timeout_sec
    try:
        while time.monotonic() < deadline:
            msg = consumer.poll(timeout=0.2)
            if msg is None or msg.error():
                continue
            envelope = json.loads(msg.value().decode("utf-8"))
            if predicate(envelope):
                return envelope
        return None
    finally:
        consumer.close()


# ==============================================================================
# 1. Architecture & Infrastructure Verification
# ==============================================================================


def test_gateway_container_has_no_mock_service_wiring():
    """Verify GatewayContainer holds pure network clients (gRPC + REST) without mock services."""
    container = GatewayContainer()
    for client_attr in (
        "user_client",
        "tariff_client",
        "courier_client",
        "route_client",
        "delivery_client",
        "shipment_client",
        "analytics_client",
    ):
        client = getattr(container, client_attr)
        assert not hasattr(client, "_service"), f"{client_attr} still holds in-process mock _service"
        assert not hasattr(client, "_shipment_service"), f"{client_attr} still holds mock _shipment_service"
        assert not hasattr(client, "_delivery_service"), f"{client_attr} still holds mock _delivery_service"
        assert hasattr(client, "_target") or hasattr(client, "_channel")


def test_kafka_broker_and_all_6_topics_active():
    """Verify real Apache Kafka broker is reachable and all 6 LR2 topics are provisioned."""
    assert is_kafka_available(), f"Kafka broker at {KAFKA_BOOTSTRAP_SERVERS} is not reachable"
    ensure_kafka_topics(ALL_TOPICS)
    from confluent_kafka.admin import AdminClient

    admin = AdminClient({"bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS})
    topics = set(admin.list_topics(timeout=5.0).topics.keys())
    for topic in ALL_TOPICS:
        assert topic in topics, f"Missing Kafka topic: {topic}"


# ==============================================================================
# 2. Direct gRPC Contract Tests (LR2 Proto3 Compliance)
# ==============================================================================


def test_grpc_user_and_tariff_contracts():
    """Verify UserService and TariffService gRPC endpoints match LR2 contracts."""
    with grpc.insecure_channel(get_grpc_address("user")) as u_ch:
        u_stub = user_service_pb2_grpc.UserServiceStub(u_ch)
        u_resp = u_stub.GetUserById(user_service_pb2.GetUserByIdRequest(user_id=KNOWN_CLIENT_ID))
        assert u_resp.found is True
        assert u_resp.email == "client@logistics.by"
        assert u_resp.role == "ROLE_CLIENT"

    with grpc.insecure_channel(get_grpc_address("tariff")) as t_ch:
        t_stub = tariff_service_pb2_grpc.TariffServiceStub(t_ch)
        list_resp = t_stub.ListActiveTariffs(tariff_service_pb2.ListActiveTariffsRequest())
        assert len(list_resp.tariffs) >= 3

        calc_resp = t_stub.CalculatePrice(
            tariff_service_pb2.CalculatePriceRequest(
                tariff_id=KNOWN_TARIFF_ID,
                weight_kg=2.5,
                distance_km=350.0,
                origin_city="Минск",
                dest_city="Брест",
            )
        )
        assert calc_resp.total_price == pytest.approx(26.25, abs=0.05)
        assert calc_resp.estimated_delivery_days == 3


def test_grpc_shipment_route_delivery_courier_contracts():
    """Verify ShipmentService, RouteService, DeliveryService, CourierService, AnalyticsService gRPC RPCs."""
    with grpc.insecure_channel(get_grpc_address("shipment")) as s_ch:
        s_stub = shipment_service_pb2_grpc.ShipmentServiceStub(s_ch)
        s_resp = s_stub.GetShipmentByTracking(
            shipment_service_pb2.GetShipmentRequest(tracking_number=KNOWN_TRACKING_NUMBER)
        )
        assert s_resp.found is True
        assert s_resp.tracking_number == KNOWN_TRACKING_NUMBER
        shipment_id = s_resp.shipment_id

    with grpc.insecure_channel(get_grpc_address("route")) as r_ch:
        r_stub = route_service_pb2_grpc.RouteServiceStub(r_ch)
        r_resp = r_stub.GetRouteByShipmentId(route_service_pb2.GetRouteRequest(shipment_id=shipment_id))
        assert r_resp.found is True
        assert len(r_resp.stages) == 3

    with grpc.insecure_channel(get_grpc_address("delivery")) as d_ch:
        d_stub = delivery_service_pb2_grpc.DeliveryServiceStub(d_ch)
        d_resp = d_stub.GetDeliveryByShipment(
            delivery_service_pb2.GetDeliveryByShipmentRequest(shipment_id=shipment_id)
        )
        assert d_resp.found is True

    with grpc.insecure_channel(get_grpc_address("courier")) as c_ch:
        c_stub = courier_service_pb2_grpc.CourierServiceStub(c_ch)
        avail = c_stub.CheckCourierAvailability(
            courier_service_pb2.CheckAvailabilityRequest(
                courier_id=KNOWN_COURIER_ID, parcel_weight_kg=5.0
            )
        )
        assert avail.courier_id == KNOWN_COURIER_ID
        loc = c_stub.GetCourierLocation(
            courier_service_pb2.GetCourierLocationRequest(courier_id=KNOWN_COURIER_ID)
        )
        assert loc.has_location is True

    with grpc.insecure_channel(get_grpc_address("analytics")) as a_ch:
        a_stub = analytics_service_pb2_grpc.AnalyticsServiceStub(a_ch)
        ev_resp = a_stub.ListStreamEvents(analytics_service_pb2.ListStreamEventsRequest(limit=5))
        assert len(ev_resp.events) >= 1


def test_grpc_user_validate_token_via_auth_service(graphql_client: GraphQLExecutor):
    """Verify UserService.ValidateToken gRPC RPC validates a real JWT issued by Auth Service."""
    from services.auth_service.schemas import LoginRequest
    from services.auth_service.service import AuthService

    tokens = AuthService().login(
        LoginRequest(email="client@logistics.by", password="ClientPass123!")
    )
    with grpc.insecure_channel(get_grpc_address("user")) as u_ch:
        u_stub = user_service_pb2_grpc.UserServiceStub(u_ch)
        res = u_stub.ValidateToken(
            user_service_pb2.ValidateTokenRequest(access_token=tokens.access_token)
        )
        assert res.is_valid is True
        assert res.email == "client@logistics.by"
        assert res.role == "ROLE_CLIENT"


# ==============================================================================
# 3. Full End-to-End Business Execution Flow (GraphQL + gRPC + Kafka)
# ==============================================================================


@pytest.mark.asyncio
async def test_e2e_create_shipment_to_delivery_completion_via_grpc_and_kafka(
    graphql_client: GraphQLExecutor,
):
    """
    Full distributed lifecycle test:
    1. createShipment (GraphQL -> Shipment gRPC -> Tariff gRPC -> Kafka `shipment.created`
       -> Route consumer builds 3 stages + publishes `route.built`
       -> Delivery consumer creates task -> Analytics & Notification consumers persist DB rows)
    2. assignCourier (GraphQL -> Delivery gRPC -> Courier gRPC -> Kafka `delivery.assigned`)
    3. updateDeliveryCheckpoint + updateCourierLocation (Kafka `delivery.status_changed` + `courier.location_updated`)
    4. verifyAndCompleteDelivery (GraphQL -> Delivery gRPC -> Courier gRPC + Shipment gRPC -> Kafka `delivery.completed`)
    5. tracking (GraphQL -> Shipment + Delivery + Courier gRPC aggregation)
    """
    client_auth = await graphql_client.login_as("client@logistics.by", "ClientPass123!")
    admin_auth = await graphql_client.login_as("admin@logistics.by", "AdminPass123!")
    courier_auth = await graphql_client.login_as("courier1@logistics.by", "CourierPass123!")

    client_headers = {"Authorization": f"Bearer {client_auth['accessToken']}"}
    admin_headers = {"Authorization": f"Bearer {admin_auth['accessToken']}"}
    courier_headers = {"Authorization": f"Bearer {courier_auth['accessToken']}"}

    # --- STEP 1: Create Shipment ---
    create_res = await graphql_client.execute(
        """
        mutation CreateLab6Shipment($input: CreateShipmentInput!) {
          createShipment(input: $input) {
            id
            trackingNumber
            calculatedPrice
            currentStatus
            route {
              id
              status
              totalDistanceKm
              stages { id stageOrder stageType status }
            }
            activeDelivery {
              id
              status
              deliveryType
            }
          }
        }
        """,
        variables={
            "input": {
                "tariffId": KNOWN_TARIFF_ID,
                "weightKg": 3.0,
                "dimensions": {"lengthCm": 25.0, "widthCm": 20.0, "heightCm": 15.0},
                "originCity": "Минск",
                "originAddress": "пр-т Независимости, 58",
                "destCity": "Гомель",
                "destAddress": "ул. Советская, 30",
                "recipientName": "Тестов Сергей",
                "recipientPhone": "+375291230099",
            }
        },
        headers=client_headers,
    )
    assert "errors" not in create_res, f"createShipment errors: {create_res.get('errors')}"
    shipment = create_res["data"]["createShipment"]
    shipment_id = shipment["id"]
    tracking_number = shipment["trackingNumber"]
    delivery_id = shipment["activeDelivery"]["id"]

    assert shipment["currentStatus"] == "CREATED"
    assert len(shipment["route"]["stages"]) == 3
    assert [s["stageType"] for s in shipment["route"]["stages"]] == ["PICKUP", "MAIN_TRANSIT", "LAST_MILE"]
    assert shipment["activeDelivery"]["status"] == "PENDING_ASSIGNMENT"

    # Verify real Kafka messages on `shipment.created` and `route.built`
    ev_created = _poll_kafka_for_match(
        TOPIC_SHIPMENT_CREATED,
        lambda e: e.get("payload", {}).get("shipmentId") == shipment_id,
    )
    assert ev_created is not None
    assert ev_created["eventType"] == "ShipmentCreatedEvent"
    assert ev_created["payload"]["trackingNumber"] == tracking_number

    ev_route = _poll_kafka_for_match(
        TOPIC_ROUTE_BUILT,
        lambda e: e.get("payload", {}).get("shipmentId") == shipment_id,
    )
    assert ev_route is not None
    assert ev_route["eventType"] == "RouteBuiltEvent"

    # --- STEP 2: Assign Courier ---
    assign_res = await graphql_client.execute(
        """
        mutation AssignLab6Courier($input: AssignCourierInput!) {
          assignCourier(input: $input) {
            id
            status
            courier { id currentStatus }
          }
        }
        """,
        variables={"input": {"deliveryId": delivery_id, "courierId": KNOWN_COURIER_ID}},
        headers=admin_headers,
    )
    assert "errors" not in assign_res, f"assignCourier errors: {assign_res.get('errors')}"
    assert assign_res["data"]["assignCourier"]["status"] == "ASSIGNED"
    assert assign_res["data"]["assignCourier"]["courier"]["currentStatus"] == "BUSY"

    ev_assigned = _poll_kafka_for_match(
        TOPIC_DELIVERY_ASSIGNED,
        lambda e: e.get("payload", {}).get("deliveryId") == delivery_id,
    )
    assert ev_assigned is not None
    assert ev_assigned["eventType"] == "DeliveryAssignedEvent"

    # --- STEP 3: Update Checkpoint (PICKED_UP) + Update Courier Location ---
    cp_res = await graphql_client.execute(
        """
        mutation CheckpointLab6($input: UpdateDeliveryCheckpointInput!) {
          updateDeliveryCheckpoint(input: $input) {
            id
            status
            locationName
          }
        }
        """,
        variables={
            "input": {
                "deliveryId": delivery_id,
                "status": "PICKED_UP",
                "locationName": "г. Минск, пр-т Независимости, 58",
                "notes": "Забрано у отправителя для ЛР6",
            }
        },
        headers=courier_headers,
    )
    assert "errors" not in cp_res, f"updateDeliveryCheckpoint errors: {cp_res.get('errors')}"
    assert cp_res["data"]["updateDeliveryCheckpoint"]["status"] == "PICKED_UP"

    loc_res = await graphql_client.execute(
        "mutation { updateCourierLocation(input: {latitude: 53.9175, longitude: 27.5844}) }",
        headers=courier_headers,
    )
    assert "errors" not in loc_res
    assert loc_res["data"]["updateCourierLocation"] is True

    ev_status = _poll_kafka_for_match(
        TOPIC_DELIVERY_STATUS_CHANGED,
        lambda e: e.get("payload", {}).get("deliveryId") == delivery_id,
    )
    assert ev_status is not None
    assert ev_status["eventType"] == "DeliveryStatusChangedEvent"

    ev_loc = _poll_kafka_for_match(
        TOPIC_COURIER_LOCATION_UPDATED,
        lambda e: e.get("payload", {}).get("courierId") == KNOWN_COURIER_ID
        and abs(float(e.get("payload", {}).get("latitude", 0.0)) - 53.9175) < 0.001,
    )
    assert ev_loc is not None
    assert ev_loc["eventType"] == "CourierLocationUpdatedEvent"

    # --- STEP 4: Verify OTP & Complete Delivery ---
    complete_res = await graphql_client.execute(
        """
        mutation CompleteLab6($input: VerifyDeliveryCodeInput!) {
          verifyAndCompleteDelivery(input: $input) {
            id
            status
            actualDeliveredAt
          }
        }
        """,
        variables={"input": {"deliveryId": delivery_id, "plainOtpCode": "123456"}},
        headers=courier_headers,
    )
    assert "errors" not in complete_res, f"verifyAndCompleteDelivery errors: {complete_res.get('errors')}"
    assert complete_res["data"]["verifyAndCompleteDelivery"]["status"] == "DELIVERED"

    ev_completed = _poll_kafka_for_match(
        TOPIC_DELIVERY_COMPLETED,
        lambda e: e.get("payload", {}).get("deliveryId") == delivery_id,
    )
    assert ev_completed is not None
    assert ev_completed["eventType"] == "DeliveryCompletedEvent"

    # --- STEP 5: Tracking Timeline & Downstream Kafka DB Persistence Check ---
    track_res = await graphql_client.execute(
        """
        query TrackLab6($tn: String!) {
          tracking(trackingNumber: $tn) {
            trackingNumber
            status
            courierLat
            courierLon
            events { status locationName }
          }
        }
        """,
        variables={"tn": tracking_number},
        headers=client_headers,
    )
    assert "errors" not in track_res
    assert track_res["data"]["tracking"]["status"] == "DELIVERED"
    assert len(track_res["data"]["tracking"]["events"]) >= 2

    # Wait briefly for Analytics & Notification Kafka consumers to flush to PostgreSQL
    deadline = time.monotonic() + 6.0
    analytics_count = 0
    notif_count = 0
    route_status = None
    while time.monotonic() < deadline:
        with get_engine_for_db("analytics_db").connect() as conn:
            analytics_count = conn.execute(
                text("SELECT count(*) FROM events_shipment_stream WHERE shipment_id = :sid"),
                {"sid": shipment_id},
            ).scalar()
        with get_engine_for_db("notification_db").connect() as conn:
            notif_count = conn.execute(
                text("SELECT count(*) FROM notifications WHERE body LIKE :pat"),
                {"pat": f"%{shipment_id}%"},
            ).scalar() + conn.execute(
                text("SELECT count(*) FROM notifications WHERE subject LIKE :pat"),
                {"pat": f"%{tracking_number}%"},
            ).scalar()
        with get_engine_for_db("route_db").connect() as conn:
            route_status = conn.execute(
                text("SELECT status FROM routes WHERE shipment_id = :sid"),
                {"sid": shipment_id},
            ).scalar()
        if analytics_count >= 3 and notif_count >= 3 and route_status == "COMPLETED":
            break
        time.sleep(0.15)

    assert analytics_count >= 3, f"Expected >=3 Kafka events in analytics_db, got {analytics_count}"
    assert notif_count >= 3, f"Expected >=3 Kafka notifications in notification_db, got {notif_count}"
    assert route_status == "COMPLETED", f"Expected RouteService Kafka consumer to mark route COMPLETED, got {route_status}"
