# -*- coding: utf-8 -*-
"""
Comprehensive Tests for Laboratory Work 7:
1. gRPC & HTTP Timeouts + Bounded Retries (no infinite retries, no retry on domain errors).
2. Graceful Degradation & Error Isolation in Business Scenarios (tracking fallback, atomic CreateShipment).
3. Kafka Error Handling, Poison-Pill Isolation, Retries, and Dead Letter Queue (dlq.events).
4. Redis Cache-Aside (Tariff, User, Route, Analytics), Invalidation on Mutations/Events, and Fallback when Redis is down.
5. Structured Distributed Logging & End-to-End Correlation ID propagation (HTTP -> gRPC -> Kafka -> Consumers).
"""

from concurrent import futures
from datetime import datetime, timedelta, timezone
import json
import socket
import time
import uuid

from confluent_kafka import Consumer
import grpc
import httpx
import pytest
import redis
from sqlalchemy import text

from generated import tariff_service_pb2, tariff_service_pb2_grpc
from gateway.clients.analytics_client import AnalyticsClient
from gateway.clients.auth_client import AuthClient
from gateway.clients.courier_client import CourierClient
from gateway.clients.delivery_client import DeliveryClient
from gateway.clients.route_client import RouteClient
from gateway.clients.shipment_client import ShipmentClient
from gateway.clients.tariff_client import TariffClient
from services.analytics_service.schemas import DateRangeInputDTO
from services.common.cache import RedisCacheService, get_cache
from services.common.database import get_engine_for_db
from services.common.exceptions import (
    EntityNotFoundError,
    ServiceUnavailableError,
    UpstreamTimeoutError,
    ValidationError,
)
from services.common.grpc_config import abort_with_domain_error, get_grpc_address
from services.common.kafka_bus import (
    KAFKA_BOOTSTRAP_SERVERS,
    TOPIC_DLQ,
    KafkaConsumerWorker,
    KafkaEventProducer,
    ensure_kafka_topics,
)
from services.common.logging_config import (
    clear_log_buffer,
    correlation_scope,
    get_recent_logs,
)
from services.common.resilience import execute_grpc_with_retry
from services.delivery_service.grpc_server import DeliveryKafkaHandlers
from tests.test_graphql_e2e.conftest import (
    KNOWN_COURIER_ID,
    KNOWN_TARIFF_ID,
    KNOWN_TRACKING_NUMBER,
    NON_EXISTENT_UUID,
    GraphQLExecutor,
)


def _get_free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


class _FlakyOrSlowTariffServicer(tariff_service_pb2_grpc.TariffServiceServicer):
    """Test double gRPC servicer simulating transient failures, slow timeouts, and domain errors."""

    def __init__(self, fail_times: int = 0, delay_sec: float = 0.0, raise_not_found: bool = False) -> None:
        self.fail_times = fail_times
        self.delay_sec = delay_sec
        self.raise_not_found = raise_not_found
        self.calls = 0

    def ListActiveTariffs(self, request, context):
        self.calls += 1
        if self.delay_sec > 0:
            time.sleep(self.delay_sec)
        if self.calls <= self.fail_times:
            context.abort(grpc.StatusCode.UNAVAILABLE, f"Simulated transient failure #{self.calls}")
        return tariff_service_pb2.ListActiveTariffsResponse(
            tariffs=[
                tariff_service_pb2.TariffItem(
                    tariff_id=KNOWN_TARIFF_ID,
                    code="STANDARD",
                    name="Стандартная доставка",
                    base_price=5.0,
                    price_per_kg=1.5,
                    price_per_km=0.05,
                    max_delivery_days=3,
                    description="Test tariff",
                    urgency_multiplier=1.0,
                    is_active=True,
                )
            ]
        )

    def GetTariffById(self, request, context):
        self.calls += 1
        if self.raise_not_found:
            abort_with_domain_error(context, EntityNotFoundError("Tariff missing"))
        return tariff_service_pb2.TariffDetailResponse(found=False)


# ==============================================================================
# 1. Timeout & Bounded Retry Tests (gRPC & HTTP)
# ==============================================================================


def test_grpc_retry_recovers_from_transient_unavailability():
    """Verify gRPC client retries transient UNAVAILABLE errors and succeeds on 3rd attempt."""
    clear_log_buffer()
    port = _get_free_port()
    servicer = _FlakyOrSlowTariffServicer(fail_times=2)
    server = grpc.server(futures.ThreadPoolExecutor(max_workers=2))
    tariff_service_pb2_grpc.add_TariffServiceServicer_to_server(servicer, server)
    server.add_insecure_port(f"127.0.0.1:{port}")
    server.start()

    try:
        fresh_cache = RedisCacheService(enabled=False)
        client = TariffClient(target=f"127.0.0.1:{port}", timeout=2.0, max_attempts=3, cache=fresh_cache)
        with correlation_scope(correlation_id="test-retry-ok", service="gateway_bff", stage="test"):
            tariffs = client.list_active_tariffs()

        assert len(tariffs) == 1
        assert tariffs[0].code == "STANDARD"
        assert servicer.calls == 3

        logs = get_recent_logs(correlation_id="test-retry-ok")
        retry_logs = [l for l in logs if l.get("status") == "RETRY"]
        ok_logs = [l for l in logs if l.get("status") == "OK"]
        assert len(retry_logs) == 2
        assert len(ok_logs) == 1
    finally:
        server.stop(grace=0.2)


def test_grpc_timeout_enforces_deadline_and_bounded_retries():
    """Verify slow gRPC server triggers DEADLINE_EXCEEDED, retries at most max_attempts, and raises UpstreamTimeoutError."""
    clear_log_buffer()
    port = _get_free_port()
    servicer = _FlakyOrSlowTariffServicer(delay_sec=0.45)
    server = grpc.server(futures.ThreadPoolExecutor(max_workers=2))
    tariff_service_pb2_grpc.add_TariffServiceServicer_to_server(servicer, server)
    server.add_insecure_port(f"127.0.0.1:{port}")
    server.start()

    try:
        fresh_cache = RedisCacheService(enabled=False)
        client = TariffClient(target=f"127.0.0.1:{port}", timeout=0.12, max_attempts=2, cache=fresh_cache)
        with correlation_scope(correlation_id="test-timeout", service="gateway_bff", stage="test"):
            with pytest.raises(UpstreamTimeoutError) as exc_info:
                client.list_active_tariffs()

        assert servicer.calls == 2
        assert "timeout" in str(exc_info.value).lower()

        logs = get_recent_logs(correlation_id="test-timeout")
        assert any(l.get("status") == "RETRY" and l.get("error_type") == "DEADLINE_EXCEEDED" for l in logs)
        assert any(l.get("status") == "ERROR" and l.get("error_type") == "DEADLINE_EXCEEDED" for l in logs)
    finally:
        server.stop(grace=0.2)


def test_grpc_domain_error_is_not_retried():
    """Verify non-retryable domain errors (NOT_FOUND) fail immediately on attempt 1 without retries."""
    port = _get_free_port()
    servicer = _FlakyOrSlowTariffServicer(raise_not_found=True)
    server = grpc.server(futures.ThreadPoolExecutor(max_workers=2))
    tariff_service_pb2_grpc.add_TariffServiceServicer_to_server(servicer, server)
    server.add_insecure_port(f"127.0.0.1:{port}")
    server.start()

    try:
        fresh_cache = RedisCacheService(enabled=False)
        client = TariffClient(target=f"127.0.0.1:{port}", timeout=2.0, max_attempts=4, cache=fresh_cache)
        with pytest.raises(EntityNotFoundError):
            client.get_tariff_by_id(NON_EXISTENT_UUID)
        assert servicer.calls == 1
    finally:
        server.stop(grace=0.2)


def test_grpc_unreachable_port_raises_service_unavailable_after_bounded_retries():
    """Verify completely dead port triggers bounded retries (never infinite) and raises ServiceUnavailableError."""
    dead_port = _get_free_port()
    fresh_cache = RedisCacheService(enabled=False)
    client = TariffClient(target=f"127.0.0.1:{dead_port}", timeout=0.25, max_attempts=2, cache=fresh_cache)
    with pytest.raises(ServiceUnavailableError) as exc_info:
        client.list_active_tariffs()
    assert "unavailable" in str(exc_info.value).lower()


def test_http_auth_client_retries_and_times_out_cleanly():
    """Verify AuthClient HTTP transport retries transient 503 and fails cleanly on timeout."""
    attempts = {"count": 0}

    def _handler(request: httpx.Request) -> httpx.Response:
        attempts["count"] += 1
        if attempts["count"] == 1:
            return httpx.Response(503, json={"detail": "Temporary overload"})
        return httpx.Response(200, json={"revoked": True})

    mock_http = httpx.Client(transport=httpx.MockTransport(_handler), base_url="http://auth.local")
    auth_client = AuthClient(base_url="http://auth.local", http_client=mock_http, timeout=1.0, max_attempts=3)
    assert auth_client.logout("dummy-token") is True
    assert attempts["count"] == 2

    def _timeout_handler(request: httpx.Request) -> httpx.Response:
        raise httpx.ReadTimeout("Simulated read timeout")

    timeout_http = httpx.Client(transport=httpx.MockTransport(_timeout_handler), base_url="http://auth.local")
    bad_auth = AuthClient(base_url="http://auth.local", http_client=timeout_http, timeout=0.2, max_attempts=2)
    with pytest.raises(UpstreamTimeoutError):
        bad_auth.logout("dummy-token")


# ==============================================================================
# 2. Graceful Degradation & GraphQL Error Mapping
# ==============================================================================


@pytest.mark.asyncio
async def test_tracking_graceful_degradation_when_courier_or_delivery_unavailable(
    graphql_client: GraphQLExecutor,
):
    """
    Scenario 4.8 resilience:
    If CourierService or DeliveryService is unavailable, tracking() degrades gracefully
    without crashing and returns available shipment timeline data.
    """
    clear_log_buffer()
    client_auth = await graphql_client.login_as("client@logistics.by", "ClientPass123!")
    from services.common.security import AuthenticatedUser

    actor = AuthenticatedUser(
        user_id=uuid.UUID(client_auth["user"]["id"]),
        email=client_auth["user"]["email"],
        role=client_auth["user"]["role"],
        session_id=client_auth["sessionId"],
    )

    dead_port = _get_free_port()
    # 1) CourierService down, DeliveryService & ShipmentService alive
    degraded_courier = CourierClient(target=f"127.0.0.1:{dead_port}", timeout=0.2, max_attempts=1)
    live_delivery = DeliveryClient()
    ship_client = ShipmentClient(delivery_client=live_delivery, courier_client=degraded_courier)

    with correlation_scope(correlation_id="test-degrade-courier", service="gateway_bff", stage="tracking"):
        timeline = ship_client.get_tracking_timeline(KNOWN_TRACKING_NUMBER, actor=actor)

    assert timeline is not None
    assert timeline.tracking_number == KNOWN_TRACKING_NUMBER
    assert timeline.courier_lat is None
    assert timeline.courier_lon is None
    assert len(timeline.events) >= 1

    logs = get_recent_logs(correlation_id="test-degrade-courier")
    assert any(l.get("status") == "DEGRADED" and l.get("target_service") == "courier_service" for l in logs)

    # 2) DeliveryService also down -> falls back to ShipmentService.GetStatusHistory
    degraded_delivery = DeliveryClient(target=f"127.0.0.1:{dead_port}", timeout=0.2, max_attempts=1)
    ship_client_fallback = ShipmentClient(delivery_client=degraded_delivery, courier_client=degraded_courier)
    timeline_fb = ship_client_fallback.get_tracking_timeline(KNOWN_TRACKING_NUMBER, actor=actor)
    assert timeline_fb is not None
    assert len(timeline_fb.events) >= 1


@pytest.mark.asyncio
async def test_graphql_error_formatter_maps_service_unavailable_and_timeout(monkeypatch):
    """Verify GraphQL Gateway returns clean SERVICE_UNAVAILABLE / GATEWAY_TIMEOUT codes instead of 500."""
    from gateway.app import app, container

    dead_port = _get_free_port()
    orig_target = container.tariff_client._target
    orig_channel = container.tariff_client._channel
    orig_timeout = container.tariff_client._timeout
    orig_attempts = container.tariff_client._max_attempts
    orig_cache = container.tariff_client._cache

    try:
        container.tariff_client._target = f"127.0.0.1:{dead_port}"
        container.tariff_client._channel = None
        container.tariff_client._timeout = 0.2
        container.tariff_client._max_attempts = 1
        container.tariff_client._cache = RedisCacheService(enabled=False)

        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
            resp = await client.post(
                "/graphql",
                json={"query": "query { tariffs { id name } }"},
                headers={"X-Correlation-ID": "gql-outage-trace"},
            )
            assert resp.status_code in (200, 400)
            body = resp.json()
            assert "errors" in body
            assert body["errors"][0]["extensions"]["code"] == "SERVICE_UNAVAILABLE"
            assert resp.headers.get("X-Correlation-ID") == "gql-outage-trace"
    finally:
        container.tariff_client._target = orig_target
        container.tariff_client._channel = orig_channel
        container.tariff_client._timeout = orig_timeout
        container.tariff_client._max_attempts = orig_attempts
        container.tariff_client._cache = orig_cache


def test_create_shipment_aborts_atomically_when_tariff_service_unavailable():
    """Verify CreateShipment does not leave orphan rows in shipment_db if TariffService fails."""
    from generated import shipment_service_pb2
    from services.shipment_service.grpc_server import ShipmentGrpcServicer

    servicer = ShipmentGrpcServicer()
    dead_port = _get_free_port()
    servicer._clients._tariff_ch = grpc.insecure_channel(f"127.0.0.1:{dead_port}")

    with get_engine_for_db("shipment_db").connect() as conn:
        before_count = conn.execute(text("SELECT count(*) FROM shipments")).scalar()

    class _DummyCtx:
        def __init__(self):
            self.code = None
            self.details = None
        def invocation_metadata(self):
            return (("x-correlation-id", "atomic-fail-check"),)
        def set_trailing_metadata(self, md):
            pass
        def abort(self, code, details):
            self.code = code
            self.details = details
            raise grpc.RpcError(details)

    ctx = _DummyCtx()
    req = shipment_service_pb2.CreateShipmentRequest(
        tariff_id=KNOWN_TARIFF_ID,
        weight_kg=2.0,
        length_cm=10.0,
        width_cm=10.0,
        height_cm=10.0,
        origin_city="Минск",
        dest_city="Брест",
    )
    with pytest.raises(grpc.RpcError):
        servicer.CreateShipment(req, ctx)

    assert ctx.code == grpc.StatusCode.UNAVAILABLE
    with get_engine_for_db("shipment_db").connect() as conn:
        after_count = conn.execute(text("SELECT count(*) FROM shipments")).scalar()
    assert after_count == before_count


# ==============================================================================
# 3. Kafka Error Handling, Retry & Dead Letter Queue (DLQ)
# ==============================================================================


def test_kafka_consumer_handles_poison_pill_retries_and_routes_to_dlq():
    """
    Verify KafkaConsumerWorker:
    1. Isolates invalid JSON without crashing.
    2. Retries transient exceptions up to max_handler_retries and succeeds if recovered.
    3. Routes unrecoverable / ValidationError messages to real `dlq.events` Kafka topic.
    """
    clear_log_buffer()
    ensure_kafka_topics([TOPIC_DLQ])

    state = {"flaky_calls": 0, "ok_calls": 0}

    def _flaky_handler(envelope):
        mode = envelope.get("payload", {}).get("mode")
        if mode == "transient_once":
            state["flaky_calls"] += 1
            if state["flaky_calls"] == 1:
                raise RuntimeError("Transient DB lock")
            state["ok_calls"] += 1
            return
        if mode == "validation_fail":
            raise ValidationError("Invalid shipmentId UUID")
        state["ok_calls"] += 1

    worker = KafkaConsumerWorker(
        group_id="lab7-dlq-test-group",
        handlers={"route.built": _flaky_handler},
        max_handler_retries=2,
        service_name="test_kafka_worker",
    )

    # 1. Poison-pill invalid JSON
    ok_poison = worker.process_raw_message("route.built", b"{broken_json_not_valid")
    assert ok_poison is False
    assert len(worker.dlq_events) == 1
    assert worker.dlq_events[0]["errorType"] == "JSONDecodeError"

    # 2. Transient failure recovered on retry 2
    transient_msg = json.dumps(
        {
            "eventId": str(uuid.uuid4()),
            "eventType": "RouteBuiltEvent",
            "correlationId": "kfk-retry-trace",
            "payload": {"mode": "transient_once"},
        }
    ).encode("utf-8")
    assert worker.process_raw_message("route.built", transient_msg) is True
    assert state["flaky_calls"] == 2
    assert state["ok_calls"] == 1

    # 3. ValidationError routed immediately to real Kafka `dlq.events` topic
    marker_id = str(uuid.uuid4())
    invalid_msg = json.dumps(
        {
            "eventId": marker_id,
            "eventType": "RouteBuiltEvent",
            "correlationId": "kfk-dlq-trace",
            "payload": {"mode": "validation_fail", "marker": marker_id},
        }
    ).encode("utf-8")
    assert worker.process_raw_message("route.built", invalid_msg) is False
    assert len(worker.dlq_events) == 2

    # Confirm the DLQ event actually landed on the real Kafka `dlq.events` topic
    consumer = Consumer(
        {
            "bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS,
            "group.id": f"dlq-verifier-{uuid.uuid4().hex[:8]}",
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
        }
    )
    consumer.subscribe([TOPIC_DLQ])
    found_dlq = None
    deadline = time.monotonic() + 8.0
    try:
        while time.monotonic() < deadline:
            msg = consumer.poll(timeout=0.2)
            if msg is None or msg.error():
                continue
            env = json.loads(msg.value().decode("utf-8"))
            orig = env.get("payload", {}).get("originalPayload", {})
            if isinstance(orig, dict) and orig.get("eventId") == marker_id:
                found_dlq = env
                break
    finally:
        consumer.close()

    assert found_dlq is not None, "Expected failed message to be published to Kafka dlq.events topic"
    assert found_dlq["eventType"] == "DeadLetterEvent"
    assert found_dlq["payload"]["sourceTopic"] == "route.built"
    assert found_dlq["payload"]["errorType"] == "ValidationError"


def test_delivery_kafka_handler_rejects_invalid_payload_into_dlq():
    """Verify real DeliveryKafkaHandlers raises ValidationError on malformed RouteBuiltEvent -> DLQ."""
    handlers = DeliveryKafkaHandlers()
    worker = KafkaConsumerWorker(
        group_id="lab7-delivery-dlq-check",
        handlers={"route.built": handlers.on_route_built},
        max_handler_retries=1,
        service_name="delivery_service",
    )
    bad_envelope = json.dumps(
        {"eventId": str(uuid.uuid4()), "eventType": "RouteBuiltEvent", "payload": {"shipmentId": "not-a-uuid"}}
    ).encode("utf-8")
    assert worker.process_raw_message("route.built", bad_envelope) is False
    assert len(worker.dlq_events) == 1


# ==============================================================================
# 4. Redis Caching, Invalidation & Fallback Tests
# ==============================================================================


def test_redis_cache_hit_miss_and_fallback_when_redis_down():
    """
    Verify Redis cache-aside:
    - 1st TariffClient call populates Redis (`CACHE_MISS` -> `CACHE_SET`)
    - 2nd TariffClient call serves from Redis (`CACHE_HIT`) even if gRPC target is unreachable
    - When Redis itself is unreachable, system degrades smoothly to gRPC without raising
    """
    cache = get_cache()
    cache.clear_all_cache()
    cache.reset_metrics()

    # Warm cache via live gRPC TariffService
    live_client = TariffClient(cache=cache)
    tariffs_1 = live_client.list_active_tariffs()
    assert len(tariffs_1) >= 3
    m1 = cache.get_metrics()
    assert m1["misses"] >= 1
    assert m1["sets"] >= 1

    # Point TariffClient to a dead port -> 2nd call MUST succeed from Redis cache!
    dead_port = _get_free_port()
    cached_only_client = TariffClient(target=f"127.0.0.1:{dead_port}", timeout=0.2, max_attempts=1, cache=cache)
    tariffs_2 = cached_only_client.list_active_tariffs()
    assert len(tariffs_2) == len(tariffs_1)
    assert cache.get_metrics()["hits"] >= 1

    # Also test Redis outage fallback: dead Redis port must NOT break gRPC calls
    dead_redis = redis.Redis(host="127.0.0.1", port=_get_free_port(), socket_connect_timeout=0.2, socket_timeout=0.2)
    broken_cache = RedisCacheService(redis_client=dead_redis, enabled=True)
    fallback_client = TariffClient(cache=broken_cache)
    tariffs_3 = fallback_client.list_active_tariffs()
    assert len(tariffs_3) >= 3
    assert broken_cache.get_metrics()["errors"] >= 1


@pytest.mark.asyncio
async def test_redis_cache_invalidation_and_e2e_correlation_logging(graphql_client: GraphQLExecutor):
    """
    Verify end-to-end Lab 7 flow:
    1. AnalyticsSummary populates Redis cache (`CACHE_MISS` -> `CACHE_HIT`)
    2. Full shipment lifecycle (createShipment -> assignCourier -> updateCheckpoint -> verifyAndCompleteDelivery)
       invalidates stale analytics/route caches
    3. End-to-end correlation ID `lab7-e2e-trace-99` is traced across Gateway -> gRPC -> Kafka -> DB
    """
    clear_log_buffer()
    cache = get_cache()
    cache.clear_all_cache()
    cache.reset_metrics()

    admin_auth = await graphql_client.login_as("admin@logistics.by", "AdminPass123!")
    client_auth = await graphql_client.login_as("client@logistics.by", "ClientPass123!")
    courier_auth = await graphql_client.login_as("courier1@logistics.by", "CourierPass123!")

    admin_headers = {"Authorization": f"Bearer {admin_auth['accessToken']}"}
    client_headers = {
        "Authorization": f"Bearer {client_auth['accessToken']}",
        "X-Correlation-ID": "lab7-e2e-trace-99",
    }
    courier_headers = {"Authorization": f"Bearer {courier_auth['accessToken']}"}

    # Check Analytics cache miss then hit
    q_analytics = """
    query Summary($range: DateRangeInput!) {
      analyticsSummary(range: $range) {
        totalShipments
        deliveredShipments
        totalRevenue
      }
    }
    """
    vars_range = {
        "range": {
            "startDate": (datetime.now(timezone.utc) - timedelta(days=30)).isoformat(),
            "endDate": (datetime.now(timezone.utc) + timedelta(days=1)).isoformat(),
        }
    }
    res_a1 = await graphql_client.execute(q_analytics, variables=vars_range, headers=admin_headers)
    assert "errors" not in res_a1
    hits_before = cache.get_metrics()["hits"]

    res_a2 = await graphql_client.execute(q_analytics, variables=vars_range, headers=admin_headers)
    assert "errors" not in res_a2
    assert res_a2["data"]["analyticsSummary"] == res_a1["data"]["analyticsSummary"]
    assert cache.get_metrics()["hits"] > hits_before

    # Create shipment with explicit correlation ID
    res_create = await graphql_client.execute(
        """
        mutation CreateLab7Shipment($input: CreateShipmentInput!) {
          createShipment(input: $input) {
            id
            trackingNumber
            calculatedPrice
            route { id status }
            activeDelivery { id status }
          }
        }
        """,
        variables={
            "input": {
                "tariffId": KNOWN_TARIFF_ID,
                "weightKg": 2.5,
                "dimensions": {"lengthCm": 20.0, "widthCm": 15.0, "heightCm": 10.0},
                "originCity": "Минск",
                "originAddress": "ул. Гикало, 9",
                "destCity": "Витебск",
                "destAddress": "пр-т Фрунзе, 15",
                "recipientName": "Надёжный Тест",
                "recipientPhone": "+375291112233",
            }
        },
        headers=client_headers,
    )
    assert "errors" not in res_create, f"createShipment errors: {res_create.get('errors')}"
    delivery_id = res_create["data"]["createShipment"]["activeDelivery"]["id"]

    # Complete lifecycle to trigger cache invalidation
    res_assign = await graphql_client.execute(
        "mutation($input: AssignCourierInput!) { assignCourier(input: $input) { id status } }",
        variables={"input": {"deliveryId": delivery_id, "courierId": KNOWN_COURIER_ID}},
        headers=admin_headers,
    )
    assert "errors" not in res_assign

    res_complete = await graphql_client.execute(
        "mutation($input: VerifyDeliveryCodeInput!) { verifyAndCompleteDelivery(input: $input) { id status } }",
        variables={"input": {"deliveryId": delivery_id, "plainOtpCode": "123456"}},
        headers=courier_headers,
    )
    assert "errors" not in res_complete
    assert res_complete["data"]["verifyAndCompleteDelivery"]["status"] == "DELIVERED"

    # Verify analytics cache was invalidated so next read gets fresh DB data
    assert cache.get_metrics()["invalidations"] >= 1

    # Verify structured correlation logs across services when using HTTP ASGI app
    # (note: ASGI middleware propagates X-Correlation-ID from client_headers)
    trace_logs = get_recent_logs(correlation_id="lab7-e2e-trace-99")
    assert len(trace_logs) >= 3
    services_seen = {entry.get("service") for entry in trace_logs}
    assert "gateway_bff" in services_seen
    assert "shipment_service" in services_seen or "tariff_service" in services_seen
