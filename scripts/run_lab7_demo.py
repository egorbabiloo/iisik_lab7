#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
scripts/run_lab7_demo.py
End-to-End Demonstration Runner for Laboratory Work 7:
- gRPC Timeout & Bounded Retry recovery
- Graceful Degradation on CourierService outage during tracking
- Kafka Dead Letter Queue (dlq.events) isolation for invalid messages
- Redis Cache-Aside (hit/miss/invalidation)
- Structured Distributed JSON Logging with Correlation ID propagation
Saves structured verification JSON to scripts/lab7_query_results.json.
"""

import asyncio
from concurrent import futures
from datetime import datetime, timedelta, timezone
from decimal import Decimal
import json
import os
import socket
import sys
import time
import uuid

import grpc
from starlette.datastructures import Headers

BASE_DIR = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
if BASE_DIR not in sys.path:
    sys.path.insert(0, BASE_DIR)

from ariadne import graphql
from generated import tariff_service_pb2, tariff_service_pb2_grpc
from gateway.app import graphql_error_formatter
from gateway.auth import resolve_auth_context
from gateway.clients.container import GatewayContainer
from gateway.clients.courier_client import CourierClient
from gateway.clients.delivery_client import DeliveryClient
from gateway.clients.shipment_client import ShipmentClient
from gateway.clients.tariff_client import TariffClient
from gateway.schema import schema
from scripts.seed_all import COURIER_1_ID, TARIFF_STANDARD_ID, clean_tables, seed_data
from services.common.cache import RedisCacheService, get_cache
from services.common.exceptions import UpstreamTimeoutError
from services.common.kafka_bus import TOPIC_DLQ, KafkaConsumerWorker, ensure_kafka_topics
from services.common.logging_config import (
    clear_log_buffer,
    correlation_scope,
    get_recent_logs,
)
from services.common.security import AuthenticatedUser
from services.delivery_service.grpc_server import DeliveryKafkaHandlers
from services.runtime import ensure_cluster_running, stop_cluster


class _FakeRequest:
    def __init__(self, headers: dict | None = None):
        self.headers = Headers(headers or {})


def decimal_default(obj):
    if isinstance(obj, Decimal):
        return float(obj)
    if isinstance(obj, datetime):
        return obj.isoformat()
    if isinstance(obj, uuid.UUID):
        return str(obj)
    raise TypeError(f"Object of type {type(obj)} is not JSON serializable")


def _free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


class _FlakyTariffServicer(tariff_service_pb2_grpc.TariffServiceServicer):
    def __init__(self, fail_times: int = 2, delay_sec: float = 0.0) -> None:
        self.fail_times = fail_times
        self.delay_sec = delay_sec
        self.calls = 0

    def ListActiveTariffs(self, request, context):
        self.calls += 1
        if self.delay_sec > 0:
            time.sleep(self.delay_sec)
        if self.calls <= self.fail_times:
            context.abort(grpc.StatusCode.UNAVAILABLE, f"Transient overload #{self.calls}")
        return tariff_service_pb2.ListActiveTariffsResponse(
            tariffs=[
                tariff_service_pb2.TariffItem(
                    tariff_id=str(TARIFF_STANDARD_ID),
                    code="STANDARD",
                    name="Стандартная доставка",
                    base_price=5.0,
                    price_per_kg=1.5,
                    price_per_km=0.05,
                    max_delivery_days=3,
                    description="Resilient tariff",
                    urgency_multiplier=1.0,
                    is_active=True,
                )
            ]
        )


async def run_graphql(
    query: str,
    variables: dict | None = None,
    container: GatewayContainer | None = None,
    token: str | None = None,
    correlation_id: str = "demo-lab7-corr",
):
    cnt = container or GatewayContainer()
    headers = {"X-Correlation-ID": correlation_id}
    if token:
        headers["Authorization"] = f"Bearer {token}"
    with correlation_scope(correlation_id=correlation_id, service="gateway_bff", stage="graphql.execute"):
        auth_ctx = resolve_auth_context(_FakeRequest(headers), cnt)
        context = {"request": _FakeRequest(headers), "clients": cnt, **auth_ctx}
        _, result = await graphql(
            schema,
            {"query": query, "variables": variables or {}},
            context_value=context,
            error_formatter=graphql_error_formatter,
        )
        return result


async def main():
    print("================================================================================")
    print("  ЛАБОРАТОРНАЯ РАБОТА №7: УСТОЙЧИВОСТЬ, TIMEOUT/RETRY, REDIS-КЕШ, ЛОГИРОВАНИЕ  ")
    print("================================================================================")

    print("\n[0/5] Сброс БД и Redis-кеша + запуск распределённого кластера (gRPC + Kafka)...")
    clean_tables()
    seed_data()
    ensure_cluster_running(start_kafka_workers=True)
    ensure_kafka_topics([TOPIC_DLQ])
    clear_log_buffer()
    cache = get_cache()
    cache.clear_all_cache()
    cache.reset_metrics()

    container = GatewayContainer()
    demo_results = {}

    try:
        q_login = """
        mutation LoginUser($input: LoginInput!) {
          login(input: $input) {
            accessToken
            user { id email role }
          }
        }
        """
        c_login = await run_graphql(
            q_login, {"input": {"email": "client@logistics.by", "password": "ClientPass123!"}}, container, correlation_id="lab7-auth-client"
        )
        a_login = await run_graphql(
            q_login, {"input": {"email": "admin@logistics.by", "password": "AdminPass123!"}}, container, correlation_id="lab7-auth-admin"
        )
        co_login = await run_graphql(
            q_login, {"input": {"email": "courier1@logistics.by", "password": "CourierPass123!"}}, container, correlation_id="lab7-auth-courier"
        )

        client_token = c_login["data"]["login"]["accessToken"]
        admin_token = a_login["data"]["login"]["accessToken"]
        courier_token = co_login["data"]["login"]["accessToken"]
        client_user = c_login["data"]["login"]["user"]

        # 1. Timeout & Retry Demonstration
        print("\n[1/5] Проверка Timeout и bounded Retry в gRPC (восстановление после 2 сбоев + контроль DEADLINE_EXCEEDED)...")
        flaky_port = _free_port()
        flaky_srv = _FlakyTariffServicer(fail_times=2)
        srv1 = grpc.server(futures.ThreadPoolExecutor(max_workers=2))
        tariff_service_pb2_grpc.add_TariffServiceServicer_to_server(flaky_srv, srv1)
        srv1.add_insecure_port(f"127.0.0.1:{flaky_port}")
        srv1.start()
        try:
            flaky_client = TariffClient(
                target=f"127.0.0.1:{flaky_port}",
                timeout=1.5,
                max_attempts=3,
                cache=RedisCacheService(enabled=False),
            )
            with correlation_scope(correlation_id="lab7-retry-demo", service="gateway_bff", stage="resilience.retry"):
                recovered = flaky_client.list_active_tariffs()
            retry_logs = get_recent_logs(correlation_id="lab7-retry-demo")
        finally:
            srv1.stop(grace=0.2)

        slow_port = _free_port()
        slow_srv = _FlakyTariffServicer(delay_sec=0.4)
        srv2 = grpc.server(futures.ThreadPoolExecutor(max_workers=2))
        tariff_service_pb2_grpc.add_TariffServiceServicer_to_server(slow_srv, srv2)
        srv2.add_insecure_port(f"127.0.0.1:{slow_port}")
        srv2.start()
        timeout_err_msg = ""
        try:
            slow_client = TariffClient(
                target=f"127.0.0.1:{slow_port}",
                timeout=0.12,
                max_attempts=2,
                cache=RedisCacheService(enabled=False),
            )
            with correlation_scope(correlation_id="lab7-timeout-demo", service="gateway_bff", stage="resilience.timeout"):
                try:
                    slow_client.list_active_tariffs()
                except UpstreamTimeoutError as exc:
                    timeout_err_msg = str(exc)
        finally:
            srv2.stop(grace=0.2)

        demo_results["scenario1_timeout_and_retry"] = {
            "flaky_attempts_needed": flaky_srv.calls,
            "recovered_tariffs_count": len(recovered),
            "retry_events": [
                {"attempt": l.get("attempt"), "status": l.get("status"), "error_type": l.get("error_type"), "duration_ms": l.get("duration_ms")}
                for l in retry_logs
            ],
            "slow_attempts_bounded": slow_srv.calls,
            "timeout_exception": timeout_err_msg,
        }
        print(f"  ✓ Flaky gRPC восстановился на попытке #{flaky_srv.calls} | Slow gRPC ограничен {slow_srv.calls} попытками -> UpstreamTimeoutError")

        # 2. Redis Cache-Aside (Tariffs & Analytics)
        print("\n[2/5] Проверка кеширования в Redis (TariffCatalog + AnalyticsSummary: MISS -> HIT -> INVALIDATE)...")
        q_tariffs = "query GetTariffs { tariffs { id code name basePrice pricePerKg } }"
        t0 = time.perf_counter()
        r_t1 = await run_graphql(q_tariffs, {}, container, correlation_id="lab7-cache-tariff-1")
        ms_miss = round((time.perf_counter() - t0) * 1000.0, 2)
        metrics_after_miss = cache.get_metrics()

        t1 = time.perf_counter()
        r_t2 = await run_graphql(q_tariffs, {}, container, correlation_id="lab7-cache-tariff-2")
        ms_hit = round((time.perf_counter() - t1) * 1000.0, 2)
        metrics_after_hit = cache.get_metrics()

        q_analytics = """
        query AnalyticsDemo($range: DateRangeInput!) {
          analyticsSummary(range: $range) {
            totalShipments
            deliveredShipments
            totalRevenue
            slaComplianceRate
          }
        }
        """
        v_analytics = {
            "range": {
                "startDate": (datetime.now(timezone.utc) - timedelta(days=30)).isoformat(),
                "endDate": (datetime.now(timezone.utc) + timedelta(days=1)).isoformat(),
            }
        }
        r_a1 = await run_graphql(q_analytics, v_analytics, container, token=admin_token, correlation_id="lab7-cache-analytics-1")
        r_a2 = await run_graphql(q_analytics, v_analytics, container, token=admin_token, correlation_id="lab7-cache-analytics-2")

        demo_results["scenario2_redis_caching"] = {
            "tariffs_query": q_tariffs,
            "tariffs_response": r_t2,
            "tariff_miss_ms": ms_miss,
            "tariff_hit_ms": ms_hit,
            "metrics_after_miss": metrics_after_miss,
            "metrics_after_hit": metrics_after_hit,
            "analytics_query": q_analytics.strip(),
            "analytics_response": r_a2,
            "metrics_with_analytics": cache.get_metrics(),
        }
        print(f"  ✓ Redis Cache: tariffs MISS ({ms_miss} ms) -> HIT ({ms_hit} ms) | Hits={cache.get_metrics()['hits']}, Misses={cache.get_metrics()['misses']}")

        # 3. Graceful Degradation on Tracking when CourierService is down
        print("\n[3/5] Проверка Graceful Degradation (tracking работает при недоступности CourierService)...")
        dead_port = _free_port()
        actor = AuthenticatedUser(
            user_id=uuid.UUID(client_user["id"]),
            email=client_user["email"],
            role=client_user["role"],
            session_id="demo-session",
        )
        degraded_ship_client = ShipmentClient(
            delivery_client=DeliveryClient(),
            courier_client=CourierClient(target=f"127.0.0.1:{dead_port}", timeout=0.2, max_attempts=1),
        )
        with correlation_scope(correlation_id="lab7-degradation-demo", service="gateway_bff", stage="tracking"):
            timeline = degraded_ship_client.get_tracking_timeline("PKG-BY-2026-849201", actor=actor)
        degraded_logs = get_recent_logs(correlation_id="lab7-degradation-demo")

        demo_results["scenario3_graceful_degradation"] = {
            "tracking_number": timeline.tracking_number,
            "status": timeline.status,
            "origin_city": timeline.origin_city,
            "dest_city": timeline.dest_city,
            "courier_lat": timeline.courier_lat,
            "courier_lon": timeline.courier_lon,
            "events_count": len(timeline.events),
            "degraded_log": next((l for l in degraded_logs if l.get("status") == "DEGRADED"), {}),
        }
        print(f"  ✓ Tracking по {timeline.tracking_number} вернул {len(timeline.events)} событий при отказе CourierService (status=DEGRADED)")

        # 4. Kafka Error Isolation & Dead Letter Queue (DLQ)
        print("\n[4/5] Проверка обработки ошибок Kafka и маршрутизации в DLQ (dlq.events)...")
        dlq_worker = KafkaConsumerWorker(
            group_id="lab7-demo-dlq-worker",
            handlers={"route.built": DeliveryKafkaHandlers().on_route_built},
            max_handler_retries=1,
            service_name="delivery_service",
        )
        with correlation_scope(correlation_id="lab7-kafka-dlq-demo", service="delivery_service", stage="kafka.consume"):
            dlq_worker.process_raw_message("route.built", b"{invalid-json-poison-pill")
            dlq_worker.process_raw_message(
                "route.built",
                json.dumps({"eventId": str(uuid.uuid4()), "eventType": "RouteBuiltEvent", "payload": {"shipmentId": "bad-uuid"}}).encode("utf-8"),
            )

        demo_results["scenario4_kafka_dlq"] = {
            "dlq_topic": TOPIC_DLQ,
            "dlq_records_count": len(dlq_worker.dlq_events),
            "dlq_records": dlq_worker.dlq_events,
        }
        print(f"  ✓ Повреждённые сообщения изолированы и отправлены в Kafka DLQ '{TOPIC_DLQ}' ({len(dlq_worker.dlq_events)} записей)")

        # 5. End-to-End Stabilized Flow + Structured Correlation Logs
        print("\n[5/5] Сквозной сценарий с X-Correlation-ID и проверкой инвалидации кеша...")
        e2e_cid = "lab7-e2e-flow-2026"
        q_create = """
        mutation CreateResilientShipment($input: CreateShipmentInput!) {
          createShipment(input: $input) {
            id
            trackingNumber
            calculatedPrice
            currentStatus
            route { id totalDistanceKm status }
            activeDelivery { id status }
          }
        }
        """
        res_create = await run_graphql(
            q_create,
            {
                "input": {
                    "tariffId": str(TARIFF_STANDARD_ID),
                    "weightKg": 2.0,
                    "dimensions": {"lengthCm": 20.0, "widthCm": 15.0, "heightCm": 10.0},
                    "originCity": "Минск",
                    "originAddress": "ул. Платонова, 39",
                    "destCity": "Гродно",
                    "destAddress": "ул. Ожешко, 22",
                    "recipientName": "Устойчивый Клиент",
                    "recipientPhone": "+375297778899",
                }
            },
            container,
            token=client_token,
            correlation_id=e2e_cid,
        )
        did = res_create["data"]["createShipment"]["activeDelivery"]["id"]
        await run_graphql(
            "mutation($input: AssignCourierInput!) { assignCourier(input: $input) { id status } }",
            {"input": {"deliveryId": did, "courierId": str(COURIER_1_ID)}},
            container,
            token=admin_token,
            correlation_id=e2e_cid,
        )
        res_complete = await run_graphql(
            "mutation($input: VerifyDeliveryCodeInput!) { verifyAndCompleteDelivery(input: $input) { id status actualDeliveredAt } }",
            {"input": {"deliveryId": did, "plainOtpCode": "123456"}},
            container,
            token=courier_token,
            correlation_id=e2e_cid,
        )
        time.sleep(0.5)
        trace_logs = get_recent_logs(correlation_id=e2e_cid, limit=40)

        demo_results["scenario5_e2e_logging_and_invalidation"] = {
            "correlation_id": e2e_cid,
            "create_query": q_create.strip(),
            "create_response": res_create,
            "complete_response": res_complete,
            "final_cache_metrics": cache.get_metrics(),
            "services_traced": sorted({l.get("service") for l in trace_logs if l.get("service")}),
            "trace_logs": trace_logs,
        }
        print(f"  ✓ Сквозная трассировка ({e2e_cid}): {len(trace_logs)} лог-записей по сервисам {demo_results['scenario5_e2e_logging_and_invalidation']['services_traced']}")
        print(f"  ✓ Итоговые метрики Redis-кеша: {cache.get_metrics()}")

        out_path = os.path.join(BASE_DIR, "scripts", "lab7_query_results.json")
        with open(out_path, "w", encoding="utf-8") as f:
            json.dump(demo_results, f, ensure_ascii=False, indent=2, default=decimal_default)
        print(f"\n[✓] Результаты демонстрации ЛР7 сохранены в: {out_path}")
        print("================================================================================")

    finally:
        stop_cluster()


if __name__ == "__main__":
    asyncio.run(main())
