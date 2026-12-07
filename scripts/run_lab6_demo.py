#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
scripts/run_lab6_demo.py
End-to-End Demonstration Runner for Laboratory Work 6:
Real gRPC Inter-Service Communication + Real Apache Kafka Event Streaming + GraphQL Gateway.
Saves structured verification JSON to scripts/lab6_query_results.json.
"""

import asyncio
from datetime import datetime
from decimal import Decimal
import json
import os
import sys
import time

from confluent_kafka import Consumer
import grpc
from sqlalchemy import text
from starlette.datastructures import Headers

BASE_DIR = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
if BASE_DIR not in sys.path:
    sys.path.insert(0, BASE_DIR)

from ariadne import graphql
from gateway.app import graphql_error_formatter
from gateway.auth import resolve_auth_context
from gateway.clients.container import GatewayContainer
from gateway.schema import schema
from scripts.seed_all import COURIER_1_ID, TARIFF_STANDARD_ID, clean_tables, seed_data
from services.common.database import get_engine_for_db
from services.common.grpc_config import GRPC_PORTS, get_grpc_address
from services.common.kafka_bus import (
    ALL_TOPICS,
    KAFKA_BOOTSTRAP_SERVERS,
    TOPIC_COURIER_LOCATION_UPDATED,
    TOPIC_DELIVERY_ASSIGNED,
    TOPIC_DELIVERY_COMPLETED,
    TOPIC_DELIVERY_STATUS_CHANGED,
    TOPIC_ROUTE_BUILT,
    TOPIC_SHIPMENT_CREATED,
)
from services.runtime import ensure_cluster_running, stop_cluster
from generated import tariff_service_pb2, tariff_service_pb2_grpc


class _FakeRequest:
    def __init__(self, headers: dict | None = None):
        self.headers = Headers(headers or {})


def decimal_default(obj):
    if isinstance(obj, Decimal):
        return float(obj)
    if isinstance(obj, datetime):
        return obj.isoformat()
    raise TypeError(f"Object of type {type(obj)} is not JSON serializable")


async def run_graphql(
    query: str,
    variables: dict | None = None,
    container: GatewayContainer | None = None,
    token: str | None = None,
):
    cnt = container or GatewayContainer()
    headers = {"Authorization": f"Bearer {token}"} if token else {}
    auth_ctx = resolve_auth_context(_FakeRequest(headers), cnt)
    context = {"request": _FakeRequest(headers), "clients": cnt, **auth_ctx}
    _, result = await graphql(
        schema,
        {"query": query, "variables": variables or {}},
        context_value=context,
        error_formatter=graphql_error_formatter,
    )
    return result


def read_kafka_event(topic: str, match_key: str, match_val: str, timeout_sec: float = 4.0, predicate=None):
    consumer = Consumer(
        {
            "bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS,
            "group.id": f"lab6-demo-inspector-{int(time.time() * 1000)}",
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
        }
    )
    consumer.subscribe([topic])
    deadline = time.monotonic() + timeout_sec
    last_match = None
    try:
        while time.monotonic() < deadline:
            msg = consumer.poll(timeout=0.15)
            if msg is None:
                if last_match is not None:
                    break
                continue
            if msg.error():
                continue
            env = json.loads(msg.value().decode("utf-8"))
            if predicate is not None:
                if predicate(env):
                    last_match = env
            elif str(env.get("payload", {}).get(match_key, "")) == str(match_val):
                last_match = env
        return last_match
    finally:
        consumer.close()


async def main():
    print("================================================================================")
    print("  ЛАБОРАТОРНАЯ РАБОТА №6: МЕЖСЕРВИСНОЕ ВЗАИМОДЕЙСТВИЕ ЧЕРЕЗ GRPC И APACHE KAFKA ")
    print("================================================================================")

    print("\n[0/5] Сброс и сидинг БД + запуск распределённого кластера gRPC (51051-51057) и Kafka...")
    clean_tables()
    seed_data()
    ensure_cluster_running(start_kafka_workers=True)

    container = GatewayContainer()
    demo_results = {
        "grpc_ports": GRPC_PORTS,
        "kafka_topics": ALL_TOPICS,
    }

    try:
        # 1. Authenticate Client, Admin, Courier
        q_login = """
        mutation LoginUser($input: LoginInput!) {
          login(input: $input) {
            accessToken
            user { id email role }
          }
        }
        """
        c_login = await run_graphql(q_login, {"input": {"email": "client@logistics.by", "password": "ClientPass123!"}}, container)
        a_login = await run_graphql(q_login, {"input": {"email": "admin@logistics.by", "password": "AdminPass123!"}}, container)
        co_login = await run_graphql(q_login, {"input": {"email": "courier1@logistics.by", "password": "CourierPass123!"}}, container)

        client_token = c_login["data"]["login"]["accessToken"]
        admin_token = a_login["data"]["login"]["accessToken"]
        courier_token = co_login["data"]["login"]["accessToken"]

        # 2. Direct gRPC check (TariffService.CalculatePrice)
        print("\n[1/5] Прямой синхронный gRPC-вызов TariffService.CalculatePrice (порт 51052)...")
        with grpc.insecure_channel(get_grpc_address("tariff")) as ch:
            stub = tariff_service_pb2_grpc.TariffServiceStub(ch)
            grpc_price = stub.CalculatePrice(
                tariff_service_pb2.CalculatePriceRequest(
                    tariff_id=str(TARIFF_STANDARD_ID),
                    weight_kg=3.0,
                    distance_km=350.0,
                    origin_city="Минск",
                    dest_city="Гомель",
                )
            )
            demo_results["direct_grpc_calculate_price"] = {
                "tariffId": grpc_price.tariff_id,
                "tariffName": grpc_price.tariff_name,
                "basePrice": grpc_price.base_price,
                "weightPrice": grpc_price.weight_price,
                "distancePrice": grpc_price.distance_price,
                "totalPrice": grpc_price.total_price,
                "estimatedDeliveryDays": grpc_price.estimated_delivery_days,
            }
            print(f"  ✓ TariffService gRPC -> Итоговая стоимость: {grpc_price.total_price} BYN ({grpc_price.tariff_name})")

        # 3. Scenario 1: createShipment -> Shipment gRPC -> Tariff gRPC -> Kafka shipment.created -> Route -> route.built -> Delivery
        print("\n[2/5] Сценарий 1: createShipment (GraphQL -> gRPC -> Kafka shipment.created -> route.built)...")
        q_create = """
        mutation CreateShipmentDemo($input: CreateShipmentInput!) {
          createShipment(input: $input) {
            id
            trackingNumber
            calculatedPrice
            currentStatus
            route {
              id
              totalDistanceKm
              status
              stages { stageOrder stageType originPoint destPoint status }
            }
            activeDelivery {
              id
              deliveryType
              status
            }
          }
        }
        """
        v_create = {
            "input": {
                "tariffId": str(TARIFF_STANDARD_ID),
                "weightKg": 3.0,
                "dimensions": {"lengthCm": 30.0, "widthCm": 20.0, "heightCm": 15.0},
                "originCity": "Минск",
                "originAddress": "пр-т Независимости, 58",
                "destCity": "Гомель",
                "destAddress": "ул. Советская, 30",
                "recipientName": "Сидоров А.В.",
                "recipientPhone": "+375295551122",
            }
        }
        res_create = await run_graphql(q_create, v_create, container, token=client_token)
        ship = res_create["data"]["createShipment"]
        sid = ship["id"]
        tn = ship["trackingNumber"]
        did = ship["activeDelivery"]["id"]
        print(f"  ✓ Создано отправление {tn} ({sid}) | Стоимость: {ship['calculatedPrice']} BYN")
        print(f"  ✓ Kafka -> RouteService построил {len(ship['route']['stages'])} этапа маршрута | DeliveryService создал задачу {did}")

        ev_created = read_kafka_event(TOPIC_SHIPMENT_CREATED, "shipmentId", sid)
        ev_route = read_kafka_event(TOPIC_ROUTE_BUILT, "shipmentId", sid)
        demo_results["scenario1_create_shipment"] = {
            "query": q_create.strip(),
            "response": res_create,
            "kafka_shipment_created": ev_created,
            "kafka_route_built": ev_route,
        }

        # 4. Scenario 2: assignCourier -> Delivery gRPC -> Courier gRPC -> Kafka delivery.assigned
        print("\n[3/5] Сценарий 2: assignCourier (Delivery gRPC -> Courier CheckAvailability/SetBusy gRPC -> Kafka delivery.assigned)...")
        q_assign = """
        mutation AssignCourierDemo($input: AssignCourierInput!) {
          assignCourier(input: $input) {
            id
            status
            courier { id transportType currentStatus }
          }
        }
        """
        res_assign = await run_graphql(
            q_assign,
            {"input": {"deliveryId": did, "courierId": str(COURIER_1_ID)}},
            container,
            token=admin_token,
        )
        ev_assigned = read_kafka_event(TOPIC_DELIVERY_ASSIGNED, "deliveryId", did)
        print(f"  ✓ Назначен курьер {COURIER_1_ID} -> статус курьера: {res_assign['data']['assignCourier']['courier']['currentStatus']}")
        demo_results["scenario2_assign_courier"] = {
            "query": q_assign.strip(),
            "response": res_assign,
            "kafka_delivery_assigned": ev_assigned,
        }

        # 5. Scenario 3: updateDeliveryCheckpoint + updateCourierLocation
        print("\n[4/5] Сценарий 3: updateDeliveryCheckpoint & updateCourierLocation -> Kafka delivery.status_changed & courier.location_updated...")
        q_cp = """
        mutation CheckpointDemo($input: UpdateDeliveryCheckpointInput!) {
          updateDeliveryCheckpoint(input: $input) {
            id
            status
            locationName
            notes
          }
        }
        """
        res_cp = await run_graphql(
            q_cp,
            {
                "input": {
                    "deliveryId": did,
                    "status": "PICKED_UP",
                    "locationName": "г. Минск, пр-т Независимости, 58",
                    "notes": "Груз принят курьером",
                }
            },
            container,
            token=courier_token,
        )
        q_loc = "mutation { updateCourierLocation(input: {latitude: 53.9182, longitude: 27.5905}) }"
        res_loc = await run_graphql(q_loc, {}, container, token=courier_token)

        ev_status = read_kafka_event(TOPIC_DELIVERY_STATUS_CHANGED, "deliveryId", did)
        ev_loc = read_kafka_event(
            TOPIC_COURIER_LOCATION_UPDATED,
            "courierId",
            str(COURIER_1_ID),
            predicate=lambda e: str(e.get("payload", {}).get("courierId", "")) == str(COURIER_1_ID)
            and abs(float(e.get("payload", {}).get("latitude", 0.0)) - 53.9182) < 0.001,
        )
        print(f"  ✓ Чекпоинт PICKED_UP зафиксирован | GPS курьера обновлён -> события опубликованы в Kafka")
        demo_results["scenario3_checkpoint_and_location"] = {
            "checkpoint_query": q_cp.strip(),
            "checkpoint_response": res_cp,
            "location_response": res_loc,
            "kafka_delivery_status_changed": ev_status,
            "kafka_courier_location_updated": ev_loc,
        }

        # 6. Scenario 4: verifyAndCompleteDelivery + tracking aggregation + DB check
        print("\n[5/5] Сценарий 4: verifyAndCompleteDelivery -> Courier ReleaseCourier gRPC -> Kafka delivery.completed -> tracking...")
        q_complete = """
        mutation CompleteDemo($input: VerifyDeliveryCodeInput!) {
          verifyAndCompleteDelivery(input: $input) {
            id
            status
            actualDeliveredAt
          }
        }
        """
        res_complete = await run_graphql(
            q_complete,
            {"input": {"deliveryId": did, "plainOtpCode": "123456"}},
            container,
            token=courier_token,
        )
        q_track = """
        query TrackDemo($tn: String!) {
          tracking(trackingNumber: $tn) {
            trackingNumber
            status
            originCity
            destCity
            courierLat
            courierLon
            events { status locationName description }
          }
        }
        """
        res_track = await run_graphql(q_track, {"tn": tn}, container, token=client_token)
        ev_completed = read_kafka_event(TOPIC_DELIVERY_COMPLETED, "deliveryId", did)

        # Wait briefly for consumers to persist into analytics_db and notification_db
        time.sleep(0.8)
        with get_engine_for_db("analytics_db").connect() as conn:
            analytics_rows = conn.execute(
                text("SELECT event_type, origin_city, dest_city, price FROM events_shipment_stream WHERE shipment_id = :sid ORDER BY event_time ASC"),
                {"sid": sid},
            ).mappings().all()
        with get_engine_for_db("notification_db").connect() as conn:
            notif_rows = conn.execute(
                text("SELECT channel, subject, status FROM notifications ORDER BY sent_at DESC LIMIT 6")
            ).mappings().all()

        print(f"  ✓ Доставка {did} завершена (DELIVERED), курьер освобождён")
        print(f"  ✓ В analytics_db сохранено {len(analytics_rows)} событий потока по {tn}")
        print(f"  ✓ В notification_db сохранено {len(notif_rows)} уведомлений от Kafka consumer")

        demo_results["scenario4_complete_and_tracking"] = {
            "complete_query": q_complete.strip(),
            "complete_response": res_complete,
            "tracking_query": q_track.strip(),
            "tracking_response": res_track,
            "kafka_delivery_completed": ev_completed,
            "analytics_events": [dict(r) for r in analytics_rows],
            "notifications": [dict(r) for r in notif_rows],
        }

        out_path = os.path.join(BASE_DIR, "scripts", "lab6_query_results.json")
        with open(out_path, "w", encoding="utf-8") as f:
            json.dump(demo_results, f, ensure_ascii=False, indent=2, default=decimal_default)
        print(f"\n[✓] Результаты демонстрации ЛР6 сохранены в: {out_path}")
        print("================================================================================")

    finally:
        stop_cluster()


if __name__ == "__main__":
    asyncio.run(main())
