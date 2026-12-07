# -*- coding: utf-8 -*-
"""
Distributed Microservices Runtime Manager for Lab 6.
Starts gRPC servers for all 7 domain services (ports 50051-50057) and Kafka consumer workers
for RouteService, DeliveryService, AnalyticsService, and NotificationService.
Automatically skips ports already bound by external standalone service processes.
"""

import logging
import os
import threading
import time
from typing import Dict, List, Optional

import grpc

from services.analytics_service.grpc_server import (
    create_kafka_worker as create_analytics_kafka_worker,
    create_server as create_analytics_server,
)
from services.common.grpc_config import GRPC_PORTS, is_port_open
from services.common.kafka_bus import ensure_kafka_topics, is_kafka_available
from services.courier_service.grpc_server import create_server as create_courier_server
from services.delivery_service.grpc_server import (
    create_kafka_worker as create_delivery_kafka_worker,
    create_server as create_delivery_server,
)
from services.notification_service.kafka_worker import (
    create_kafka_worker as create_notification_kafka_worker,
)
from services.route_service.grpc_server import (
    create_kafka_worker as create_route_kafka_worker,
    create_server as create_route_server,
)
from services.shipment_service.grpc_server import create_server as create_shipment_server
from services.tariff_service.grpc_server import create_server as create_tariff_server
from services.user_service.grpc_server import create_server as create_user_server

logger = logging.getLogger("distributed_runtime")


class DistributedClusterRuntime:
    def __init__(self) -> None:
        self._servers: Dict[str, grpc.Server] = {}
        self._workers: List[object] = []
        self._started = False
        self._lock = threading.Lock()

    def start(self, start_kafka_workers: bool = True) -> None:
        with self._lock:
            if self._started:
                return

            factories = {
                "user": create_user_server,
                "tariff": create_tariff_server,
                "courier": create_courier_server,
                "route": create_route_server,
                "delivery": create_delivery_server,
                "shipment": create_shipment_server,
                "analytics": create_analytics_server,
            }

            host = os.getenv("GRPC_HOST", "127.0.0.1")
            started_any_server = False
            for name, factory in factories.items():
                port = GRPC_PORTS[name]
                if is_port_open(host, port):
                    logger.info("gRPC service '%s' already listening on %s:%s", name, host, port)
                    continue
                srv = factory(port=port)
                srv.start()
                self._servers[name] = srv
                started_any_server = True
                logger.info("Started gRPC server '%s' on 0.0.0.0:%s", name, port)

            if started_any_server:
                # Wait briefly until all bound gRPC ports accept TCP connections
                deadline = time.monotonic() + 5.0
                for name in self._servers:
                    port = GRPC_PORTS[name]
                    while time.monotonic() < deadline and not is_port_open(host, port):
                        time.sleep(0.02)

            if start_kafka_workers and is_kafka_available():
                ensure_kafka_topics()
                # Only start embedded Kafka workers if we also launched the embedded gRPC cluster
                # (avoid double-consuming when standalone `scripts/run_microservices.py` is running)
                if started_any_server:
                    workers = [
                        create_route_kafka_worker(),
                        create_delivery_kafka_worker(),
                        create_analytics_kafka_worker(),
                        create_notification_kafka_worker(),
                    ]
                    for w in workers:
                        w.start()
                        self._workers.append(w)
                    logger.info("Started %d Kafka consumer workers", len(self._workers))

            self._started = True

    def stop(self) -> None:
        with self._lock:
            for w in self._workers:
                try:
                    w.stop()
                except Exception:
                    pass
            self._workers.clear()

            for name, srv in self._servers.items():
                try:
                    srv.stop(grace=1.0)
                except Exception:
                    pass
            self._servers.clear()
            self._started = False


_global_runtime: Optional[DistributedClusterRuntime] = None
_runtime_lock = threading.Lock()


def ensure_cluster_running(start_kafka_workers: bool = True) -> DistributedClusterRuntime:
    global _global_runtime
    with _runtime_lock:
        if _global_runtime is None:
            _global_runtime = DistributedClusterRuntime()
        _global_runtime.start(start_kafka_workers=start_kafka_workers)
        return _global_runtime


def stop_cluster() -> None:
    global _global_runtime
    with _runtime_lock:
        if _global_runtime is not None:
            _global_runtime.stop()
            _global_runtime = None
