# -*- coding: utf-8 -*-
"""
Global root test fixtures for all test packages.
Ensures Auth Service REST API (8001), Kafka topics, gRPC servers (51051-51057),
and Kafka consumer workers are running for the test session.
"""

import os
import subprocess
import sys
import time
import pytest

from services.common.grpc_config import is_port_open
from services.runtime import ensure_cluster_running, stop_cluster
from tests.test_graphql_e2e.conftest import (
    graphql_client,
    GraphQLExecutor,
    KNOWN_TRACKING_NUMBER,
    KNOWN_CLIENT_ID,
    KNOWN_TARIFF_ID,
    KNOWN_COURIER_ID,
    KNOWN_DELIVERY_ID,
    KNOWN_ROUTE_ID,
    KNOWN_SHIPMENT_ID,
    NON_EXISTENT_TRACKING,
    NON_EXISTENT_UUID,
)


@pytest.fixture(scope="session", autouse=True)
def distributed_microservices_cluster():
    """Starts Auth Service (if needed), gRPC servers, and Kafka consumer workers for the test session."""
    auth_proc = None
    if not is_port_open("127.0.0.1", 8001):
        root_dir = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
        auth_proc = subprocess.Popen(
            [
                sys.executable,
                "-m",
                "uvicorn",
                "services.auth_service.app:app",
                "--host",
                "127.0.0.1",
                "--port",
                "8001",
                "--log-level",
                "warning",
            ],
            cwd=root_dir,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        deadline = time.monotonic() + 8.0
        while time.monotonic() < deadline and not is_port_open("127.0.0.1", 8001):
            time.sleep(0.05)

    runtime = ensure_cluster_running(start_kafka_workers=True)
    try:
        yield runtime
    finally:
        stop_cluster()
        if auth_proc is not None:
            auth_proc.terminate()
            try:
                auth_proc.wait(timeout=3.0)
            except subprocess.TimeoutExpired:
                auth_proc.kill()


__all__ = [
    "distributed_microservices_cluster",
    "graphql_client",
    "GraphQLExecutor",
    "KNOWN_TRACKING_NUMBER",
    "KNOWN_CLIENT_ID",
    "KNOWN_TARIFF_ID",
    "KNOWN_COURIER_ID",
    "KNOWN_DELIVERY_ID",
    "KNOWN_ROUTE_ID",
    "KNOWN_SHIPMENT_ID",
    "NON_EXISTENT_TRACKING",
    "NON_EXISTENT_UUID",
]
