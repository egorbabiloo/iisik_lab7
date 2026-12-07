#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
scripts/run_microservices.py
Standalone launcher for all 7 gRPC microservice servers (ports 50051-50057)
and all 4 Kafka consumer workers (Route, Delivery, Analytics, Notification).
"""

import logging
import os
import signal
import sys
import time

BASE_DIR = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
if BASE_DIR not in sys.path:
    sys.path.insert(0, BASE_DIR)

from services.common.grpc_config import GRPC_PORTS
from services.common.kafka_bus import ALL_TOPICS, ensure_kafka_topics, is_kafka_available
from services.runtime import ensure_cluster_running, stop_cluster

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
)
logger = logging.getLogger("microservices_runner")


def main():
    logger.info("Starting Parcel Delivery gRPC Microservices & Kafka Consumers...")
    if is_kafka_available():
        ensure_kafka_topics(ALL_TOPICS)
        logger.info("Kafka topics verified: %s", ", ".join(ALL_TOPICS))
    else:
        logger.warning("Kafka broker not reachable at startup!")

    ensure_cluster_running(start_kafka_workers=True)
    for name, port in GRPC_PORTS.items():
        logger.info("  -> %s gRPC active on port %d", name, port)

    stop_flag = False

    def _handle_sig(signum, frame):
        nonlocal stop_flag
        stop_flag = True

    signal.signal(signal.SIGINT, _handle_sig)
    signal.signal(signal.SIGTERM, _handle_sig)

    try:
        while not stop_flag:
            time.sleep(0.5)
    finally:
        logger.info("Shutting down microservices cluster...")
        stop_cluster()


if __name__ == "__main__":
    main()
