# -*- coding: utf-8 -*-
"""
Apache Kafka Event Bus Infrastructure (confluent-kafka) for Lab 7.
Implements:
- Topic provisioning (6 domain topics + `dlq.events` Dead Letter Queue)
- LR2 JSON event envelopes with `correlationId` propagation
- Bounded-retry KafkaEventProducer with structured logging
- Resilient KafkaConsumerWorker with retry, poison-pill isolation, DLQ routing, and structured logging
"""

from datetime import datetime, timezone
from decimal import Decimal
import json
import logging
import os
import threading
import time
from typing import Any, Callable, Dict, List, Optional
import uuid

from confluent_kafka import Consumer, KafkaError, KafkaException, Producer
from confluent_kafka.admin import AdminClient, NewTopic

from services.common.exceptions import ValidationError
from services.common.logging_config import (
    correlation_scope,
    generate_correlation_id,
    get_correlation_id,
    get_distributed_logger,
    log_event,
)

logger = get_distributed_logger("kafka_bus")

KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "127.0.0.1:9092")

# Canonical Kafka topics from LR2 specification + DLQ for Lab 7
TOPIC_SHIPMENT_CREATED = "shipment.created"
TOPIC_ROUTE_BUILT = "route.built"
TOPIC_DELIVERY_ASSIGNED = "delivery.assigned"
TOPIC_DELIVERY_STATUS_CHANGED = "delivery.status_changed"
TOPIC_DELIVERY_COMPLETED = "delivery.completed"
TOPIC_COURIER_LOCATION_UPDATED = "courier.location_updated"
TOPIC_DLQ = "dlq.events"

ALL_TOPICS: List[str] = [
    TOPIC_SHIPMENT_CREATED,
    TOPIC_ROUTE_BUILT,
    TOPIC_DELIVERY_ASSIGNED,
    TOPIC_DELIVERY_STATUS_CHANGED,
    TOPIC_DELIVERY_COMPLETED,
    TOPIC_COURIER_LOCATION_UPDATED,
    TOPIC_DLQ,
]

NON_RETRYABLE_CONSUMER_ERRORS = (ValidationError, ValueError, KeyError, TypeError)


def _json_default(obj: Any) -> Any:
    if isinstance(obj, uuid.UUID):
        return str(obj)
    if isinstance(obj, Decimal):
        return float(obj)
    if isinstance(obj, datetime):
        return obj.isoformat()
    raise TypeError(f"Object of type {type(obj)} is not JSON serializable")


def build_event_envelope(
    event_type: str,
    payload: Dict[str, Any],
    correlation_id: Optional[str] = None,
) -> Dict[str, Any]:
    """Creates LR2-compliant event envelope with eventId, eventType, timestamp, correlationId, payload."""
    cid = correlation_id or get_correlation_id()
    if not cid or cid == "-":
        cid = generate_correlation_id()
    return {
        "eventId": str(uuid.uuid4()),
        "eventType": event_type,
        "timestamp": datetime.now(timezone.utc).isoformat().replace("+00:00", "Z"),
        "correlationId": cid,
        "payload": payload,
    }


def is_kafka_available(bootstrap_servers: Optional[str] = None, timeout: float = 2.0) -> bool:
    servers = bootstrap_servers or KAFKA_BOOTSTRAP_SERVERS
    try:
        admin = AdminClient({"bootstrap.servers": servers, "socket.timeout.ms": int(timeout * 1000)})
        meta = admin.list_topics(timeout=timeout)
        return len(meta.brokers) > 0
    except Exception:
        return False


def ensure_kafka_topics(
    topics: Optional[List[str]] = None,
    bootstrap_servers: Optional[str] = None,
) -> None:
    """Idempotently creates all required Kafka topics (including dlq.events) on the broker."""
    servers = bootstrap_servers or KAFKA_BOOTSTRAP_SERVERS
    target_topics = topics or ALL_TOPICS
    admin = AdminClient({"bootstrap.servers": servers})
    existing = set(admin.list_topics(timeout=5.0).topics.keys())
    missing = [
        NewTopic(t, num_partitions=1, replication_factor=1)
        for t in target_topics
        if t not in existing
    ]
    if missing:
        futures = admin.create_topics(missing)
        for topic_name, fut in futures.items():
            try:
                fut.result(timeout=5.0)
            except Exception as exc:
                if "TOPIC_ALREADY_EXISTS" not in str(exc):
                    log_event(
                        logger,
                        logging.WARNING,
                        f"Kafka topic creation warning for {topic_name}: {exc}",
                        service="kafka_bus",
                        stage="kafka.admin",
                        event="kafka.admin",
                        topic=topic_name,
                        status="WARNING",
                        error_type=type(exc).__name__,
                        error_message=str(exc),
                    )


class KafkaEventProducer:
    """Thread-safe Kafka producer publishing LR2 JSON envelopes with bounded retries and logging."""

    def __init__(self, bootstrap_servers: Optional[str] = None) -> None:
        self._bootstrap_servers = bootstrap_servers or KAFKA_BOOTSTRAP_SERVERS
        self._lock = threading.Lock()
        self._producer: Optional[Producer] = None
        self.published_events: List[Dict[str, Any]] = []
        self.failed_events: List[Dict[str, Any]] = []

    def _get_producer(self) -> Producer:
        if self._producer is None:
            self._producer = Producer(
                {
                    "bootstrap.servers": self._bootstrap_servers,
                    "acks": "all",
                    "retries": 3,
                    "socket.timeout.ms": 3000,
                    "message.timeout.ms": 5000,
                }
            )
        return self._producer

    def publish(
        self,
        topic: str,
        event_type: str,
        payload: Dict[str, Any],
        key: Optional[str] = None,
        flush_timeout: float = 5.0,
        max_attempts: int = 3,
        service_name: str = "kafka_producer",
    ) -> Dict[str, Any]:
        eff_attempts = max(1, min(int(max_attempts), 5))
        envelope = build_event_envelope(event_type, payload)
        raw_value = json.dumps(envelope, ensure_ascii=False, default=_json_default).encode("utf-8")
        raw_key = str(key).encode("utf-8") if key is not None else None

        last_err: Optional[Exception] = None
        for attempt in range(1, eff_attempts + 1):
            start_ts = time.perf_counter()
            delivery_errors: List[str] = []

            def _on_delivery(err, msg):
                if err is not None:
                    delivery_errors.append(str(err))

            try:
                with self._lock:
                    producer = self._get_producer()
                    producer.produce(
                        topic=topic,
                        key=raw_key,
                        value=raw_value,
                        callback=_on_delivery,
                    )
                    remaining = producer.flush(timeout=flush_timeout)
                    if remaining > 0:
                        raise RuntimeError(
                            f"Kafka flush timed out for topic '{topic}' ({remaining} messages unsent)"
                        )
                    if delivery_errors:
                        raise RuntimeError(f"Kafka delivery failed for topic '{topic}': {delivery_errors[0]}")
                    self.published_events.append({"topic": topic, "key": key, "envelope": envelope})

                elapsed_ms = (time.perf_counter() - start_ts) * 1000.0
                log_event(
                    logger,
                    logging.INFO,
                    f"Kafka published {event_type} to '{topic}'",
                    service=service_name,
                    stage="kafka.produce",
                    event="kafka.produce",
                    target_service="kafka",
                    topic=topic,
                    attempt=attempt,
                    duration_ms=elapsed_ms,
                    status="OK",
                )
                return envelope
            except (KafkaException, RuntimeError, OSError) as exc:
                elapsed_ms = (time.perf_counter() - start_ts) * 1000.0
                last_err = exc
                if attempt < eff_attempts:
                    delay = min(0.5, 0.08 * (2 ** (attempt - 1)))
                    log_event(
                        logger,
                        logging.WARNING,
                        f"Kafka publish error on '{topic}' (attempt {attempt}/{eff_attempts}), retrying: {exc}",
                        service=service_name,
                        stage="kafka.produce",
                        event="kafka.retry",
                        target_service="kafka",
                        topic=topic,
                        attempt=attempt,
                        duration_ms=elapsed_ms,
                        status="RETRY",
                        error_type=type(exc).__name__,
                        error_message=str(exc),
                    )
                    time.sleep(delay)
                    continue

                log_event(
                    logger,
                    logging.ERROR,
                    f"Kafka publish failed on '{topic}' after {eff_attempts} attempts: {exc}",
                    service=service_name,
                    stage="kafka.produce",
                    event="kafka.error",
                    target_service="kafka",
                    topic=topic,
                    attempt=attempt,
                    duration_ms=elapsed_ms,
                    status="ERROR",
                    error_type=type(exc).__name__,
                    error_message=str(exc),
                )

        self.failed_events.append({"topic": topic, "event_type": event_type, "error": str(last_err)})
        assert last_err is not None
        raise last_err

    def close(self) -> None:
        with self._lock:
            if self._producer is not None:
                try:
                    self._producer.flush(timeout=2.0)
                except Exception:
                    pass
                self._producer = None


_shared_producer: Optional[KafkaEventProducer] = None
_producer_lock = threading.Lock()


def get_shared_producer() -> KafkaEventProducer:
    global _shared_producer
    with _producer_lock:
        if _shared_producer is None:
            _shared_producer = KafkaEventProducer()
        return _shared_producer


class KafkaConsumerWorker:
    """
    Resilient background Kafka consumer worker:
    - Propagates correlationId into logging ContextVars
    - Retries transient handler errors with bounded backoff
    - Isolates malformed/poison-pill messages and routes failed messages to Dead Letter Queue (dlq.events)
    """

    def __init__(
        self,
        group_id: str,
        handlers: Dict[str, Callable[[Dict[str, Any]], None]],
        bootstrap_servers: Optional[str] = None,
        auto_offset_reset: str = "latest",
        max_handler_retries: int = 2,
        dlq_topic: str = TOPIC_DLQ,
        dlq_producer: Optional[KafkaEventProducer] = None,
        service_name: Optional[str] = None,
    ) -> None:
        self._group_id = group_id
        self._service_name = service_name or group_id
        self._handlers = handlers
        self._bootstrap_servers = bootstrap_servers or KAFKA_BOOTSTRAP_SERVERS
        self._auto_offset_reset = auto_offset_reset
        self._max_handler_retries = max(0, min(int(max_handler_retries), 4))
        self._dlq_topic = dlq_topic
        self._dlq_producer = dlq_producer
        self._stop_event = threading.Event()
        self._ready_event = threading.Event()
        self._thread: Optional[threading.Thread] = None
        self.processed_events: List[Dict[str, Any]] = []
        self.dlq_events: List[Dict[str, Any]] = []
        self.errors: List[str] = []

    def _get_dlq_producer(self) -> KafkaEventProducer:
        return self._dlq_producer or get_shared_producer()

    def _send_to_dlq(
        self,
        source_topic: str,
        raw_payload: Any,
        error: Exception,
        attempts: int,
    ) -> None:
        dlq_record = {
            "sourceTopic": source_topic,
            "consumerGroup": self._group_id,
            "errorType": type(error).__name__,
            "errorMessage": str(error),
            "attempts": attempts,
            "failedAt": datetime.now(timezone.utc).isoformat().replace("+00:00", "Z"),
            "originalPayload": raw_payload,
        }
        self.dlq_events.append(dlq_record)
        self.errors.append(f"{source_topic} -> {self._dlq_topic}: {type(error).__name__}: {error}")

        log_event(
            logger,
            logging.ERROR,
            f"Kafka message routed to DLQ '{self._dlq_topic}' from '{source_topic}': {error}",
            service=self._service_name,
            stage="kafka.consume.dlq",
            event="kafka.dlq",
            topic=source_topic,
            dlq_topic=self._dlq_topic,
            attempt=attempts,
            status="DLQ",
            error_type=type(error).__name__,
            error_message=str(error),
        )
        try:
            if is_kafka_available(self._bootstrap_servers, timeout=0.5):
                self._get_dlq_producer().publish(
                    topic=self._dlq_topic,
                    event_type="DeadLetterEvent",
                    payload=dlq_record,
                    key=source_topic,
                    flush_timeout=2.0,
                    max_attempts=1,
                    service_name=self._service_name,
                )
        except Exception as dlq_exc:
            log_event(
                logger,
                logging.ERROR,
                f"Failed to publish DLQ record to '{self._dlq_topic}': {dlq_exc}",
                service=self._service_name,
                stage="kafka.consume.dlq",
                event="kafka.error",
                topic=self._dlq_topic,
                status="ERROR",
                error_type=type(dlq_exc).__name__,
                error_message=str(dlq_exc),
            )

    def process_raw_message(self, topic: str, raw_bytes: bytes) -> bool:
        """
        Decodes and processes a single Kafka message payload with bounded retries and DLQ fallback.
        Returns True if processed cleanly, False if routed to DLQ.
        """
        try:
            decoded_text = raw_bytes.decode("utf-8") if isinstance(raw_bytes, (bytes, bytearray)) else str(raw_bytes)
            envelope = json.loads(decoded_text)
            if not isinstance(envelope, dict):
                raise ValidationError("Kafka message envelope must be a JSON object")
        except Exception as decode_exc:
            raw_repr = raw_bytes.decode("utf-8", errors="replace") if isinstance(raw_bytes, (bytes, bytearray)) else str(raw_bytes)
            with correlation_scope(service=self._service_name, stage=f"kafka.consume.{topic}"):
                self._send_to_dlq(topic, raw_repr, decode_exc, attempts=1)
            return False

        cid = envelope.get("correlationId") or generate_correlation_id("kfk")
        handler = self._handlers.get(topic)
        if handler is None:
            return True

        max_attempts = 1 + self._max_handler_retries
        with correlation_scope(correlation_id=str(cid), service=self._service_name, stage=f"kafka.consume.{topic}"):
            for attempt in range(1, max_attempts + 1):
                start_ts = time.perf_counter()
                try:
                    handler(envelope)
                    elapsed_ms = (time.perf_counter() - start_ts) * 1000.0
                    self.processed_events.append({"topic": topic, "envelope": envelope})
                    log_event(
                        logger,
                        logging.INFO,
                        f"Kafka consumed {envelope.get('eventType', 'event')} from '{topic}'",
                        service=self._service_name,
                        stage=f"kafka.consume.{topic}",
                        event="kafka.consume",
                        topic=topic,
                        attempt=attempt,
                        duration_ms=elapsed_ms,
                        status="OK",
                    )
                    return True
                except NON_RETRYABLE_CONSUMER_ERRORS as val_exc:
                    elapsed_ms = (time.perf_counter() - start_ts) * 1000.0
                    log_event(
                        logger,
                        logging.ERROR,
                        f"Non-retryable Kafka message error on '{topic}': {val_exc}",
                        service=self._service_name,
                        stage=f"kafka.consume.{topic}",
                        event="kafka.error",
                        topic=topic,
                        attempt=attempt,
                        duration_ms=elapsed_ms,
                        status="ERROR",
                        error_type=type(val_exc).__name__,
                        error_message=str(val_exc),
                    )
                    self._send_to_dlq(topic, envelope, val_exc, attempts=attempt)
                    return False
                except Exception as exc:
                    elapsed_ms = (time.perf_counter() - start_ts) * 1000.0
                    if attempt < max_attempts:
                        delay = min(0.3, 0.05 * attempt)
                        log_event(
                            logger,
                            logging.WARNING,
                            f"Transient Kafka handler error on '{topic}' (attempt {attempt}/{max_attempts}), retrying: {exc}",
                            service=self._service_name,
                            stage=f"kafka.consume.{topic}",
                            event="kafka.retry",
                            topic=topic,
                            attempt=attempt,
                            duration_ms=elapsed_ms,
                            status="RETRY",
                            error_type=type(exc).__name__,
                            error_message=str(exc),
                        )
                        time.sleep(delay)
                        continue
                    self._send_to_dlq(topic, envelope, exc, attempts=attempt)
                    return False
        return False

    def start(self, wait_assigned_timeout: float = 8.0) -> None:
        if self._thread is not None and self._thread.is_alive():
            return
        self._stop_event.clear()
        self._ready_event.clear()
        self._thread = threading.Thread(target=self._run, name=f"kafka-{self._group_id}", daemon=True)
        self._thread.start()
        self._ready_event.wait(timeout=wait_assigned_timeout)

    def _run(self) -> None:
        consumer = Consumer(
            {
                "bootstrap.servers": self._bootstrap_servers,
                "group.id": self._group_id,
                "auto.offset.reset": self._auto_offset_reset,
                "enable.auto.commit": True,
                "session.timeout.ms": 10000,
            }
        )

        def _on_assign(c, partitions):
            self._ready_event.set()

        topics = list(self._handlers.keys())
        consumer.subscribe(topics, on_assign=_on_assign)

        start_ts = time.monotonic()
        try:
            while not self._stop_event.is_set():
                if not self._ready_event.is_set() and (time.monotonic() - start_ts) > 3.0:
                    self._ready_event.set()
                msg = consumer.poll(timeout=0.15)
                if msg is None:
                    continue
                if msg.error():
                    if msg.error().code() != KafkaError._PARTITION_EOF:
                        self.errors.append(str(msg.error()))
                        log_event(
                            logger,
                            logging.WARNING,
                            f"Kafka poll error in {self._group_id}: {msg.error()}",
                            service=self._service_name,
                            stage="kafka.poll",
                            event="kafka.error",
                            status="ERROR",
                            error_type="KafkaError",
                            error_message=str(msg.error()),
                        )
                    continue

                self.process_raw_message(msg.topic(), msg.value() or b"")
        finally:
            consumer.close()

    def stop(self, timeout: float = 5.0) -> None:
        self._stop_event.set()
        if self._thread is not None and self._thread.is_alive():
            self._thread.join(timeout=timeout)
        self._thread = None
