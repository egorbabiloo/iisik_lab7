# -*- coding: utf-8 -*-
"""
Kafka Consumer Worker for NotificationService.
Consumes `shipment.created`, `delivery.assigned`, `delivery.status_changed`, `delivery.completed`
and persists notifications into notification_db.
"""

import logging
from typing import Any, Dict, Optional
import uuid

from services.common.exceptions import ValidationError
from services.common.kafka_bus import (
    TOPIC_DELIVERY_ASSIGNED,
    TOPIC_DELIVERY_COMPLETED,
    TOPIC_DELIVERY_STATUS_CHANGED,
    TOPIC_SHIPMENT_CREATED,
    KafkaConsumerWorker,
)
from services.common.logging_config import get_distributed_logger
from services.notification_service.service import NotificationService

logger = get_distributed_logger("notification_service")

DEFAULT_SYSTEM_RECIPIENT = "3fa85f64-5717-4562-b3fc-2c963f66afa6"


class NotificationKafkaHandlers:
    def __init__(self, service: Optional[NotificationService] = None) -> None:
        self._service = service or NotificationService()

    def _safe_uid(self, raw_id: Optional[str]) -> str:
        if not raw_id:
            return DEFAULT_SYSTEM_RECIPIENT
        try:
            uuid.UUID(str(raw_id))
            return str(raw_id)
        except ValueError:
            return DEFAULT_SYSTEM_RECIPIENT

    def _require_payload(self, envelope: Dict[str, Any], required_key: str) -> Dict[str, Any]:
        p = envelope.get("payload")
        if not isinstance(p, dict) or not p.get(required_key):
            raise ValidationError(f"Notification event payload must include '{required_key}'")
        return p

    def on_shipment_created(self, envelope: Dict[str, Any]) -> None:
        p = self._require_payload(envelope, "shipmentId")
        tracking = p.get("trackingNumber", "N/A")
        self._service.record_notification(
            recipient_user_id=self._safe_uid(p.get("clientId")),
            recipient_contact=p.get("recipientPhone") or "+375291234567",
            channel="SMS",
            subject=f"Заказ {tracking} оформлен",
            body=f"Отправление {tracking} ({p.get('originCity')} -> {p.get('destCity')}) зарегистрировано. Стоимость: {p.get('calculatedPrice')} BYN.",
        )

    def on_delivery_assigned(self, envelope: Dict[str, Any]) -> None:
        p = self._require_payload(envelope, "deliveryId")
        self._service.record_notification(
            recipient_user_id=self._safe_uid(p.get("courierId")),
            recipient_contact=f"courier:{p.get('courierId')}",
            channel="PUSH",
            subject="Назначено новое задание доставки",
            body=f"Вам назначена доставка {p.get('deliveryId')} по отправлению {p.get('shipmentId')}.",
        )

    def on_delivery_status_changed(self, envelope: Dict[str, Any]) -> None:
        p = self._require_payload(envelope, "shipmentId")
        self._service.record_notification(
            recipient_user_id=self._safe_uid(p.get("clientId")),
            recipient_contact="client-notification",
            channel="PUSH",
            subject=f"Статус доставки: {p.get('newStatus')}",
            body=f"Отправление {p.get('shipmentId')}: статус {p.get('newStatus')} ({p.get('locationName')}).",
        )

    def on_delivery_completed(self, envelope: Dict[str, Any]) -> None:
        p = self._require_payload(envelope, "shipmentId")
        self._service.record_notification(
            recipient_user_id=self._safe_uid(p.get("clientId")),
            recipient_contact="client-sms",
            channel="SMS",
            subject="Посылка доставлена",
            body=f"Доставка {p.get('deliveryId')} отправления {p.get('shipmentId')} успешно завершена (OTP подтверждён).",
        )


def create_kafka_worker(group_id: str = "notification-service-group") -> KafkaConsumerWorker:
    handlers = NotificationKafkaHandlers()
    return KafkaConsumerWorker(
        group_id=group_id,
        handlers={
            TOPIC_SHIPMENT_CREATED: handlers.on_shipment_created,
            TOPIC_DELIVERY_ASSIGNED: handlers.on_delivery_assigned,
            TOPIC_DELIVERY_STATUS_CHANGED: handlers.on_delivery_status_changed,
            TOPIC_DELIVERY_COMPLETED: handlers.on_delivery_completed,
        },
        service_name="notification_service",
    )


def serve() -> None:
    logging.basicConfig(level=logging.INFO)
    worker = create_kafka_worker()
    worker.start()
    logger.info("NotificationService Kafka consumer active")
    import time
    try:
        while True:
            time.sleep(1)
    except KeyboardInterrupt:
        worker.stop()


if __name__ == "__main__":
    serve()
