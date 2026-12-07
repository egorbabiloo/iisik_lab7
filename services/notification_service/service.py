# -*- coding: utf-8 -*-
"""
Notification Service Domain Logic.
Persists real notifications in notification_db triggered by Kafka events.
"""

from typing import List, Optional
from uuid import UUID

from sqlalchemy.orm import Session

from services.common.database import session_scope
from services.notification_service.models import Notification
from services.notification_service.repository import NotificationRepository


class NotificationService:
    def __init__(self, session: Optional[Session] = None) -> None:
        self._session = session

    def _get_repo(self, session: Optional[Session] = None) -> NotificationRepository:
        if session is not None:
            return NotificationRepository(session)
        if self._session is not None:
            return NotificationRepository(self._session)
        return NotificationRepository()

    def record_notification(
        self,
        recipient_user_id: UUID | str,
        recipient_contact: str,
        channel: str,
        subject: str,
        body: str,
        status: str = "SENT",
    ) -> Notification:
        uid = UUID(str(recipient_user_id))
        notif = Notification(
            recipient_user_id=uid,
            recipient_contact=recipient_contact,
            channel=channel,
            subject=subject,
            body=body,
            status=status,
        )
        if self._session is not None:
            return self._get_repo().create_notification(notif)
        with session_scope("notification_db") as sess:
            return self._get_repo(sess).create_notification(notif)

    def list_recent(self, limit: int = 50) -> List[Notification]:
        if self._session is not None:
            return self._get_repo().list_recent(limit=limit)
        with session_scope("notification_db") as sess:
            items = self._get_repo(sess).list_recent(limit=limit)
            sess.expunge_all()
            return items
