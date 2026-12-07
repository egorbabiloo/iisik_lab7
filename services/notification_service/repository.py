# -*- coding: utf-8 -*-
"""
Notification Repository for database-per-service isolation on notification_db.
"""

from typing import List, Optional
from uuid import UUID

from sqlalchemy import select
from sqlalchemy.orm import Session

from services.common.database import get_session_for_db
from services.notification_service.models import Notification, NotificationTemplate


class NotificationRepository:
    def __init__(self, session: Optional[Session] = None) -> None:
        self._session = session

    def _get_session(self) -> Session:
        return self._session if self._session is not None else get_session_for_db("notification_db")

    def create_notification(self, notification: Notification) -> Notification:
        sess = self._get_session()
        should_close = self._session is None
        try:
            sess.add(notification)
            sess.commit()
            sess.refresh(notification)
            return notification
        except Exception:
            sess.rollback()
            raise
        finally:
            if should_close:
                sess.close()

    def list_by_recipient(self, recipient_user_id: UUID | str, limit: int = 50) -> List[Notification]:
        if isinstance(recipient_user_id, str):
            recipient_user_id = UUID(recipient_user_id)
        sess = self._get_session()
        should_close = self._session is None
        try:
            stmt = (
                select(Notification)
                .where(Notification.recipient_user_id == recipient_user_id)
                .order_by(Notification.sent_at.desc())
                .limit(limit)
            )
            return list(sess.scalars(stmt).all())
        finally:
            if should_close:
                sess.close()

    def list_recent(self, limit: int = 50) -> List[Notification]:
        sess = self._get_session()
        should_close = self._session is None
        try:
            stmt = select(Notification).order_by(Notification.sent_at.desc()).limit(limit)
            return list(sess.scalars(stmt).all())
        finally:
            if should_close:
                sess.close()
