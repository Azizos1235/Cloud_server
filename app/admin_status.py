from datetime import datetime
from enum import Enum

from app.utils import is_subscription_expired


class AdminStatus(str, Enum):
    PENDING = "pending"
    ACTIVE = "active"
    SUSPENDED = "suspended"
    EXPIRED = "expired"


def resolve_admin_status(
    status: object,
    subscription_expires_at: datetime | None,
    now: datetime | None = None,
) -> AdminStatus:
    try:
        normalized = AdminStatus(status)
    except (TypeError, ValueError):
        normalized = AdminStatus.ACTIVE

    if normalized is AdminStatus.ACTIVE and is_subscription_expired(
        subscription_expires_at, now
    ):
        return AdminStatus.EXPIRED
    return normalized
