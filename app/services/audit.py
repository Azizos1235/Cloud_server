from datetime import datetime, timezone

from app.utils import sid


async def write_audit_entry(
    cols,
    *,
    actor_id,
    action: str,
    admin_id=None,
) -> None:
    await cols.audit_log.insert_one(
        {
            "actor_id": sid(actor_id) if actor_id is not None else None,
            "action": action,
            "admin_id": sid(admin_id) if admin_id is not None else None,
            "created_at": datetime.now(timezone.utc),
        }
    )
