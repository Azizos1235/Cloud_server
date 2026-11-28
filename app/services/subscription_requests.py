from datetime import datetime, timezone

from fastapi import HTTPException
from pymongo import ReturnDocument
from pymongo.errors import DuplicateKeyError
from pydantic import BaseModel, Field

from app.config import settings
from app.security import hash_password_async, new_temporary_password
from app.utils import extended_subscription, sid


class MonthsIn(BaseModel):
    months: int = Field(default=1, ge=1, le=12)


def request_out(item: dict) -> dict:
    request_type = item.get("type")
    if request_type not in {"signup", "renewal"}:
        request_type = "renewal" if item.get("admin_id") is not None else "signup"

    result = {
        "id": sid(item["_id"]),
        "type": request_type,
        "name": item.get("name") or item.get("admin_name"),
        "email": item.get("email") or item.get("admin_email"),
        "phone": item.get("phone"),
        "message": item.get("message") or item.get("note"),
        "status": item.get("status", "pending"),
        "created_at": item.get("created_at"),
    }
    if item.get("admin_id") is not None:
        result["admin_id"] = sid(item["admin_id"])
    return result


async def approve_request(cols, request_id, months: int) -> tuple[dict, int]:
    now = datetime.now(timezone.utc)
    item = await cols.subscription_requests.find_one_and_update(
        {"_id": request_id, "status": "pending"},
        {"$set": {"status": "approved", "decided_at": now}},
        return_document=ReturnDocument.BEFORE,
    )
    if item is None:
        raise HTTPException(409, "Request is no longer pending")

    request_type = item.get("type")
    if request_type not in {"signup", "renewal"}:
        request_type = "renewal" if item.get("admin_id") is not None else "signup"

    if request_type == "signup":
        temporary_password = new_temporary_password()
        admin = {
            "name": item.get("name") or item.get("admin_name"),
            "email": item.get("email") or item.get("admin_email"),
            "phone": item.get("phone"),
            "password_hash": await hash_password_async(temporary_password),
            "must_change_password": True,
            "subscription_expires_at": extended_subscription(
                None, months, settings.subscription_days_per_month, now
            ),
            "created_at": now,
            "status": "active",
        }
        try:
            inserted = await cols.admins.insert_one(admin)
        except DuplicateKeyError:
            await _release_request_claim(cols, request_id, now)
            raise HTTPException(409, "An admin with this email already exists")
        except Exception:
            await _release_request_claim(cols, request_id, now)
            raise
        return {
            "admin": {
                "id": sid(inserted.inserted_id),
                "name": admin["name"],
                "email": admin["email"],
                "subscription_expires_at": admin["subscription_expires_at"],
                "must_change_password": True,
            },
            "temp_password": temporary_password,
        }, 201

    if request_type == "renewal":
        admin = await cols.admins.find_one({"_id": item.get("admin_id")})
        if admin is None:
            await _release_request_claim(cols, request_id, now)
            raise HTTPException(409, "The requesting admin no longer exists")
        expires_at = extended_subscription(
            admin.get("subscription_expires_at"),
            months,
            settings.subscription_days_per_month,
            now,
        )
        result = await cols.admins.update_one(
            {"_id": admin["_id"]},
            {"$set": {"subscription_expires_at": expires_at, "status": "active"}},
        )
        if result.matched_count == 0:
            await _release_request_claim(cols, request_id, now)
            raise HTTPException(409, "The requesting admin no longer exists")
        return {
            "admin": {
                "id": sid(admin["_id"]),
                "name": admin.get("name"),
                "email": admin.get("email"),
                "subscription_expires_at": expires_at,
            }
        }, 200

    await _release_request_claim(cols, request_id, now)
    raise HTTPException(409, "Unsupported request type")


async def reject_request(cols, request_id, reason: str | None = None) -> None:
    fields = {
        "status": "rejected",
        "decided_at": datetime.now(timezone.utc),
    }
    if reason:
        fields["decision_reason"] = reason
    result = await cols.subscription_requests.update_one(
        {"_id": request_id, "status": "pending"},
        {"$set": fields},
    )
    if result.matched_count == 0:
        raise HTTPException(409, "Request is no longer pending")


async def _release_request_claim(cols, request_id, decided_at) -> None:
    await cols.subscription_requests.update_one(
        {"_id": request_id, "status": "approved", "decided_at": decided_at},
        {"$set": {"status": "pending", "decided_at": None}},
    )
