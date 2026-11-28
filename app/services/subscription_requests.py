from datetime import datetime, timezone

from fastapi import HTTPException
from pymongo import ReturnDocument
from pymongo.errors import DuplicateKeyError
from pydantic import BaseModel, Field

from app.config import settings
from app.security import hash_password_async, new_temporary_password
from app.services.audit import write_audit_entry
from app.services.email import send_request_status, send_temporary_password
from app.utils import extended_subscription, sid


class MonthsIn(BaseModel):
    months: int = Field(default=1, ge=1, le=12)


def _request_type(item: dict) -> str:
    request_type = item.get("type")
    if request_type in {
        "signup",
        "renewal",
        "profile_change",
        "password_reset",
    }:
        return request_type
    return "renewal" if item.get("admin_id") is not None else "signup"


def request_out(item: dict) -> dict:
    result = {
        "id": sid(item["_id"]),
        "type": _request_type(item),
        "name": item.get("name") or item.get("admin_name"),
        "email": item.get("email") or item.get("admin_email"),
        "phone": item.get("phone"),
        "message": item.get("message") or item.get("note"),
        "status": item.get("status", "pending"),
        "created_at": item.get("created_at"),
    }
    if item.get("admin_id") is not None:
        result["admin_id"] = sid(item["admin_id"])
    if item.get("payload") is not None:
        result["payload"] = item["payload"]
    if item.get("decision_reason") is not None:
        result["decision_reason"] = item["decision_reason"]
    return result


async def approve_request(
    cols,
    request_id,
    months: int,
    actor_id=None,
) -> tuple[dict, int]:
    now = datetime.now(timezone.utc)
    item = await cols.subscription_requests.find_one_and_update(
        {"_id": request_id, "status": "pending"},
        {"$set": {"status": "approved", "decided_at": now}},
        return_document=ReturnDocument.BEFORE,
    )
    if item is None:
        raise HTTPException(409, "Request is no longer pending")

    request_type = _request_type(item)
    if request_type == "signup":
        email = (item.get("email") or item.get("admin_email") or "").strip().lower()
        temporary_password = new_temporary_password()
        admin = {
            "name": item.get("name") or item.get("admin_name"),
            "email": email,
            "phone": item.get("phone"),
            "password_hash": await hash_password_async(temporary_password),
            "must_change_password": True,
            "token_version": 0,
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

        email_sent = await send_temporary_password(email, temporary_password)
        response = {
            "admin": {
                "id": sid(inserted.inserted_id),
                "name": admin["name"],
                "email": email,
                "subscription_expires_at": admin["subscription_expires_at"],
                "must_change_password": True,
            },
            "email_sent": email_sent,
            "must_change_password": True,
        }
        if not email_sent:
            response["temp_password"] = temporary_password
        await write_audit_entry(
            cols,
            actor_id=actor_id,
            action="request.signup.approved",
            admin_id=inserted.inserted_id,
        )
        return response, 201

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
        await write_audit_entry(
            cols,
            actor_id=actor_id,
            action="request.renewal.approved",
            admin_id=admin["_id"],
        )
        await send_request_status(
            admin.get("email", ""),
            approved=True,
            request_type=request_type,
        )
        return {
            "admin": {
                "id": sid(admin["_id"]),
                "name": admin.get("name"),
                "email": admin.get("email"),
                "subscription_expires_at": expires_at,
            }
        }, 200

    admin = await cols.admins.find_one({"_id": item.get("admin_id")})
    if admin is None:
        await _release_request_claim(cols, request_id, now)
        raise HTTPException(409, "The requesting admin no longer exists")

    if request_type == "profile_change":
        payload = item.get("payload") or {}
        changes = payload.get("new") or {}
        if not changes:
            await _release_request_claim(cols, request_id, now)
            raise HTTPException(409, "Profile change request has no changes")
        normalized = dict(changes)
        if "email" in normalized:
            normalized["email"] = str(normalized["email"]).strip().lower()
            duplicate = await cols.admins.find_one({"email": normalized["email"]})
            if duplicate is not None and duplicate["_id"] != admin["_id"]:
                await _release_request_claim(cols, request_id, now)
                raise HTTPException(409, "An admin with this email already exists")
        await cols.admins.update_one({"_id": admin["_id"]}, {"$set": normalized})
        await write_audit_entry(
            cols,
            actor_id=actor_id,
            action="request.profile_change.approved",
            admin_id=admin["_id"],
        )
        await send_request_status(
            normalized.get("email", admin.get("email", "")),
            approved=True,
            request_type=request_type,
        )
        return {"ok": True, "admin_id": sid(admin["_id"])}, 200

    if request_type == "password_reset":
        temporary_password = new_temporary_password()
        await cols.admins.update_one(
            {"_id": admin["_id"]},
            {
                "$set": {
                    "password_hash": await hash_password_async(temporary_password),
                    "must_change_password": True,
                    "token_version": admin.get("token_version", 0) + 1,
                }
            },
        )
        email_sent = await send_temporary_password(
            admin.get("email", ""), temporary_password
        )
        await write_audit_entry(
            cols,
            actor_id=actor_id,
            action="request.password_reset.approved",
            admin_id=admin["_id"],
        )
        response = {"ok": True, "admin_id": sid(admin["_id"]), "email_sent": email_sent}
        if not email_sent:
            response["temp_password"] = temporary_password
        return response, 200

    await _release_request_claim(cols, request_id, now)
    raise HTTPException(409, "Unsupported request type")


async def reject_request(
    cols,
    request_id,
    reason: str | None = None,
    actor_id=None,
) -> None:
    item = await cols.subscription_requests.find_one(
        {"_id": request_id, "status": "pending"}
    )
    if item is None:
        raise HTTPException(409, "Request is no longer pending")
    fields = {
        "status": "rejected",
        "decided_at": datetime.now(timezone.utc),
    }
    if reason:
        fields["decision_reason"] = reason.strip()
    result = await cols.subscription_requests.update_one(
        {"_id": request_id, "status": "pending"},
        {"$set": fields},
    )
    if result.matched_count == 0:
        raise HTTPException(409, "Request is no longer pending")
    admin_id = item.get("admin_id")
    await write_audit_entry(
        cols,
        actor_id=actor_id,
        action=f"request.{_request_type(item)}.rejected",
        admin_id=admin_id,
    )
    if admin_id is not None and item.get("email"):
        await send_request_status(
            item["email"],
            approved=False,
            request_type=_request_type(item),
            reason=reason,
        )


async def _release_request_claim(cols, request_id, decided_at) -> None:
    await cols.subscription_requests.update_one(
        {"_id": request_id, "status": "approved", "decided_at": decided_at},
        {"$set": {"status": "pending", "decided_at": None}},
    )
