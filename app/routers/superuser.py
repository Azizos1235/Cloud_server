from datetime import datetime, timezone
from typing import Literal, Optional

from fastapi import APIRouter, Depends, HTTPException, Query, Request, Response
from pydantic import BaseModel, ConfigDict, EmailStr, Field, field_validator, model_validator

from app.admin_status import resolve_admin_status
from app.config import settings
from app.deps import get_superadmin
from app.security import hash_password_async, new_temporary_password
from app.services.audit import write_audit_entry
from app.services.email import send_temporary_password
from app.services.subscription_requests import (
    MonthsIn,
    approve_request as approve_subscription_request_shared,
    reject_request as reject_subscription_request_shared,
    request_out,
)
from app.utils import extended_subscription, sid, to_oid

router = APIRouter(prefix="/superuser")


class RejectIn(BaseModel):
    reason: Optional[str] = Field(default=None, max_length=500)


class AdminEditIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    name: str | None = Field(default=None, min_length=1, max_length=100)
    email: EmailStr | None = None
    phone: str | None = Field(default=None, max_length=40)

    @field_validator("name")
    @classmethod
    def trim_name(cls, value: str | None) -> str | None:
        if value is None:
            return None
        value = value.strip()
        if not value:
            raise ValueError("name is required")
        return value

    @field_validator("email")
    @classmethod
    def normalize_email(cls, value: EmailStr | None) -> str | None:
        return str(value).strip().lower() if value is not None else None

    @field_validator("phone")
    @classmethod
    def trim_phone(cls, value: str | None) -> str | None:
        return value.strip() if value is not None else None

    @model_validator(mode="after")
    def require_changes(self):
        if not self.model_fields_set:
            raise ValueError("At least one field is required")
        return self


class SuspendIn(BaseModel):
    reason: str | None = Field(default=None, max_length=500)


@router.get("/requests")
async def list_requests(
    request: Request,
    status_filter: Optional[Literal["pending", "approved", "rejected"]] = Query(default=None, alias="status"),
    type_filter: Optional[
        Literal["signup", "renewal", "profile_change", "password_reset"]
    ] = Query(default=None, alias="type"),
    _: dict = Depends(get_superadmin),
):
    flt = {}
    if status_filter:
        flt["status"] = status_filter
    cur = request.app.state.cols.subscription_requests.find(flt).sort("created_at", -1)
    result = []
    async for item in cur:
        out = request_out(item)
        if type_filter is None or out["type"] == type_filter:
            result.append(out)
    return result


@router.post("/requests/{request_id}/approve")
async def approve_request(
    request_id: str,
    request: Request,
    response: Response,
    body: MonthsIn = MonthsIn(),
    actor: dict = Depends(get_superadmin),
):
    oid = to_oid(request_id)
    result, response.status_code = await approve_subscription_request_shared(
        request.app.state.cols, oid, body.months, actor["id"]
    )
    return result


@router.post("/requests/{request_id}/reject")
async def reject_request(
    request_id: str,
    request: Request,
    body: Optional[RejectIn] = None,
    actor: dict = Depends(get_superadmin),
):
    await reject_subscription_request_shared(
        request.app.state.cols,
        to_oid(request_id),
        body.reason if body else None,
        actor["id"],
    )
    return {"ok": True}


@router.get("/admins")
async def list_admins(request: Request, _: dict = Depends(get_superadmin)):
    cols = request.app.state.cols
    cur = cols.admins.find({}).sort("created_at", -1)
    result = []
    now = datetime.now(timezone.utc)
    async for admin in cur:
        expires_at = admin.get("subscription_expires_at")
        eleveurs_count = await cols.eleveurs.count_documents({"admin_id": admin["_id"]})
        cows_count = await cols.profiles.count_documents({"admin_id": admin["_id"]})
        result.append({
            "id": sid(admin["_id"]),
            "name": admin.get("name"),
            "email": admin.get("email"),
            "phone": admin.get("phone"),
            "created_at": admin.get("created_at"),
            "subscription_expires_at": expires_at,
            "status": resolve_admin_status(
                admin.get("status"), expires_at, now
            ).value,
            "eleveurs_count": eleveurs_count,
            "cows_count": cows_count,
        })
    return result


@router.get("/admins/{admin_id}")
async def admin_details(
    admin_id: str,
    request: Request,
    _: dict = Depends(get_superadmin),
):
    cols = request.app.state.cols
    oid = to_oid(admin_id)
    admin = await cols.admins.find_one({"_id": oid})
    if admin is None:
        raise HTTPException(404, "Admin not found")
    related = await _admin_related_filter(cols, admin)
    expires_at = admin.get("subscription_expires_at")
    status = resolve_admin_status(admin.get("status"), expires_at).value
    return {
        "id": sid(oid),
        "name": admin.get("name"),
        "email": admin.get("email"),
        "phone": admin.get("phone"),
        "created_at": admin.get("created_at"),
        "last_login_at": admin.get("last_login_at"),
        "status": status,
        "subscription_expires_at": expires_at,
        "subscription": {"expires_at": expires_at, "status": status},
        "counts": {
            "eleveurs": await cols.eleveurs.count_documents({"admin_id": oid}),
            "cows": await cols.profiles.count_documents({"admin_id": oid}),
            "alerts": await cols.alerts.count_documents(related),
            "tasks": await cols.tasks.count_documents(related),
        },
    }


@router.patch("/admins/{admin_id}")
async def edit_admin(
    admin_id: str,
    body: AdminEditIn,
    request: Request,
    actor: dict = Depends(get_superadmin),
):
    cols = request.app.state.cols
    oid = to_oid(admin_id)
    if await cols.admins.find_one({"_id": oid}) is None:
        raise HTTPException(404, "Admin not found")
    changes = body.model_dump(exclude_unset=True)
    if "email" in changes:
        duplicate = await cols.admins.find_one({"email": changes["email"]})
        if duplicate is not None and duplicate["_id"] != oid:
            raise HTTPException(409, "An admin with this email already exists")
    await cols.admins.update_one({"_id": oid}, {"$set": changes})
    await write_audit_entry(
        cols, actor_id=actor["id"], action="admin.edited", admin_id=oid
    )
    return {"id": sid(oid), **changes}


@router.post("/admins/{admin_id}/suspend")
async def suspend_admin(
    admin_id: str,
    request: Request,
    body: SuspendIn | None = None,
    actor: dict = Depends(get_superadmin),
):
    cols = request.app.state.cols
    oid = to_oid(admin_id)
    if oid == actor["id"]:
        raise HTTPException(409, "A superadmin cannot suspend itself")
    if await cols.admins.find_one({"_id": oid}) is None:
        raise HTTPException(404, "Admin not found")
    update = {"status": "suspended"}
    if body and body.reason:
        update["suspension_reason"] = body.reason.strip()
    await cols.admins.update_one({"_id": oid}, {"$set": update})
    await write_audit_entry(
        cols, actor_id=actor["id"], action="admin.suspended", admin_id=oid
    )
    return {"id": sid(oid), "status": "suspended"}


@router.post("/admins/{admin_id}/unsuspend")
async def unsuspend_admin(
    admin_id: str,
    request: Request,
    actor: dict = Depends(get_superadmin),
):
    cols = request.app.state.cols
    oid = to_oid(admin_id)
    if await cols.admins.find_one({"_id": oid}) is None:
        raise HTTPException(404, "Admin not found")
    await cols.admins.update_one(
        {"_id": oid},
        {"$set": {"status": "active"}, "$unset": {"suspension_reason": ""}},
    )
    await write_audit_entry(
        cols, actor_id=actor["id"], action="admin.unsuspended", admin_id=oid
    )
    return {"id": sid(oid), "status": "active"}


@router.post("/admins/{admin_id}/renew")
async def renew_admin(
    admin_id: str,
    request: Request,
    body: MonthsIn = MonthsIn(),
    actor: dict = Depends(get_superadmin),
):
    cols = request.app.state.cols
    oid = to_oid(admin_id)
    admin = await cols.admins.find_one({"_id": oid})
    if admin is None:
        raise HTTPException(404, "Admin not found")
    expires_at = extended_subscription(
        admin.get("subscription_expires_at"), body.months,
        settings.subscription_days_per_month,
    )
    result = await cols.admins.update_one(
        {"_id": oid}, {"$set": {"subscription_expires_at": expires_at, "status": "active"}}
    )
    if result.matched_count == 0:
        raise HTTPException(404, "Admin not found")
    await write_audit_entry(
        cols, actor_id=actor["id"], action="admin.renewed", admin_id=oid
    )
    return {"id": admin_id, "subscription_expires_at": expires_at}


@router.post("/admins/{admin_id}/reset-password")
async def reset_admin_password(
    admin_id: str,
    request: Request,
    actor: dict = Depends(get_superadmin),
):
    cols = request.app.state.cols
    oid = to_oid(admin_id)
    admin = await cols.admins.find_one({"_id": oid})
    if admin is None:
        raise HTTPException(404, "Admin not found")
    temporary_password = new_temporary_password()
    result = await cols.admins.update_one(
        {"_id": oid},
        {"$set": {
            "password_hash": await hash_password_async(temporary_password),
            "must_change_password": True,
            "token_version": admin.get("token_version", 0) + 1,
        }},
    )
    if result.matched_count == 0:
        raise HTTPException(404, "Admin not found")
    email_sent = await send_temporary_password(
        admin.get("email", ""), temporary_password
    )
    await write_audit_entry(
        cols, actor_id=actor["id"], action="admin.password_reset", admin_id=oid
    )
    response = {"email_sent": email_sent, "must_change_password": True}
    if not email_sent:
        response["temp_password"] = temporary_password
    return response


@router.post("/admins/{admin_id}/revoke-sessions")
async def revoke_admin_sessions(
    admin_id: str,
    request: Request,
    actor: dict = Depends(get_superadmin),
):
    cols = request.app.state.cols
    oid = to_oid(admin_id)
    admin = await cols.admins.find_one({"_id": oid})
    if admin is None:
        raise HTTPException(404, "Admin not found")
    version = admin.get("token_version", 0) + 1
    await cols.admins.update_one(
        {"_id": oid}, {"$set": {"token_version": version}}
    )
    await write_audit_entry(
        cols, actor_id=actor["id"], action="admin.sessions_revoked", admin_id=oid
    )
    return {"id": sid(oid), "sessions_revoked": True}


@router.get("/audit-log")
async def list_audit_log(
    request: Request,
    admin_id: str | None = Query(default=None),
    offset: int = Query(default=0, ge=0),
    limit: int = Query(default=50, ge=1, le=100),
    _: dict = Depends(get_superadmin),
):
    query = {}
    if admin_id is not None:
        query["admin_id"] = sid(to_oid(admin_id))
    cursor = request.app.state.cols.audit_log.find(query).sort("created_at", -1)
    entries = [entry async for entry in cursor]
    return {
        "items": [
            {
                "actor_id": entry.get("actor_id"),
                "action": entry.get("action"),
                "admin_id": entry.get("admin_id"),
                "created_at": entry.get("created_at"),
            }
            for entry in entries[offset : offset + limit]
        ],
        "total": len(entries),
        "offset": offset,
        "limit": limit,
    }


@router.delete("/admins/{admin_id}")
async def delete_admin(
    admin_id: str,
    request: Request,
    confirm: bool = Query(default=False),
    actor: dict = Depends(get_superadmin),
):
    if not confirm:
        raise HTTPException(400, "Set confirm=true to delete this admin")
    cols = request.app.state.cols
    oid = to_oid(admin_id)
    if oid == actor["id"]:
        raise HTTPException(409, "A superadmin cannot delete itself")
    admin = await cols.admins.find_one({"_id": oid})
    if admin is None:
        raise HTTPException(404, "Admin not found")

    await _delete_admin_data(cols, admin)
    await write_audit_entry(
        cols, actor_id=actor["id"], action="admin.deleted", admin_id=oid
    )
    return {"deleted": admin_id}


async def _admin_related_filter(cols, admin: dict) -> dict:
    admin_id = admin["_id"]
    eleveur_ids = [
        item["_id"]
        async for item in cols.eleveurs.find({"admin_id": admin_id}, {"_id": 1})
    ]
    cow_ids = set()
    async for profile in cols.profiles.find(
        {"admin_id": admin_id}, {"_id": 1, "cow_id": 1, "nfc_uid": 1}
    ):
        cow_ids.update(
            identifier
            for identifier in (
                profile["_id"],
                profile.get("cow_id"),
                profile.get("nfc_uid"),
            )
            if identifier is not None
        )
    related = [{"admin_id": admin_id}]
    if eleveur_ids:
        related.append({"eleveur_id": {"$in": eleveur_ids}})
    if cow_ids:
        related.append({"cow_id": {"$in": list(cow_ids)}})
    return {"$or": related}


async def _delete_admin_data(cols, admin: dict) -> None:
    admin_id = admin["_id"]
    eleveur_ids = [
        item["_id"]
        async for item in cols.eleveurs.find({"admin_id": admin_id}, {"_id": 1})
    ]
    cow_ids = set()
    async for profile in cols.profiles.find(
        {"admin_id": admin_id}, {"_id": 1, "cow_id": 1, "nfc_uid": 1}
    ):
        cow_ids.update(
            identifier
            for identifier in (
                profile["_id"],
                profile.get("cow_id"),
                profile.get("nfc_uid"),
            )
            if identifier is not None
        )

    related = [{"admin_id": admin_id}]
    if eleveur_ids:
        related.append({"eleveur_id": {"$in": eleveur_ids}})
    if cow_ids:
        related.append({"cow_id": {"$in": list(cow_ids)}})

    await cols.subscription_requests.delete_many(
        {
            "$or": [
                {"admin_id": admin_id},
                {"type": "signup", "email": admin["email"]},
            ]
        }
    )
    await cols.tasks.delete_many({"$or": related})
    await cols.alerts.delete_many({"$or": related})
    await cols.qr_tokens.delete_many({"$or": related})
    await cols.invites.delete_many({"admin_id": admin_id})

    if cow_ids:
        data_by_cow = [
            {"cow_id": {"$in": list(cow_ids)}},
            {"rfid": {"$in": list(cow_ids)}},
        ]
        for collection in (cols.daily, cols.realtime, cols.dispatch):
            await collection.delete_many({"$or": data_by_cow})

    await cols.profiles.delete_many({"admin_id": admin_id})
    await cols.eleveurs.delete_many({"admin_id": admin_id})
    await cols.admins.delete_one({"_id": admin_id})
