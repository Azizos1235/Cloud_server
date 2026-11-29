import math
import secrets
from datetime import datetime, timedelta, timezone
from typing import Literal

from bson import ObjectId
from bson.errors import InvalidId
from fastapi import APIRouter, Depends, HTTPException, Query, Request, Response
from fastapi.responses import HTMLResponse
from pymongo import ReturnDocument
from pymongo.errors import DuplicateKeyError
from pydantic import BaseModel, ConfigDict, EmailStr, Field, field_validator

from app.admin_status import AdminStatus, resolve_admin_status
from app.config import settings
from app.deps import get_actor_allow_expired, get_superadmin
from app.errors import api_error
from app.security import hash_accept_token, hash_password_async
from app.services.audit import write_audit_entry
from app.services.email import send_admin_credentials
from app.services.subscription_requests import (
    MonthsIn,
    approve_request as approve_subscription_request_shared,
    reject_request as reject_subscription_request_shared,
    request_out,
)
from app.utils import as_utc, is_subscription_expired, sid

router = APIRouter()


class AdminCreateIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    name: str = Field(min_length=1, max_length=100)
    email: EmailStr
    phone: str | None = None
    password: str = Field(min_length=8)

    @field_validator("name")
    @classmethod
    def trim_name(cls, value: str) -> str:
        value = value.strip()
        if not value:
            raise ValueError("name is required")
        return value


class AdminResendIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    password: str = Field(min_length=8)


class SubscriptionRequestIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    message: str | None = None


class SubscriptionRequestRejectIn(BaseModel):
    reason: str | None = Field(default=None, max_length=500)


def _admin_out(admin: dict) -> dict:
    result = {
        key: value
        for key, value in admin.items()
        if key not in {"_id", "password_hash", "accept_token_hash"}
    }
    result["id"] = sid(admin["_id"])
    result["status"] = resolve_admin_status(
        result.get("status"),
        result.get("subscription_expires_at"),
    ).value
    return result


def _id_or_404(value: str, kind: str) -> ObjectId:
    try:
        return ObjectId(value)
    except (InvalidId, TypeError):
        raise api_error(404, f"{kind}_not_found", "L’élément demandé est introuvable.")


def _request_out(item: dict) -> dict:
    return request_out(item)


@router.post("/admins", status_code=201)
async def create_admin(
    body: AdminCreateIn,
    request: Request,
    actor: dict = Depends(get_superadmin),
):
    cols = request.app.state.cols
    email = str(body.email).strip().lower()
    if await cols.admins.find_one({"email": email}, {"_id": 1}):
        raise api_error(409, "email_taken", "Cette adresse e-mail est déjà utilisée.")

    now = datetime.now(timezone.utc)
    token = secrets.token_urlsafe(32)
    admin = {
        "name": body.name.strip(),
        "email": email,
        "phone": body.phone,
        "password_hash": await hash_password_async(body.password),
        "must_change_password": True,
        "token_version": 0,
        "subscription_expires_at": None,
        "accept_token_hash": hash_accept_token(token),
        "status": "pending",
        "created_at": now,
    }
    try:
        result = await cols.admins.insert_one(admin)
    except DuplicateKeyError:
        raise api_error(409, "email_taken", "Cette adresse e-mail est déjà utilisée.")
    admin["_id"] = result.inserted_id
    email_sent = await send_admin_credentials(email, body.password, token)
    await write_audit_entry(
        cols, actor_id=actor["id"], action="admin.created", admin_id=admin["_id"]
    )
    response = {"admin": _admin_out(admin), "email_sent": email_sent}
    if not email_sent:
        response["accept_url"] = f"{settings.public_url.rstrip('/')}/accept/{token}"
    return response


@router.get("/admins")
async def list_admins(
    request: Request,
    status_filter: AdminStatus | None = Query(default=None, alias="status"),
    _: dict = Depends(get_superadmin),
):
    cursor = request.app.state.cols.admins.find({}).sort("created_at", -1)
    admins = [_admin_out(admin) async for admin in cursor]
    if status_filter is not None:
        admins = [admin for admin in admins if admin["status"] == status_filter.value]
    return admins


@router.post("/admins/{admin_id}/resend")
async def resend_admin_credentials(
    admin_id: str,
    body: AdminResendIn,
    request: Request,
    actor: dict = Depends(get_superadmin),
):
    cols = request.app.state.cols
    oid = _id_or_404(admin_id, "admin")
    admin = await cols.admins.find_one({"_id": oid, "status": "pending"})
    if admin is None:
        raise api_error(409, "admin_not_pending", "Seuls les comptes en attente peuvent être renvoyés.")

    token = secrets.token_urlsafe(32)
    update = {
        "password_hash": await hash_password_async(body.password),
        "must_change_password": True,
        "accept_token_hash": hash_accept_token(token),
    }
    result = await cols.admins.update_one(
        {"_id": oid, "status": "pending"},
        {"$set": update},
    )
    if result.matched_count == 0:
        raise api_error(409, "admin_not_pending", "Seuls les comptes en attente peuvent être renvoyés.")
    admin.update(update)
    email_sent = await send_admin_credentials(admin["email"], body.password, token)
    await write_audit_entry(
        cols, actor_id=actor["id"], action="admin.invitation_resent", admin_id=oid
    )
    result = {"admin": _admin_out(admin), "email_sent": email_sent}
    if not email_sent:
        result["accept_url"] = f"{settings.public_url.rstrip('/')}/accept/{token}"
    return result


@router.delete("/admins/{admin_id}")
async def delete_admin(
    admin_id: str,
    request: Request,
    actor: dict = Depends(get_superadmin),
):
    oid = _id_or_404(admin_id, "admin")
    result = await request.app.state.cols.admins.delete_one(
        {"_id": oid, "status": "pending"}
    )
    if result.deleted_count == 0:
        raise api_error(409, "admin_not_pending", "Seuls les comptes en attente peuvent être supprimés.")
    await write_audit_entry(
        request.app.state.cols,
        actor_id=actor["id"],
        action="admin.pending_deleted",
        admin_id=oid,
    )
    return {"deleted": admin_id}


@router.get("/subscription/requests")
async def list_subscription_requests(
    request: Request,
    status_filter: Literal["pending", "approved", "rejected"] | None = Query(
        default=None, alias="status"
    ),
    _: dict = Depends(get_superadmin),
):
    query = {"status": status_filter} if status_filter else {}
    cursor = request.app.state.cols.subscription_requests.find(query).sort("created_at", -1)
    return [_request_out(item) async for item in cursor]


@router.post("/subscription/requests/{request_id}/approve")
async def approve_subscription_request(
    request_id: str,
    request: Request,
    response: Response,
    body: MonthsIn = MonthsIn(),
    actor: dict = Depends(get_superadmin),
):
    oid = _id_or_404(request_id, "request")
    result, response.status_code = await approve_subscription_request_shared(
        request.app.state.cols, oid, body.months, actor["id"]
    )
    return result


@router.post("/subscription/requests/{request_id}/reject")
async def reject_subscription_request(
    request_id: str,
    request: Request,
    body: SubscriptionRequestRejectIn | None = None,
    actor: dict = Depends(get_superadmin),
):
    oid = _id_or_404(request_id, "request")
    await reject_subscription_request_shared(
        request.app.state.cols,
        oid,
        body.reason if body else None,
        actor["id"],
    )
    return {"status": "rejected"}


@router.get("/accept/{token}", response_class=HTMLResponse)
async def accept_admin(token: str, request: Request):
    now = datetime.now(timezone.utc)
    admin = await request.app.state.cols.admins.find_one_and_update(
        {
            "accept_token_hash": hash_accept_token(token),
            "status": "pending",
        },
        {
            "$set": {
                "status": "active",
                "accepted_at": now,
                "subscription_expires_at": now + timedelta(days=30),
            },
            "$unset": {"accept_token_hash": ""},
        },
        return_document=ReturnDocument.AFTER,
    )
    if admin is None:
        return HTMLResponse(
            "<html><body><p>Lien invalide ou déjà utilisé</p>"
            "<p dir='rtl'>الرابط غير صالح أو تم استخدامه من قبل</p></body></html>",
            status_code=400,
        )
    return HTMLResponse(
        "<html><body><h1>Compte activé</h1><p>Votre compte est actif pour 30 jours.</p>"
        "<hr><h1 dir='rtl'>تم تفعيل الحساب</h1>"
        "<p dir='rtl'>حسابك نشط لمدة 30 يوماً.</p></body></html>"
    )


@router.get("/subscription/me")
async def subscription_me(
    request: Request,
    actor: dict = Depends(get_actor_allow_expired),
):
    if actor["role"] != "admin":
        raise api_error(403, "wrong_role", "Cette opération est réservée aux administrateurs.")
    cols = request.app.state.cols
    admin = await cols.admins.find_one({"_id": actor["id"]})
    if admin is None:
        raise HTTPException(401, "Invalid token")
    expiry = admin.get("subscription_expires_at")
    now = datetime.now(timezone.utc)
    active = not is_subscription_expired(expiry, now)
    days_left = 0
    if expiry is not None and active:
        days_left = max(0, math.ceil((as_utc(expiry) - now).total_seconds() / 86400))
    pending = await cols.subscription_requests.find_one(
        {"admin_id": actor["id"], "status": "pending"},
    )
    pending_request = request_out(pending) if pending is not None else None
    return {
        "active": active,
        "status": "active" if active else "expired",
        "expires_at": expiry,
        "days_left": days_left,
        "pending_request": pending_request,
    }


@router.post("/subscription/requests", status_code=201)
async def create_subscription_request(
    body: SubscriptionRequestIn,
    request: Request,
    actor: dict = Depends(get_actor_allow_expired),
):
    if actor["role"] != "admin":
        raise api_error(403, "wrong_role", "Cette opération est réservée aux administrateurs.")
    cols = request.app.state.cols
    admin = await cols.admins.find_one({"_id": actor["id"]})
    if admin is None:
        raise HTTPException(401, "Invalid token")
    query = {"admin_id": actor["id"], "status": "pending"}
    if await cols.subscription_requests.find_one(query, {"_id": 1}):
        raise api_error(400, "request_pending", "Une demande de renouvellement est déjà en attente.")
    now = datetime.now(timezone.utc)
    document = {
        "type": "renewal",
        "name": admin.get("name"),
        "email": admin["email"],
        "phone": admin.get("phone"),
        "message": body.message,
        "admin_id": actor["id"],
        "status": "pending",
        "created_at": now,
        "decided_at": None,
    }
    try:
        result = await cols.subscription_requests.insert_one(document)
    except DuplicateKeyError:
        raise api_error(400, "request_pending", "Une demande de renouvellement est déjà en attente.")
    return {"id": sid(result.inserted_id), "status": "pending"}
