from datetime import datetime, timezone
from typing import Literal, Optional

from fastapi import APIRouter, Depends, HTTPException, Query, Request, Response
from pydantic import BaseModel

from app.config import settings
from app.deps import get_superadmin
from app.security import hash_password_async, new_temporary_password
from app.services.subscription_requests import (
    MonthsIn,
    approve_request as approve_subscription_request_shared,
    reject_request as reject_subscription_request_shared,
    request_out,
)
from app.utils import extended_subscription, is_subscription_expired, sid, to_oid

router = APIRouter(prefix="/superuser")


class RejectIn(BaseModel):
    reason: Optional[str] = None


@router.get("/requests")
async def list_requests(
    request: Request,
    status_filter: Optional[Literal["pending", "approved", "rejected"]] = Query(default=None, alias="status"),
    type_filter: Optional[Literal["signup", "renewal"]] = Query(default=None, alias="type"),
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
    _: dict = Depends(get_superadmin),
):
    oid = to_oid(request_id)
    result, response.status_code = await approve_subscription_request_shared(
        request.app.state.cols, oid, body.months
    )
    return result


@router.post("/requests/{request_id}/reject")
async def reject_request(
    request_id: str,
    request: Request,
    body: Optional[RejectIn] = None,
    _: dict = Depends(get_superadmin),
):
    await reject_subscription_request_shared(
        request.app.state.cols,
        to_oid(request_id),
        body.reason if body else None,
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
            "status": "expired" if is_subscription_expired(expires_at, now) else "active",
            "eleveurs_count": eleveurs_count,
            "cows_count": cows_count,
        })
    return result


@router.post("/admins/{admin_id}/renew")
async def renew_admin(
    admin_id: str, request: Request, body: MonthsIn = MonthsIn(), _: dict = Depends(get_superadmin)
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
    return {"id": admin_id, "subscription_expires_at": expires_at}


@router.post("/admins/{admin_id}/reset-password")
async def reset_admin_password(
    admin_id: str, request: Request, _: dict = Depends(get_superadmin)
):
    cols = request.app.state.cols
    oid = to_oid(admin_id)
    temporary_password = new_temporary_password()
    result = await cols.admins.update_one(
        {"_id": oid},
        {"$set": {
            "password_hash": await hash_password_async(temporary_password),
            "must_change_password": True,
        }},
    )
    if result.matched_count == 0:
        raise HTTPException(404, "Admin not found")
    return {"temp_password": temporary_password}


@router.delete("/admins/{admin_id}")
async def delete_admin(
    admin_id: str,
    request: Request,
    confirm: bool = Query(default=False),
    _: dict = Depends(get_superadmin),
):
    if not confirm:
        raise HTTPException(400, "Set confirm=true to delete this admin")
    cols = request.app.state.cols
    oid = to_oid(admin_id)
    if not await cols.admins.find_one({"_id": oid}, {"_id": 1}):
        raise HTTPException(404, "Admin not found")

    eleveur_ids = [item["_id"] async for item in cols.eleveurs.find({"admin_id": oid}, {"_id": 1})]
    cow_ids = [
        identifier
        async for item in cols.profiles.find(
            {"admin_id": oid}, {"_id": 1, "cow_id": 1}
        )
        for identifier in (item["_id"], item.get("cow_id"))
        if identifier
    ]
    alert_filters = [{"admin_id": oid}]
    if eleveur_ids:
        alert_filters.append({"eleveur_id": {"$in": eleveur_ids}})
    if cow_ids:
        alert_filters.append({"cow_id": {"$in": cow_ids}})

    await cols.tasks.delete_many({"admin_id": oid})
    await cols.eleveurs.delete_many({"admin_id": oid})
    await cols.invites.delete_many({"admin_id": oid})
    await cols.profiles.delete_many({"admin_id": oid})
    await cols.alerts.delete_many({"$or": alert_filters})
    await cols.admins.delete_one({"_id": oid})
    return {"deleted": admin_id}
