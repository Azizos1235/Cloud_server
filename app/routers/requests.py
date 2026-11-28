from datetime import datetime, timezone
from typing import Literal

from fastapi import APIRouter, Depends, HTTPException, Request
from pydantic import BaseModel, ConfigDict, EmailStr, Field, field_validator, model_validator

from app.deps import get_actor_allow_expired
from app.services.audit import write_audit_entry
from app.services.subscription_requests import request_out

router = APIRouter(prefix="/requests")


class ProfileChangePayload(BaseModel):
    model_config = ConfigDict(extra="forbid")

    name: str | None = Field(default=None, min_length=1, max_length=100)
    email: EmailStr | None = None
    phone: str | None = Field(default=None, max_length=40)

    @field_validator("name")
    @classmethod
    def normalize_name(cls, value: str | None) -> str | None:
        if value is None:
            return None
        value = value.strip()
        if not value:
            raise ValueError("name cannot be blank")
        return value

    @field_validator("email")
    @classmethod
    def normalize_email(cls, value: EmailStr | None) -> str | None:
        return str(value).strip().lower() if value is not None else None

    @field_validator("phone")
    @classmethod
    def normalize_phone(cls, value: str | None) -> str | None:
        return value.strip() if value is not None else None


class ChangeRequestIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    type: Literal["profile_change", "password_reset"]
    payload: ProfileChangePayload | None = None
    message: str | None = Field(default=None, max_length=1000)

    @field_validator("message")
    @classmethod
    def normalize_message(cls, value: str | None) -> str | None:
        value = value.strip() if value is not None else None
        return value or None

    @model_validator(mode="after")
    def validate_request_payload(self):
        if self.type == "profile_change":
            if self.payload is None or not self.payload.model_fields_set:
                raise ValueError("At least one profile field is required")
        elif self.payload is not None:
            raise ValueError("Password reset requests do not accept profile fields")
        return self


@router.post("/change", status_code=201)
async def create_change_request(
    body: ChangeRequestIn,
    request: Request,
    actor: dict = Depends(get_actor_allow_expired),
):
    if actor["role"] != "admin":
        raise HTTPException(403, "Admin account required")
    cols = request.app.state.cols
    admin = await cols.admins.find_one({"_id": actor["id"]})
    if admin is None:
        raise HTTPException(401, "Invalid token")

    new_values = (
        body.payload.model_dump(exclude_unset=True)
        if body.type == "profile_change" and body.payload is not None
        else {}
    )
    old_values = {key: admin.get(key) for key in new_values}
    payload = {"old": old_values, "new": new_values}
    duplicate_query = {
        "admin_id": actor["id"],
        "type": body.type,
        "status": "pending",
        "payload": payload,
        "message": body.message,
    }
    if await cols.subscription_requests.find_one(duplicate_query, {"_id": 1}):
        raise HTTPException(409, "An identical request is already pending")

    now = datetime.now(timezone.utc)
    item = {
        "type": body.type,
        "name": admin.get("name"),
        "email": admin.get("email"),
        "phone": admin.get("phone"),
        "message": body.message,
        "status": "pending",
        "created_at": now,
        "admin_id": actor["id"],
        "payload": payload,
        "decided_at": None,
    }
    inserted = await cols.subscription_requests.insert_one(item)
    item["_id"] = inserted.inserted_id
    await write_audit_entry(
        cols,
        actor_id=actor["id"],
        action=f"{body.type}.requested",
        admin_id=actor["id"],
    )
    return request_out(item)


@router.get("/mine")
async def list_my_requests(
    request: Request,
    actor: dict = Depends(get_actor_allow_expired),
):
    if actor["role"] != "admin":
        raise HTTPException(403, "Admin account required")
    cursor = request.app.state.cols.subscription_requests.find(
        {"admin_id": actor["id"]}
    ).sort("created_at", -1)
    return [request_out(item) async for item in cursor]
