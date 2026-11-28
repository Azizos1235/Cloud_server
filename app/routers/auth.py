import hashlib
import logging
import unicodedata
from datetime import datetime, timezone

from fastapi import APIRouter, Depends, HTTPException, Request
from bson import ObjectId
from bson.errors import InvalidId
from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator
from jwt import InvalidTokenError
from pymongo import ReturnDocument

from app.deps import (
    _bearer_token,
    get_actor_allow_expired,
    get_actor_for_password_change,
    rate_limit,
)
from app.errors import api_error
from app.security import (
    create_access_token,
    decode_access_token,
    hash_password_async,
    new_temporary_password,
    verify_password_async,
)
from app.services.audit import write_audit_entry
from app.utils import sid

router = APIRouter(prefix="/auth")
log = logging.getLogger(__name__)


class LoginIn(BaseModel):
    email: str
    password: str


class AuthLoginIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    username: str | None = None
    email: str | None = None
    password: str

    @model_validator(mode="after")
    def require_one_login_identifier(self):
        if (self.username is None) == (self.email is None):
            raise ValueError("Provide either username or email")
        return self


class EleveurRegisterIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    invite_code: str
    name: str

    @field_validator("name")
    @classmethod
    def trim_and_validate_name(cls, value: str) -> str:
        value = value.strip()
        if not 2 <= len(value) <= 60:
            raise ValueError("name must be between 2 and 60 characters")
        return value


class EleveurQrLoginIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    token: str
    name: str

    @field_validator("token")
    @classmethod
    def validate_token(cls, value: str) -> str:
        value = value.strip()
        if not value:
            raise ValueError("token is required")
        return value

    @field_validator("name")
    @classmethod
    def trim_and_validate_name(cls, value: str) -> str:
        value = value.strip()
        if not 2 <= len(value) <= 60:
            raise ValueError("name must be between 2 and 60 characters")
        return value


class EleveurNameCheckIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    name: str

    @field_validator("name")
    @classmethod
    def trim_and_validate_name(cls, value: str) -> str:
        value = value.strip()
        if not 2 <= len(value) <= 60:
            raise ValueError("name must be between 2 and 60 characters")
        return value


class ChangePasswordIn(BaseModel):
    current_password: str
    new_password: str = Field(min_length=8)


class ForgotPasswordIn(BaseModel):
    username_or_email: str = Field(min_length=1, max_length=254)


def _email(value: str) -> str:
    return value.strip().lower()


def _normalized_name(value: str) -> str:
    decomposed = unicodedata.normalize("NFKD", value.strip().casefold())
    return "".join(character for character in decomposed if not unicodedata.combining(character))


def _qr_error(document: dict | None, now: datetime) -> HTTPException:
    if document is None:
        return HTTPException(404, "QR code not found")
    expires_at = document.get("expires_at")
    if not isinstance(expires_at, datetime):
        return HTTPException(404, "QR code not found")
    if expires_at <= now:
        return HTTPException(410, "QR code expired, ask your admin for a new one")
    if document.get("used", False):
        return HTTPException(409, "QR code already used")
    if document.get("revoked", False):
        return HTTPException(429, "Too many attempts")
    return HTTPException(404, "QR code not found")


async def _find_qr_or_raise(qr_tokens, token_hash: str, now: datetime) -> dict:
    document = await qr_tokens.find_one({"token_hash": token_hash})
    if document is None or document.get("expires_at") is None:
        raise _qr_error(document, now)
    if (
        document["expires_at"] <= now
        or document.get("used", False)
        or document.get("revoked", False)
    ):
        raise _qr_error(document, now)
    return document


def _eleveur_name_matches(eleveur: dict, name: str) -> bool:
    return _normalized_name(eleveur.get("name", "")) == _normalized_name(name)


def _public_user(document: dict, role: str) -> dict:
    if role == "superadmin":
        user = {
            "id": sid(document["_id"]),
            "username": document.get("username"),
            "name": document.get("name"),
            "email": document.get("email"),
            "role": role,
            "must_change_password": document.get("must_change_password", False),
        }
    else:
        user = {
            "id": sid(document["_id"]),
            "name": document.get("name"),
            "phone": document.get("phone"),
            "role": role,
        }
        if role != "eleveur":
            user["email"] = document["email"]
    if role == "eleveur":
        user["admin_id"] = sid(document.get("admin_id"))
    if role == "admin":
        user["must_change_password"] = document.get("must_change_password", False)
        user["subscription_expires_at"] = document.get("subscription_expires_at")
        user["last_login_at"] = document.get("last_login_at")
    return user


def _login_result(user: dict, role: str) -> dict:
    return {
        "token": create_access_token(
            str(user["_id"]),
            role,
            user.get("token_version", 0),
        ),
        "user": _public_user(user, role),
    }


async def _record_admin_login(cols, user: dict) -> None:
    last_login_at = datetime.now(timezone.utc)
    await cols.admins.update_one(
        {"_id": user["_id"]},
        {"$set": {"last_login_at": last_login_at}},
    )
    user["last_login_at"] = last_login_at


def _check_admin_login_status(user: dict) -> None:
    account_status = user.get("status", "active")
    if account_status == "pending":
        raise api_error(403, "account_pending", "Votre compte est en attente d’activation.")
    if account_status == "suspended":
        raise api_error(403, "account_suspended", "Votre compte est suspendu.")


async def _find_superadmin(cols, identifier: str):
    normalized = identifier.strip().lower()
    return (
        await cols.superadmins.find_one({"username": normalized})
        or await cols.superadmins.find_one({"email": normalized})
    )


async def _find_admin_or_superadmin(cols, identifier: str):
    normalized = _email(identifier)
    admin = await cols.admins.find_one({"email": normalized})
    if admin is not None:
        return admin, "admin"

    superadmin = await cols.superadmins.find_one({"username": normalized})
    if superadmin is None:
        superadmin = await cols.superadmins.find_one({"email": normalized})
    if superadmin is not None:
        return superadmin, "superadmin"
    return None, None


@router.post("/login")
async def login(body: AuthLoginIn, request: Request, _: None = Depends(rate_limit)):
    cols = request.app.state.cols
    if body.username is not None:
        user = await _find_superadmin(cols, body.username)
        role = "superadmin"
        invalid_credentials = "Invalid username or password"
    elif body.email is not None:
        email = _email(body.email)
        user = await cols.admins.find_one({"email": email})
        role = "admin"
        invalid_credentials = "Invalid email or password"
    else:
        raise HTTPException(422, "Invalid login request")
    if user is None or not await verify_password_async(
        body.password, user.get("password_hash", "")
    ):
        raise HTTPException(401, invalid_credentials)
    if role == "admin":
        _check_admin_login_status(user)
        await _record_admin_login(cols, user)
    return _login_result(user, role)


@router.post("/admin/login")
async def admin_login(body: AuthLoginIn, request: Request, _: None = Depends(rate_limit)):
    cols = request.app.state.cols
    identifier = body.username if body.username is not None else body.email
    if identifier is None:
        raise HTTPException(422, "Invalid login request")
    user, role = await _find_admin_or_superadmin(cols, identifier)
    invalid_credentials = (
        "Invalid username or password"
        if body.username is not None
        else "Invalid email or password"
    )
    if user is None or role is None or not await verify_password_async(
        body.password, user.get("password_hash", "")
    ):
        raise HTTPException(401, invalid_credentials)
    if role == "admin":
        _check_admin_login_status(user)
        await _record_admin_login(cols, user)
    return _login_result(user, role)


@router.post("/superuser/login")
async def superuser_login(body: LoginIn, request: Request, _: None = Depends(rate_limit)):
    cols = request.app.state.cols
    superadmin = await _find_superadmin(cols, body.email)
    if superadmin is None or not await verify_password_async(
        body.password, superadmin.get("password_hash", "")
    ):
        raise HTTPException(401, "Invalid email or password")
    return _login_result(superadmin, "superadmin")


@router.post("/forgot-password", status_code=202)
async def forgot_password(
    body: ForgotPasswordIn,
    request: Request,
    _: None = Depends(rate_limit),
):
    identifier = body.username_or_email.strip().lower()
    admin = await request.app.state.cols.admins.find_one(
        {"$or": [{"email": identifier}, {"username": identifier}]}
    )
    if admin is not None:
        cols = request.app.state.cols
        pending = await cols.subscription_requests.find_one(
            {
                "admin_id": admin["_id"],
                "type": "password_reset",
                "status": "pending",
                "payload": {"old": {}, "new": {}},
                "message": None,
            },
            {"_id": 1},
        )
        if pending is None:
            now = datetime.now(timezone.utc)
            await cols.subscription_requests.insert_one(
                {
                    "type": "password_reset",
                    "name": admin.get("name"),
                    "email": admin.get("email"),
                    "phone": admin.get("phone"),
                    "message": None,
                    "admin_id": admin["_id"],
                    "payload": {"old": {}, "new": {}},
                    "status": "pending",
                    "created_at": now,
                    "decided_at": None,
                }
            )
            await write_audit_entry(
                cols,
                actor_id=admin["_id"],
                action="password_reset.requested",
                admin_id=admin["_id"],
            )
    return {
        "message": (
            "If the account exists, a password reset request has been sent "
            "to the superadmin."
        )
    }


@router.post("/eleveur/register", status_code=201)
async def eleveur_register(
    body: EleveurRegisterIn, request: Request, _: None = Depends(rate_limit)
):
    cols = request.app.state.cols
    now = datetime.now(timezone.utc)
    code_hash = hashlib.sha256(body.invite_code.encode("utf-8")).hexdigest()
    invite = await cols.invites.find_one_and_update(
        {"code_hash": code_hash, "used_at": None, "expires_at": {"$gt": now}},
        {"$set": {"used_at": now}},
    )
    if invite is None:
        raise HTTPException(404, "Invitation invalid or expired")

    document = {
        "name": body.name,
        "admin_id": invite["admin_id"],
        "created_at": now,
    }
    inserted_id = None
    try:
        inserted = await cols.eleveurs.insert_one(document)
        inserted_id = inserted.inserted_id
        invite_update = await cols.invites.update_one(
            {"_id": invite["_id"], "used_at": now},
            {"$set": {"used_by": inserted_id}},
        )
        if invite_update.matched_count == 0:
            raise RuntimeError("Invitation claim was lost during registration")
        document["_id"] = inserted_id
        return {
            "token": create_access_token(str(inserted_id), "eleveur"),
            "user": _public_user(document, "eleveur"),
        }
    except Exception:
        try:
            if inserted_id is not None:
                await cols.tasks.delete_many({"eleveur_id": inserted_id})
                await cols.eleveurs.delete_one({"_id": inserted_id})
            await cols.invites.update_one(
                {"_id": invite["_id"], "used_at": now},
                {"$set": {"used_at": None, "used_by": None}},
            )
        except Exception:
            log.exception("Failed to roll back éleveur invite registration")
        raise


@router.post("/eleveur/qr-login", dependencies=[Depends(rate_limit)])
async def eleveur_qr_login(body: EleveurQrLoginIn, request: Request):
    cols = request.app.state.cols
    token_hash = hashlib.sha256(body.token.encode("utf-8")).hexdigest()
    now = datetime.now(timezone.utc)
    qr = await _find_qr_or_raise(cols.qr_tokens, token_hash, now)
    eleveur = await cols.eleveurs.find_one({"_id": qr["eleveur_id"]})
    if eleveur is None or eleveur.get("admin_id") != qr["admin_id"]:
        raise HTTPException(404, "QR code not found")
    if not _eleveur_name_matches(eleveur, body.name):
        attempt_now = datetime.now(timezone.utc)
        updated = await cols.qr_tokens.find_one_and_update(
            {
                "token_hash": token_hash,
                "used": False,
                "revoked": False,
                "expires_at": {"$gt": attempt_now},
            },
            [
                {
                    "$set": {
                        "failed_attempts": {
                            "$add": [{"$ifNull": ["$failed_attempts", 0]}, 1]
                        },
                        "revoked": {
                            "$gte": [
                                {"$add": [{"$ifNull": ["$failed_attempts", 0]}, 1]},
                                5,
                            ]
                        },
                    }
                }
            ],
            return_document=ReturnDocument.AFTER,
        )
        if updated is None:
            raise _qr_error(
                await cols.qr_tokens.find_one({"token_hash": token_hash}),
                datetime.now(timezone.utc),
            )
        if updated.get("revoked", False):
            raise HTTPException(429, "Too many attempts")
        raise HTTPException(401, "Name does not match")

    claim_now = datetime.now(timezone.utc)
    consumed = await cols.qr_tokens.find_one_and_update(
        {
            "token_hash": token_hash,
            "eleveur_id": qr["eleveur_id"],
            "used": False,
            "revoked": False,
            "expires_at": {"$gt": claim_now},
        },
        {
            "$set": {
                "used": True,
                "used_at": claim_now,
                "used_by": qr["eleveur_id"],
            }
        },
        return_document=ReturnDocument.AFTER,
    )
    if consumed is None:
        raise _qr_error(
            await cols.qr_tokens.find_one({"token_hash": token_hash}),
            datetime.now(timezone.utc),
        )

    return {
        "token": create_access_token(str(eleveur["_id"]), "eleveur"),
        "user": _public_user(eleveur, "eleveur"),
    }


@router.post("/eleveur/verify-name", dependencies=[Depends(rate_limit)])
async def verify_eleveur_name(
    body: EleveurNameCheckIn,
    request: Request,
    actor: dict = Depends(get_actor_allow_expired),
):
    if actor["role"] != "eleveur":
        raise HTTPException(403, "Éleveur access required")
    eleveur = await request.app.state.cols.eleveurs.find_one({"_id": actor["id"]})
    if eleveur is None:
        raise HTTPException(401, "Invalid token")
    if not _eleveur_name_matches(eleveur, body.name):
        raise HTTPException(401, "Name does not match")
    return _public_user(eleveur, "eleveur")


@router.get("/me")
async def auth_me(request: Request):
    try:
        claims = decode_access_token(_bearer_token(request))
    except InvalidTokenError:
        raise HTTPException(401, "Invalid or expired token")

    if claims.get("role") == "superadmin":
        role = "superadmin"
        collection_name = "superadmins"
        subject = claims.get("sub")
        try:
            user_id = ObjectId(subject)
        except (InvalidId, TypeError):
            raise HTTPException(401, "Invalid token")
        if not await request.app.state.cols.superadmins.find_one({"_id": user_id}):
            raise HTTPException(401, "Invalid token")
        actor = {"id": user_id, "role": role}
    else:
        actor = await get_actor_for_password_change(request)
        collection_name = "admins" if actor["role"] == "admin" else "eleveurs"

    cols = request.app.state.cols
    collection = getattr(cols, collection_name)
    user = await collection.find_one({"_id": actor["id"]})
    if user is None:
        raise HTTPException(401, "Invalid token")
    return _public_user(user, actor["role"])


@router.post("/change-password")
async def change_password(
    body: ChangePasswordIn,
    request: Request,
    actor: dict = Depends(get_actor_for_password_change),
):
    if actor["role"] not in ("admin", "superadmin"):
        raise api_error(403, "wrong_role", "Seuls un administrateur ou un superadministrateur peuvent changer ce mot de passe.")
    cols = request.app.state.cols
    collection = cols.admins if actor["role"] == "admin" else cols.superadmins
    admin = await collection.find_one({"_id": actor["id"]})
    if admin is None:
        raise HTTPException(401, "Invalid token")
    if not await verify_password_async(
        body.current_password, admin.get("password_hash", "")
    ):
        raise HTTPException(401, "Invalid current password")
    await collection.update_one(
        {"_id": actor["id"]},
        {"$set": {
            "password_hash": await hash_password_async(body.new_password),
            "must_change_password": False,
        }},
    )
    return {"ok": True}
