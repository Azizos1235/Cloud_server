import hashlib
import hmac
import logging
import secrets
import asyncio
from datetime import datetime, timedelta, timezone

import bcrypt
import jwt
from pymongo.errors import DuplicateKeyError

from app.config import settings

log = logging.getLogger(__name__)


def _bcrypt_input(password: str) -> bytes:
    """Pre-hash to support passwords longer than bcrypt's 72-byte input limit."""
    return hashlib.sha256(password.encode("utf-8")).digest()


def hash_password(password: str) -> str:
    return bcrypt.hashpw(_bcrypt_input(password), bcrypt.gensalt()).decode("ascii")


def verify_password(password: str, password_hash: str) -> bool:
    try:
        encoded_hash = password_hash.encode("ascii")
        password_bytes = password.encode("utf-8")
        if len(password_bytes) <= 72 and bcrypt.checkpw(password_bytes, encoded_hash):
            return True
        return bcrypt.checkpw(_bcrypt_input(password), encoded_hash)
    except (AttributeError, UnicodeEncodeError, ValueError):
        return False


async def hash_password_async(password: str) -> str:
    return await asyncio.to_thread(hash_password, password)


async def verify_password_async(password: str, password_hash: str) -> bool:
    return await asyncio.to_thread(verify_password, password, password_hash)


def hash_accept_token(token: str) -> str:
    return hmac.new(
        settings.jwt_secret.encode("utf-8"), token.encode("utf-8"), hashlib.sha256
    ).hexdigest()


def create_access_token(
    user_id: str,
    role: str,
    token_version: int = 0,
) -> str:
    expiry_hours = (
        settings.eleveur_jwt_expire_hours if role == "eleveur" else settings.jwt_expire_hours
    )
    expires = datetime.now(timezone.utc) + timedelta(hours=expiry_hours)
    claims = {"sub": user_id, "role": role, "exp": expires}
    if role == "admin":
        claims["token_version"] = token_version
    return jwt.encode(claims, settings.jwt_secret, algorithm="HS256")


def decode_access_token(token: str) -> dict:
    return jwt.decode(token, settings.jwt_secret, algorithms=["HS256"])


def new_temporary_password(length: int = 16) -> str:
    alphabet = "ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnpqrstuvwxyz23456789"
    return "".join(secrets.choice(alphabet) for _ in range(length))


async def migrate_legacy_superusers(cols) -> None:
    async for legacy in cols.legacy_superusers.find({}):
        email = legacy.get("email")
        username = legacy.get("username") or email
        if not isinstance(email, str) or not email.strip():
            raise RuntimeError(
                "A legacy superuser is missing an email and cannot be migrated."
            )
        if not isinstance(username, str) or not username.strip():
            raise RuntimeError(
                "A legacy superuser is missing a username and cannot be migrated."
            )

        email = email.strip().lower()
        username = username.strip().lower()
        canonical = await cols.superadmins.find_one({"_id": legacy["_id"]})
        if canonical is None:
            duplicate = await cols.superadmins.find_one({"email": email})
            if duplicate is not None:
                raise RuntimeError(
                    "A legacy superuser email conflicts with an existing superadmin."
                )
            migrated = {
                **legacy,
                "email": email,
                "username": username,
                "role": "superadmin",
                "name": legacy.get("name") or email.split("@", 1)[0],
                "must_change_password": legacy.get("must_change_password", False),
            }
            await cols.superadmins.insert_one(migrated)
        else:
            await cols.superadmins.update_one(
                {"_id": legacy["_id"]},
                {
                    "$set": {
                        "email": canonical.get("email") or email,
                        "username": canonical.get("username") or username,
                        "role": "superadmin",
                    }
                },
            )

        await cols.legacy_superusers.update_one(
            {"_id": legacy["_id"]}, {"$set": {"role": "superadmin"}}
        )


async def ensure_bootstrap_superadmin(cols) -> None:
    username = (
        settings.superadmin_username
        if settings.superadmin_username.strip()
        else settings.superuser_email
    ).strip().lower()
    password = (
        settings.superadmin_password
        if settings.superadmin_password
        else settings.superuser_password
    )
    existing_account = await cols.superadmins.find_one({}, {"_id": 1})
    existing = (
        await cols.superadmins.find_one({"username": username}, {"_id": 1})
        if username
        else None
    )

    invalid_reason = None
    if len(username) < 3:
        invalid_reason = "username must contain at least 3 characters"
    elif any(character.isspace() for character in username):
        invalid_reason = "username must not contain spaces"
    elif not password:
        invalid_reason = "password is not configured"
    elif len(password) < 12:
        invalid_reason = "password must contain at least 12 characters"

    if invalid_reason:
        log.info(
            "superadmin account present: %s; bootstrap: skipped (%s)",
            "yes" if existing_account else "no",
            invalid_reason,
        )
        return

    if existing is not None and not settings.superadmin_reset_password:
        log.info(
            "superadmin account present: yes; bootstrap: skipped (account already exists)"
        )
        return

    password_hash = await hash_password_async(password)
    if existing is not None:
        await cols.superadmins.update_one(
            {"_id": existing["_id"]},
            {
                "$set": {
                    "username": username,
                    "role": "superadmin",
                    "password_hash": password_hash,
                    "must_change_password": True,
                }
            },
        )
        log.warning(
            "SUPERADMIN_RESET_PASSWORD is enabled; remove it after this deployment."
        )
        log.info("superadmin account present: yes; bootstrap: reset")
        return

    document = {
        "name": username,
        "username": username,
        "role": "superadmin",
        "must_change_password": True,
        "password_hash": password_hash,
        "created_at": datetime.now(timezone.utc),
    }
    try:
        await cols.superadmins.insert_one(document)
    except DuplicateKeyError:
        if await cols.superadmins.find_one({"username": username}, {"_id": 1}):
            log.info(
                "superadmin account present: yes; bootstrap: skipped (account already exists)"
            )
            return
        raise

    if settings.superadmin_reset_password:
        log.warning(
            "SUPERADMIN_RESET_PASSWORD is enabled; remove it after this deployment."
        )
    log.info("superadmin account present: yes; bootstrap: created")


async def ensure_default_admin(cols):
    email = settings.default_admin_email.strip().lower()
    if not email:
        return None

    existing = await cols.admins.find_one({"email": email}, {"_id": 1})
    if existing is not None:
        log.info("Default admin already exists")
        return existing["_id"]

    password = settings.default_admin_password
    if not password:
        return None
    if len(password) < 8:
        log.warning("Default admin creation skipped: password must be at least 8 characters")
        return None

    now = datetime.now(timezone.utc)
    document = {
        "name": settings.default_admin_name,
        "email": email,
        "password_hash": await hash_password_async(password),
        "phone": None,
        "must_change_password": False,
        "subscription_expires_at": now + timedelta(
            days=settings.default_admin_months * settings.subscription_days_per_month
        ),
        "status": "active",
        "created_at": now,
    }
    try:
        result = await cols.admins.insert_one(document)
    except DuplicateKeyError:
        existing = await cols.admins.find_one({"email": email}, {"_id": 1})
        if existing is None:
            raise
        log.info("Default admin already exists")
        return existing["_id"]

    log.info("Default admin created")
    return result.inserted_id
