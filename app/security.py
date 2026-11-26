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


def create_access_token(user_id: str, role: str) -> str:
    expiry_hours = (
        settings.eleveur_jwt_expire_hours if role == "eleveur" else settings.jwt_expire_hours
    )
    expires = datetime.now(timezone.utc) + timedelta(hours=expiry_hours)
    return jwt.encode({"sub": user_id, "role": role, "exp": expires}, settings.jwt_secret, algorithm="HS256")


def decode_access_token(token: str) -> dict:
    return jwt.decode(token, settings.jwt_secret, algorithms=["HS256"])


def new_temporary_password(length: int = 16) -> str:
    alphabet = "ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnpqrstuvwxyz23456789"
    return "".join(secrets.choice(alphabet) for _ in range(length))


async def ensure_bootstrap_superuser(cols) -> None:
    if not settings.superuser_email.strip() or not settings.superuser_password:
        return
    if await cols.superusers.find_one({}, {"_id": 1}):
        return

    email = settings.superuser_email.strip().lower()
    document = {
        "name": email.split("@", 1)[0],
        "email": email,
        "password_hash": await hash_password_async(settings.superuser_password),
        "created_at": datetime.now(timezone.utc),
    }
    try:
        await cols.superusers.insert_one(document)
    except DuplicateKeyError:
        if not await cols.superusers.find_one({}):
            raise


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
