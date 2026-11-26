"""Create or explicitly reset the superadmin from environment configuration."""

import argparse
import asyncio
import hashlib
from datetime import datetime, timezone
from pathlib import Path

import bcrypt
from pydantic_settings import BaseSettings, SettingsConfigDict
from pymongo import AsyncMongoClient
from pymongo.errors import DuplicateKeyError


class SeedSettings(BaseSettings):
    model_config = SettingsConfigDict(
        env_file=Path(__file__).resolve().parents[1] / ".env",
        extra="ignore",
    )

    superadmin_username: str = ""
    superadmin_password: str = ""
    mongo_uri: str = ""
    mongo_db: str = "farm"


def _validated_settings(settings: SeedSettings) -> tuple[str, str, str, str]:
    username = settings.superadmin_username.strip().lower()
    if not username:
        raise ValueError("SUPERADMIN_USERNAME must be configured.")
    if not settings.superadmin_password:
        raise ValueError("SUPERADMIN_PASSWORD must be configured.")
    if not settings.mongo_uri.strip():
        raise ValueError("MONGO_URI must be configured.")
    return (
        username,
        settings.superadmin_password,
        settings.mongo_uri,
        settings.mongo_db.strip() or "farm",
    )


def _password_hash(password: str) -> str:
    password_digest = hashlib.sha256(password.encode("utf-8")).digest()
    return bcrypt.hashpw(
        password_digest,
        bcrypt.gensalt(rounds=12, prefix=b"2b"),
    ).decode("ascii")


async def seed(reset: bool) -> None:
    settings = SeedSettings()
    username, password, mongo_uri, database_name = _validated_settings(settings)
    client = AsyncMongoClient(mongo_uri, tz_aware=True)
    try:
        collection = client[database_name]["superadmin"]
        count = await collection.count_documents({})
        if count > 1:
            raise RuntimeError(
                "Multiple superadmin documents exist; no changes were made."
            )
        existing = await collection.find_one({})
        if existing is not None and not reset:
            raise RuntimeError(
                "A superadmin already exists; use --reset to update it."
            )

        await collection.create_index(
            [("username", 1)],
            unique=True,
            name="superadmin_username_unique",
        )
        created_at = (
            existing.get("created_at")
            if existing is not None and existing.get("created_at") is not None
            else datetime.now(timezone.utc)
        )
        document = {
            "username": username,
            "password_hash": _password_hash(password),
            "must_change_password": False,
            "created_at": created_at,
        }
        try:
            if existing is None:
                await collection.insert_one(document)
                print("Superadmin created.")
            else:
                replacement = {"_id": existing["_id"], **document}
                await collection.replace_one(
                    {"_id": existing["_id"]},
                    replacement,
                )
                print("Existing superadmin updated.")
        except DuplicateKeyError:
            raise RuntimeError(
                "The username is already in use; no superadmin was changed."
            ) from None
    finally:
        await client.close()


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--reset",
        action="store_true",
        help="Update the single existing superadmin instead of refusing.",
    )
    args = parser.parse_args()
    asyncio.run(seed(args.reset))


if __name__ == "__main__":
    main()
