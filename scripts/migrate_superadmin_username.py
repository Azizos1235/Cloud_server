"""Migrate the legacy superadmin email field and unique index to username."""

import argparse
import asyncio
from pathlib import Path

from pydantic_settings import BaseSettings, SettingsConfigDict
from pymongo import AsyncMongoClient


class MigrationSettings(BaseSettings):
    model_config = SettingsConfigDict(
        env_file=Path(__file__).resolve().parents[1] / ".env",
        extra="ignore",
    )

    superadmin_username: str = ""
    mongo_uri: str = ""
    mongo_db: str = "farm"


def _migration_username(settings: MigrationSettings, required: bool) -> str | None:
    if not settings.mongo_uri.strip():
        raise ValueError("MONGO_URI must be configured.")
    username = settings.superadmin_username.strip().lower()
    if required and not username:
        raise ValueError("SUPERADMIN_USERNAME must be configured.")
    return username or None


async def migrate(apply: bool) -> None:
    settings = MigrationSettings()
    username = _migration_username(settings, required=apply)
    database_name = settings.mongo_db.strip() or "farm"
    client = AsyncMongoClient(settings.mongo_uri, tz_aware=True)
    try:
        collection = client[database_name]["superadmin"]
        count = await collection.count_documents({})
        if count > 1:
            raise RuntimeError(
                "Expected at most one superadmin document; no migration was applied."
            )

        document = await collection.find_one({})
        if document is not None:
            required_fields = ("password_hash", "must_change_password", "created_at")
            if any(field not in document for field in required_fields):
                raise RuntimeError(
                    "The existing superadmin is missing required fields; "
                    "no migration was applied."
                )

        indexes = [index async for index in collection.list_indexes()]
        email_index_names = [
            index["name"]
            for index in indexes
            if index.get("unique")
            and list(index.get("key", {}).items()) == [("email", 1)]
        ]

        if not apply:
            print("Dry run only; no database changes were made.")
        print(f"Collection: {database_name}.superadmin")
        print(f"Superadmin documents found: {count}")
        if document is not None:
            print(
                "Document operation: set username from SUPERADMIN_USERNAME "
                "(trimmed and lowercased); preserve _id, password_hash, "
                "must_change_password, and created_at; remove all other fields."
            )
        else:
            print("Document operation: none; the collection is empty.")
        if username is None:
            print("SUPERADMIN_USERNAME is unset; --apply will refuse to run.")
        print(f"Unique email indexes to drop: {email_index_names}")
        print("Unique username index to ensure: superadmin_username_unique")

        if not apply:
            return

        if username is None:
            raise ValueError("SUPERADMIN_USERNAME must be configured.")

        if document is not None:
            replacement = {
                "_id": document["_id"],
                "username": username,
                "password_hash": document["password_hash"],
                "must_change_password": document["must_change_password"],
                "created_at": document["created_at"],
            }
            await collection.replace_one({"_id": document["_id"]}, replacement)

        for index_name in email_index_names:
            await collection.drop_index(index_name)
        await collection.create_index(
            [("username", 1)],
            unique=True,
            name="superadmin_username_unique",
        )
        print("Superadmin username migration applied.")
    finally:
        await client.close()


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--apply",
        action="store_true",
        help="Apply the migration; without this flag only report planned changes.",
    )
    args = parser.parse_args()
    asyncio.run(migrate(args.apply))


if __name__ == "__main__":
    main()
