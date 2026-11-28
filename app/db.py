import logging

from app.config import settings

log = logging.getLogger("ingest")


class Cols:
    """One collection per class of the diagram."""

    def __init__(self, db):
        self.admins = db["admins"]
        self.eleveurs = db["eleveurs"]
        self.superadmins = db["superadmin"]
        self.legacy_superusers = db["superusers"]
        self.invites = db["invites"]
        self.qr_tokens = db["qr_tokens"]
        self.tasks = db["tasks"]
        self.subscription_requests = db["subscription_requests"]
        self.audit_log = db["audit_log"]
        self.profiles = db[settings.mongo_profiles_collection]
        self.realtime = db[settings.mongo_realtime_collection]
        self.daily = db[settings.mongo_daily_collection]
        self.alerts = db[settings.mongo_alerts_collection]
        self.dispatch = db[settings.mongo_dispatch_collection]
        self.feeders = db["feeders"]


async def _ensure_pending_request_email_index(col):
    expected_partial_filter = {"status": "pending"}
    expected_index_exists = False
    async for index in await col.list_indexes():
        keys = index.get("key", {})
        if list(keys.items()) != [("email", 1)]:
            continue
        if (index.get("unique")
                and index.get("partialFilterExpression") == expected_partial_filter):
            expected_index_exists = True
        else:
            await col.drop_index(index["name"])

    if not expected_index_exists:
        await col.create_index(
            [("email", 1)],
            unique=True,
            partialFilterExpression=expected_partial_filter,
            name="pending_request_email_unique",
        )


async def ensure_index(cols: Cols):
    async for index in await cols.eleveurs.list_indexes():
        keys = index.get("key", {})
        if index.get("unique") and list(keys.items()) == [("email", 1)]:
            await cols.eleveurs.drop_index(index["name"])
    await _ensure_pending_request_email_index(cols.subscription_requests)

    async for index in await cols.daily.list_indexes():
        if (index.get("unique")
                and list(index.get("key", {}).items()) == [("cow_id", 1), ("date", -1)]):
            await cols.daily.drop_index(index["name"])

    specs = [
        (cols.admins,   [("email", 1)], {"unique": True}),
        (
            cols.superadmins,
            [("username", 1)],
            {"unique": True, "name": "superadmin_username_unique"},
        ),
        (cols.invites, [("code_hash", 1)], {"unique": True}),
        (cols.invites, [("admin_id", 1)], {}),
        (cols.qr_tokens, [("token_hash", 1)], {"unique": True}),
        (
            cols.qr_tokens,
            [("eleveur_id", 1)],
            {
                "unique": True,
                "partialFilterExpression": {"used": False},
            },
        ),
        (
            cols.qr_tokens,
            [("expires_at", 1)],
            {"expireAfterSeconds": 3600},
        ),
        (cols.tasks, [("eleveur_id", 1), ("status", 1), ("due_at", 1)], {}),
        (cols.tasks, [("admin_id", 1), ("created_at", -1)], {}),
        (cols.subscription_requests, [("status", 1), ("created_at", -1)], {}),
        (cols.audit_log, [("created_at", -1)], {}),
        (cols.audit_log, [("admin_id", 1), ("created_at", -1)], {}),
        (
            cols.subscription_requests,
            [("admin_id", 1)],
            {
                "unique": True,
                "partialFilterExpression": {
                    "status": "pending",
                    "admin_name": {"$exists": True},
                },
                "name": "pending_subscription_request_per_admin",
            },
        ),
        (cols.daily,    [("cow_id", 1), ("date", -1)], {}),
        (cols.daily,    [("rfid", 1), ("date", -1)],
         {"unique": True, "partialFilterExpression": {"rfid": {"$type": "string"}}}),
        (cols.realtime, [("cow_id", 1), ("timestamp", -1)], {}),
        (cols.dispatch, [("cow_id", 1), ("date", 1)], {"unique": True}),
        (cols.profiles, [("admin_id", 1)], {}),
        (cols.profiles, [("nfc_uid", 1)], {"unique": True, "sparse": True}),
        (cols.alerts,   [("admin_id", 1), ("created_at", -1)], {}),
        (cols.alerts,   [("dedupe_key", 1)], {"unique": True, "sparse": True}),  # no duplicate system alerts
        (cols.feeders,  [("admin_id", 1)], {}),
    ]
    if settings.realtime_ttl_days > 0:
        specs.append((cols.realtime, [("timestamp", 1)],
                      {"expireAfterSeconds": settings.realtime_ttl_days * 86400}))
    for col, keys, options in specs:
        try:
            await col.create_index(keys, **options)
        except Exception:
            log.exception("Could not create index %s on %s (will continue)", keys, col.name)


async def adopt_orphans(cols: Cols, default_admin_id):
    result = await cols.profiles.update_many(
        {"admin_id": {"$exists": False}},
        {"$set": {"admin_id": default_admin_id}},
    )
    log.info("Adopted %d orphan cow profile(s)", result.modified_count)

    cursor = cols.alerts.find({
        "admin_id": {"$exists": False},
        "cow_id": {"$exists": True},
    })
    async for alert in cursor:
        cow = await cols.profiles.find_one(
            {
                "$or": [
                    {"_id": alert["cow_id"]},
                    {"cow_id": alert["cow_id"]},
                ],
                "admin_id": {"$exists": True},
            },
            {"admin_id": 1},
        )
        if cow and cow.get("admin_id") is not None:
            await cols.alerts.update_one(
                {"_id": alert["_id"], "admin_id": {"$exists": False}},
                {"$set": {"admin_id": cow["admin_id"]}},
            )
