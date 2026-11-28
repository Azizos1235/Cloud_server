import os
import secrets
import unittest
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

import bcrypt
os.environ.setdefault("JWT_SECRET", secrets.token_urlsafe(32))

from bson import ObjectId
from fastapi import Depends, FastAPI
from httpx import ASGITransport, AsyncClient
from pymongo import ReturnDocument
from starlette.exceptions import HTTPException as StarletteHTTPException

from app.config import settings
from app.db import ensure_index
from app.deps import get_actor, rate_limit
from app.main import http_error
from app.routers.admin_management import router as admin_router
from app.routers.auth import router as auth_router
from app.routers.invites import router as invites_router
from app.routers.feeders import router as feeders_router
from app.routers.requests import router as requests_router
from app.routers.superuser import router as superuser_router
from app.security import (
    create_access_token,
    ensure_bootstrap_superadmin,
    hash_accept_token,
    migrate_legacy_superusers,
    verify_password,
)
from scripts.seed_superadmin import _password_hash


class FakeCursor:
    def __init__(self, documents):
        self.documents = list(documents)

    def sort(self, key, direction):
        self.documents.sort(key=lambda doc: doc.get(key) or datetime.min.replace(tzinfo=timezone.utc),
                            reverse=direction < 0)
        return self

    def __aiter__(self):
        self._index = 0
        return self

    async def __anext__(self):
        if self._index >= len(self.documents):
            raise StopAsyncIteration
        item = self.documents[self._index]
        self._index += 1
        return item


class FakeCollection:
    def __init__(self, documents=()):
        self.documents = [dict(doc) for doc in documents]

    def _matches(self, document, query):
        for key, expected in query.items():
            if key == "$or":
                if not any(self._matches(document, option) for option in expected):
                    return False
                continue
            value = document.get(key)
            if isinstance(expected, dict):
                if "$exists" in expected and (key in document) != expected["$exists"]:
                    return False
                if "$in" in expected and value not in expected["$in"]:
                    return False
                if "$gt" in expected and (value is None or value <= expected["$gt"]):
                    return False
            elif value != expected:
                return False
        return True

    async def find_one(self, query, _=None):
        return next((doc for doc in self.documents if self._matches(doc, query)), None)

    def find(self, query, _=None):
        return FakeCursor(doc for doc in self.documents if self._matches(doc, query))

    async def insert_one(self, document):
        inserted = dict(document)
        inserted.setdefault("_id", ObjectId())
        self.documents.append(inserted)
        return SimpleNamespace(inserted_id=inserted["_id"])

    async def update_one(self, query, update):
        document = await self.find_one(query)
        if document is None:
            return SimpleNamespace(matched_count=0, modified_count=0)
        document.update(update.get("$set", {}))
        for key in update.get("$unset", {}):
            document.pop(key, None)
        return SimpleNamespace(matched_count=1, modified_count=1)

    async def delete_one(self, query):
        document = await self.find_one(query)
        if document is None:
            return SimpleNamespace(deleted_count=0)
        self.documents.remove(document)
        return SimpleNamespace(deleted_count=1)

    async def delete_many(self, query):
        remaining = [
            document
            for document in self.documents
            if not self._matches(document, query)
        ]
        deleted_count = len(self.documents) - len(remaining)
        self.documents[:] = remaining
        return SimpleNamespace(deleted_count=deleted_count)

    async def count_documents(self, query):
        return sum(1 for document in self.documents if self._matches(document, query))

    async def find_one_and_update(self, query, update, return_document=None):
        document = await self.find_one(query)
        if document is None:
            return None
        before = dict(document)
        document.update(update.get("$set", {}))
        for key in update.get("$unset", {}):
            document.pop(key, None)
        return document if return_document == ReturnDocument.AFTER else before


class FakeIndexCollection:
    def __init__(self, indexes=()):
        self.indexes = list(indexes)
        self.created_indexes = []
        self.dropped_indexes = []
        self.name = "fake"

    async def list_indexes(self):
        return FakeCursor(self.indexes)

    async def create_index(self, keys, **options):
        self.created_indexes.append((keys, options))

    async def drop_index(self, name):
        self.dropped_indexes.append(name)


class SuperadminEndpointTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.superadmin_id = ObjectId("65a000000000000000000001")
        self.admin_id = ObjectId("65a000000000000000000002")
        self.eleveur_id = ObjectId("65a000000000000000000003")
        self.request_id = ObjectId("65a000000000000000000004")
        self.now = datetime.now(timezone.utc)
        self.superadmin = {
            "_id": self.superadmin_id,
            "username": "root-user",
            "email": "root@example.test",
            "name": "Root",
            "password_hash": "unused",
            "must_change_password": False,
            "created_at": self.now,
        }
        self.admin = {
            "_id": self.admin_id,
            "name": "Farm",
            "email": "farm@example.com",
            "status": "active",
            "must_change_password": False,
            "subscription_expires_at": self.now + timedelta(days=20),
        }
        self.eleveur = {"_id": self.eleveur_id, "admin_id": self.admin_id, "name": "Farmer"}
        self.superadmin_token = create_access_token(str(self.superadmin_id), "superadmin")
        self.admin_token = create_access_token(str(self.admin_id), "admin")
        self.eleveur_token = create_access_token(str(self.eleveur_id), "eleveur")

    def _app(self):
        cols = SimpleNamespace(
            superadmins=FakeCollection([self.superadmin]),
            admins=FakeCollection([self.admin, {
                **self.admin,
                "_id": ObjectId("65a000000000000000000005"),
                "email": "pending@example.com",
                "status": "pending",
                "accept_token_hash": "secret-hash",
            }]),
            eleveurs=FakeCollection([self.eleveur]),
            subscription_requests=FakeCollection([{
                "_id": self.request_id,
                "type": "renewal",
                "name": self.admin["name"],
                "email": self.admin["email"],
                "message": "Renewal",
                "admin_id": self.admin_id,
                "admin_name": self.admin["name"],
                "admin_email": self.admin["email"],
                "note": "Renewal",
                "status": "pending",
                "created_at": self.now,
                "resolved_at": None,
            }]),
            audit_log=FakeCollection(),
            legacy_superusers=FakeCollection(),
            profiles=FakeCollection(),
            invites=FakeCollection(),
            tasks=FakeCollection(),
            alerts=FakeCollection(),
            qr_tokens=FakeCollection(),
            daily=FakeCollection(),
            realtime=FakeCollection(),
            dispatch=FakeCollection(),
            feeders=FakeCollection(),
        )
        app = FastAPI()
        app.state.cols = cols
        app.add_exception_handler(StarletteHTTPException, http_error)
        app.dependency_overrides[rate_limit] = lambda: None
        app.include_router(admin_router)
        app.include_router(auth_router)
        app.include_router(requests_router)
        app.include_router(invites_router)
        app.include_router(superuser_router)
        app.include_router(feeders_router)
        return app, cols

    def _bootstrap_settings(
        self,
        *,
        username="root-user",
        password="test-bootstrap-password",
        reset=False,
        legacy_email="",
        legacy_password="",
    ):
        return SimpleNamespace(
            superadmin_username=username,
            superadmin_password=password,
            superadmin_reset_password=reset,
            superuser_email=legacy_email,
            superuser_password=legacy_password,
        )

    async def test_feeders_are_tenant_scoped_and_refill_validates_capacity(self):
        app, cols = self._app()
        cols.feeders.documents.extend([
            {
                "_id": "FEEDER-01",
                "admin_id": self.admin_id,
                "name": "Main feeder",
                "capacity_g": 40000,
                "current_quantity_g": 32000,
                "online": True,
                "visits_today": 3,
                "cows_today": 2,
            },
            {
                "_id": "FEEDER-OTHER",
                "admin_id": ObjectId("65a000000000000000000099"),
                "name": "Other feeder",
                "capacity_g": 40000,
                "current_quantity_g": 10000,
            },
        ])

        listed = await self._request(
            app, "GET", "/feeders", self.admin_token
        )
        self.assertEqual(listed.status_code, 200, listed.text)
        self.assertEqual([item["id"] for item in listed.json()], ["FEEDER-01"])
        self.assertEqual(listed.json()[0]["capacity_g"], 40000)

        exceeded = await self._request(
            app,
            "POST",
            "/feeders/FEEDER-01/refill",
            self.admin_token,
            {"quantity_g": 9000},
        )
        self.assertEqual(exceeded.status_code, 422)

        refilled = await self._request(
            app,
            "POST",
            "/feeders/FEEDER-01/refill",
            self.admin_token,
            {"quantity_g": 1000},
        )
        self.assertEqual(refilled.status_code, 200, refilled.text)
        self.assertEqual(refilled.json()["current_quantity_g"], 33000)

        forbidden = await self._request(
            app, "GET", "/feeders", self.superadmin_token
        )
        self.assertEqual(forbidden.status_code, 403)

    async def test_contract_shapes_for_login_profile_stats_and_requests(self):
        app, _ = self._app()
        profile = await self._request(
            app, "GET", "/auth/me", self.superadmin_token
        )
        self.assertEqual(profile.status_code, 200, profile.text)
        profile_user = profile.json()
        self.assertEqual(profile_user["role"], "superadmin")
        self.assertIn("must_change_password", profile_user)

        stats = await self._request(
            app, "GET", "/superuser/admins", self.superadmin_token
        )
        self.assertEqual(stats.status_code, 200, stats.text)
        self.assertIn("eleveurs_count", stats.json()[0])
        self.assertIn("cows_count", stats.json()[0])

        requests = await self._request(
            app, "GET", "/superuser/requests", self.superadmin_token
        )
        self.assertEqual(requests.status_code, 200, requests.text)
        item = requests.json()[0]
        self.assertEqual(
            set(item),
            {
                "id",
                "type",
                "name",
                "email",
                "phone",
                "message",
                "status",
                "created_at",
                "admin_id",
            },
        )

    async def test_startup_indexing_leaves_legacy_superadmin_document_and_index_untouched(self):
        legacy_document = {
            "_id": self.superadmin_id,
            "email": "legacy@example.test",
            "password_hash": "preserved-hash",
            "must_change_password": False,
            "created_at": self.now,
        }
        superadmins = FakeIndexCollection([{
            "name": "email_1",
            "key": {"email": 1},
            "unique": True,
        }])
        superadmins.documents = [dict(legacy_document)]
        collections = {
            name: FakeIndexCollection()
            for name in (
                "eleveurs",
                "subscription_requests",
                "daily",
                "admins",
                "superusers",
                "invites",
                "qr_tokens",
                "tasks",
                "realtime",
                "dispatch",
                "profiles",
                "alerts",
                "feeders",
                "audit_log",
            )
        }
        collections["superadmins"] = superadmins

        await ensure_index(SimpleNamespace(**collections))

        self.assertEqual(superadmins.documents, [legacy_document])
        self.assertEqual(superadmins.dropped_indexes, [])
        self.assertEqual(
            superadmins.indexes[0]["name"],
            "email_1",
        )
        self.assertIn(
            (
                [("username", 1)],
                {"unique": True, "name": "superadmin_username_unique"},
            ),
            superadmins.created_indexes,
        )

    async def _request(self, app, method, path, token, body=None):
        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
            kwargs = {"headers": {"Authorization": f"Bearer {token}"}}
            if body is not None:
                kwargs["json"] = body
            return await client.request(method, path, **kwargs)

    async def test_superadmin_endpoints_reject_admin_and_eleveur_tokens(self):
        routes = [
            ("POST", "/admins", {"name": "New", "email": "new@example.com", "password": "password123"}),
            ("GET", "/admins", None),
            ("POST", f"/admins/{self.admin_id}/resend", {"password": "newpassword123"}),
            ("DELETE", f"/admins/{self.admin_id}", None),
            ("GET", "/subscription/requests", None),
            ("POST", f"/subscription/requests/{self.request_id}/approve", None),
            ("POST", f"/subscription/requests/{self.request_id}/reject", None),
        ]
        with patch("app.routers.admin_management.hash_password_async", new=AsyncMock(return_value="hash")), \
             patch("app.routers.admin_management.send_admin_credentials", new=AsyncMock(return_value=False)):
            for method, path, body in routes:
                for token in (self.admin_token, self.eleveur_token):
                    app, _ = self._app()
                    response = await self._request(app, method, path, token, body)
                    self.assertEqual(response.status_code, 403, (method, path, response.text))

    async def test_superuser_routes_reject_admin_and_eleveur_tokens(self):
        routes = [
            ("GET", "/superuser/requests", None),
            ("POST", f"/superuser/requests/{self.request_id}/approve", {"months": 1}),
            ("POST", f"/superuser/requests/{self.request_id}/reject", None),
            ("GET", "/superuser/admins", None),
            ("POST", f"/superuser/admins/{self.admin_id}/renew", {"months": 1}),
            ("POST", f"/superuser/admins/{self.admin_id}/reset-password", None),
            ("GET", f"/superuser/admins/{self.admin_id}", None),
            ("PATCH", f"/superuser/admins/{self.admin_id}", {"name": "Changed"}),
            ("POST", f"/superuser/admins/{self.admin_id}/suspend", None),
            ("POST", f"/superuser/admins/{self.admin_id}/unsuspend", None),
            ("POST", f"/superuser/admins/{self.admin_id}/revoke-sessions", None),
            ("GET", "/superuser/audit-log", None),
            ("DELETE", f"/superuser/admins/{self.admin_id}?confirm=true", None),
        ]
        for method, path, body in routes:
            for token in (self.admin_token, self.eleveur_token):
                app, _ = self._app()
                response = await self._request(app, method, path, token, body)
                self.assertEqual(response.status_code, 403, (method, path, response.text))

    async def test_superadmin_token_reaches_superuser_routes(self):
        app, _ = self._app()
        for path in ("/superuser/admins", "/superuser/requests"):
            response = await self._request(app, "GET", path, self.superadmin_token)
            self.assertEqual(response.status_code, 200, (path, response.text))

    async def test_superadmin_token_can_reach_all_superadmin_endpoints(self):
        routes = [
            ("POST", "/admins", {"name": "New", "email": "new@example.com", "password": "password123"}),
            ("GET", "/admins", None),
            ("POST", f"/admins/{ObjectId('65a000000000000000000005')}/resend", {"password": "newpassword123"}),
            ("DELETE", f"/admins/{ObjectId('65a000000000000000000005')}", None),
            ("GET", "/subscription/requests", None),
            ("POST", f"/subscription/requests/{self.request_id}/approve", None),
            ("POST", f"/subscription/requests/{self.request_id}/reject", None),
        ]
        with patch("app.routers.admin_management.hash_password_async", new=AsyncMock(return_value="hash")), \
             patch("app.routers.admin_management.send_admin_credentials", new=AsyncMock(return_value=False)):
            for method, path, body in routes:
                app, _ = self._app()
                response = await self._request(app, method, path, self.superadmin_token, body)
                self.assertNotEqual(response.status_code, 403, (method, path, response.text))

    async def test_subscription_endpoints_allow_admin_only(self):
        for method, path, body in (
            ("GET", "/subscription/me", None),
            ("POST", "/subscription/requests", {"message": "Renew"}),
        ):
            app, _ = self._app()
            app.state.cols.subscription_requests.documents = []
            admin_response = await self._request(app, method, path, self.admin_token, body)
            self.assertIn(admin_response.status_code, (200, 201), admin_response.text)
            for token in (self.superadmin_token, self.eleveur_token):
                app, _ = self._app()
                response = await self._request(app, method, path, token, body)
                self.assertEqual(response.status_code, 403, response.text)

    async def test_admin_only_business_endpoint_rejects_superadmin_and_eleveur(self):
        app, _ = self._app()
        admin = await self._request(app, "GET", "/invites", self.admin_token)
        superadmin = await self._request(app, "GET", "/invites", self.superadmin_token)
        eleveur = await self._request(app, "GET", "/invites", self.eleveur_token)
        self.assertEqual(admin.status_code, 200)
        self.assertEqual(superadmin.status_code, 403)
        self.assertEqual(eleveur.status_code, 403)

    async def test_accept_link_is_atomic_and_activates_subscription(self):
        app, cols = self._app()
        token = "accept-once"
        pending = cols.admins.documents[1]
        pending["accept_token_hash"] = hash_accept_token(token)
        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
            first = await client.get(f"/accept/{token}")
            second = await client.get(f"/accept/{token}")

        self.assertEqual(first.status_code, 200)
        self.assertIn("Compte activé", first.text)
        self.assertEqual(second.status_code, 400)
        self.assertIn("Lien invalide ou déjà utilisé", second.text)
        self.assertEqual(pending["status"], "active")
        self.assertNotIn("accept_token_hash", pending)
        self.assertEqual(pending["subscription_expires_at"], pending["accepted_at"] + timedelta(days=30))

    async def test_admin_login_accepts_admin_and_superadmin_email(self):
        app, cols = self._app()
        cols.admins.documents[0]["password_hash"] = "admin-hash"
        cols.superadmins.documents[0]["password_hash"] = "superadmin-hash"
        cols.superadmins.documents[0]["must_change_password"] = True
        with patch("app.routers.auth.verify_password_async", new=AsyncMock(return_value=True)):
            root = await self._request(
                app, "POST", "/auth/login", self.admin_token,
                {"username": " ROOT-USER ", "password": "pass"},
            )
            admin = await self._request(
                app, "POST", "/auth/admin/login", self.admin_token,
                {"email": "farm@example.com", "password": "pass"},
            )
            superadmin = await self._request(
                app, "POST", "/auth/admin/login", self.admin_token,
                {"email": "root@example.test", "password": "pass"},
            )
            legacy_alias = await self._request(
                app, "POST", "/auth/superuser/login", self.admin_token,
                {"email": "root@example.test", "password": "pass"},
            )
            pending = await self._request(
                app, "POST", "/auth/admin/login", self.admin_token,
                {"email": "pending@example.com", "password": "pass"},
            )

        self.assertEqual(root.status_code, 200)
        self.assertEqual(root.json()["user"]["role"], "superadmin")
        self.assertEqual(root.json()["user"]["username"], "root-user")
        self.assertEqual(root.json()["user"]["must_change_password"], True)
        self.assertEqual(admin.status_code, 200)
        self.assertEqual(admin.json()["user"]["role"], "admin")
        self.assertIn("must_change_password", admin.json()["user"])
        self.assertEqual(superadmin.status_code, 200)
        self.assertEqual(superadmin.json()["user"]["role"], "superadmin")
        self.assertEqual(superadmin.json()["user"]["must_change_password"], True)
        self.assertEqual(legacy_alias.status_code, 200)
        self.assertEqual(legacy_alias.json()["user"]["role"], "superadmin")
        self.assertEqual(len(superadmin.json()["token"].split(".")), 3)
        self.assertEqual(len(legacy_alias.json()["token"].split(".")), 3)
        self.assertEqual(pending.status_code, 403)
        self.assertEqual(pending.json()["error"], "account_pending")
        self.assertIn("attente", pending.json()["detail"])
        cols.admins.documents[0]["email"] = "suspended@example.com"
        cols.admins.documents[0]["status"] = "suspended"
        with patch("app.routers.auth.verify_password_async", new=AsyncMock(return_value=True)):
            suspended = await self._request(
                app, "POST", "/auth/login", self.admin_token,
                {"email": "suspended@example.com", "password": "pass"},
            )
        self.assertEqual(suspended.status_code, 403)
        self.assertEqual(suspended.json()["error"], "account_suspended")

    async def test_admin_login_accepts_username_or_email_with_normalization(self):
        app, cols = self._app()
        cols.admins.documents[0]["password_hash"] = "admin-hash"
        cols.superadmins.documents[0]["password_hash"] = "superadmin-hash"
        with patch("app.routers.auth.verify_password_async", new=AsyncMock(return_value=True)):
            admin_username = await self._request(
                app, "POST", "/auth/admin/login", None,
                {"username": " FARM@EXAMPLE.COM ", "password": "pass"},
            )
            superadmin_username = await self._request(
                app, "POST", "/auth/admin/login", None,
                {"username": " ROOT-USER ", "password": "pass"},
            )
            superadmin_email = await self._request(
                app, "POST", "/auth/admin/login", None,
                {"email": " ROOT@EXAMPLE.TEST ", "password": "pass"},
            )

        self.assertEqual(admin_username.status_code, 200)
        self.assertEqual(admin_username.json()["user"]["role"], "admin")
        self.assertEqual(superadmin_username.status_code, 200)
        self.assertEqual(superadmin_username.json()["user"]["role"], "superadmin")
        self.assertEqual(superadmin_email.status_code, 200)
        self.assertEqual(superadmin_email.json()["user"]["role"], "superadmin")

    async def test_admin_login_wrong_password_returns_401(self):
        app, _ = self._app()
        with patch("app.routers.auth.verify_password_async", new=AsyncMock(return_value=False)):
            response = await self._request(
                app, "POST", "/auth/admin/login", None,
                {"username": "root-user", "password": "wrong"},
            )

        self.assertEqual(response.status_code, 401)

    async def test_suspend_blocks_login_and_existing_tokens_then_unsuspend_restores_access(self):
        app, cols = self._app()
        suspended = await self._request(
            app,
            "POST",
            f"/superuser/admins/{self.admin_id}/suspend",
            self.superadmin_token,
            {"reason": "review"},
        )
        self.assertEqual(suspended.status_code, 200, suspended.text)
        existing_token = await self._request(
            app, "GET", "/subscription/me", self.admin_token
        )
        with patch(
            "app.routers.auth.verify_password_async",
            new=AsyncMock(return_value=True),
        ):
            login = await self._request(
                app,
                "POST",
                "/auth/admin/login",
                None,
                {"email": self.admin["email"], "password": "test-password"},
            )
        self.assertEqual(existing_token.status_code, 403)
        self.assertEqual(existing_token.json()["error"], "account_suspended")
        self.assertEqual(login.status_code, 403)
        self.assertEqual(login.json()["error"], "account_suspended")

        unsuspended = await self._request(
            app,
            "POST",
            f"/superuser/admins/{self.admin_id}/unsuspend",
            self.superadmin_token,
        )
        restored = await self._request(
            app, "GET", "/subscription/me", self.admin_token
        )
        self.assertEqual(unsuspended.status_code, 200)
        self.assertEqual(restored.status_code, 200, restored.text)
        self.assertEqual(cols.admins.documents[0]["status"], "active")

    async def test_revoke_sessions_invalidates_preexisting_admin_token(self):
        app, cols = self._app()
        revoked = await self._request(
            app,
            "POST",
            f"/superuser/admins/{self.admin_id}/revoke-sessions",
            self.superadmin_token,
        )
        protected = await self._request(
            app, "GET", "/subscription/me", self.admin_token
        )
        self.assertEqual(revoked.status_code, 200, revoked.text)
        self.assertEqual(protected.status_code, 401)
        self.assertEqual(cols.admins.documents[0]["token_version"], 1)

    async def test_admin_edit_validates_and_normalizes_unique_email(self):
        app, cols = self._app()
        cols.admins.documents.append({
            "_id": ObjectId("65a000000000000000000006"),
            "email": "other@example.com",
            "name": "Other",
        })
        changed = await self._request(
            app,
            "PATCH",
            f"/superuser/admins/{self.admin_id}",
            self.superadmin_token,
            {"name": "  Updated Farm  ", "email": "NEW@Example.COM"},
        )
        duplicate = await self._request(
            app,
            "PATCH",
            f"/superuser/admins/{self.admin_id}",
            self.superadmin_token,
            {"email": " OTHER@example.com "},
        )
        invalid = await self._request(
            app,
            "PATCH",
            f"/superuser/admins/{self.admin_id}",
            self.superadmin_token,
            {"name": "   "},
        )
        self.assertEqual(changed.status_code, 200, changed.text)
        self.assertEqual(cols.admins.documents[0]["name"], "Updated Farm")
        self.assertEqual(cols.admins.documents[0]["email"], "new@example.com")
        self.assertEqual(duplicate.status_code, 409)
        self.assertEqual(invalid.status_code, 422)

    async def test_admin_details_counts_and_audit_entries_exclude_secrets(self):
        app, cols = self._app()
        cols.profiles.documents.append({
            "_id": ObjectId("65a000000000000000000008"),
            "admin_id": self.admin_id,
            "cow_id": "COW-01",
        })
        cols.alerts.documents.append({"_id": ObjectId(), "admin_id": self.admin_id})
        cols.tasks.documents.append({"_id": ObjectId(), "admin_id": self.admin_id})
        details = await self._request(
            app, "GET", f"/superuser/admins/{self.admin_id}", self.superadmin_token
        )
        edited = await self._request(
            app,
            "PATCH",
            f"/superuser/admins/{self.admin_id}",
            self.superadmin_token,
            {"name": "New Name"},
        )
        audit = await self._request(
            app, "GET", f"/superuser/audit-log?admin_id={self.admin_id}", self.superadmin_token
        )
        self.assertEqual(details.status_code, 200, details.text)
        self.assertEqual(
            details.json()["counts"],
            {"eleveurs": 1, "cows": 1, "alerts": 1, "tasks": 1},
        )
        self.assertEqual(edited.status_code, 200)
        self.assertEqual(audit.status_code, 200, audit.text)
        self.assertEqual(audit.json()["total"], 1)
        entry = audit.json()["items"][0]
        self.assertEqual(entry["action"], "admin.edited")
        self.assertNotIn("password", str(entry).lower())
        self.assertNotIn("token", str(entry).lower())

    async def test_change_requests_duplicate_approval_and_rejection_are_visible_to_admin(self):
        app, cols = self._app()
        request_body = {
            "type": "profile_change",
            "payload": {"name": "Updated Farm", "email": "UPDATED@example.com"},
            "message": "Please update my profile",
        }
        created = await self._request(
            app, "POST", "/requests/change", self.admin_token, request_body
        )
        duplicate = await self._request(
            app, "POST", "/requests/change", self.admin_token, request_body
        )
        self.assertEqual(created.status_code, 201, created.text)
        self.assertEqual(duplicate.status_code, 409)
        request_id = created.json()["id"]
        mine = await self._request(app, "GET", "/requests/mine", self.admin_token)
        self.assertEqual(mine.status_code, 200)
        self.assertEqual(mine.json()[0]["payload"]["old"]["name"], "Farm")
        with patch(
            "app.services.subscription_requests.send_request_status",
            new=AsyncMock(return_value=True),
        ):
            approved = await self._request(
                app,
                "POST",
                f"/superuser/requests/{request_id}/approve",
                self.superadmin_token,
            )
        self.assertEqual(approved.status_code, 200, approved.text)
        self.assertEqual(cols.admins.documents[0]["name"], "Updated Farm")
        self.assertEqual(cols.admins.documents[0]["email"], "updated@example.com")

        password_reset = await self._request(
            app,
            "POST",
            "/requests/change",
            self.admin_token,
            {"type": "password_reset", "message": "Forgot password"},
        )
        self.assertEqual(password_reset.status_code, 201, password_reset.text)
        rejected = await self._request(
            app,
            "POST",
            f"/superuser/requests/{password_reset.json()['id']}/reject",
            self.superadmin_token,
            {"reason": "Contact support"},
        )
        self.assertEqual(rejected.status_code, 200, rejected.text)
        mine_after = await self._request(app, "GET", "/requests/mine", self.admin_token)
        self.assertEqual(mine_after.json()[0]["status"], "rejected")
        self.assertEqual(mine_after.json()[0]["decision_reason"], "Contact support")

    async def test_forgot_password_is_generic_and_password_reset_approval_fallback_is_one_time(self):
        app, cols = self._app()
        unknown = await self._request(
            app,
            "POST",
            "/auth/forgot-password",
            None,
            {"username_or_email": "unknown@example.test"},
        )
        known = await self._request(
            app,
            "POST",
            "/auth/forgot-password",
            None,
            {"username_or_email": " FARM@EXAMPLE.COM "},
        )
        self.assertEqual(unknown.status_code, 202)
        self.assertEqual(known.status_code, 202)
        self.assertEqual(unknown.json(), known.json())
        reset_request = next(
            item for item in cols.subscription_requests.documents
            if item.get("type") == "password_reset"
        )
        with patch(
            "app.services.subscription_requests.hash_password_async",
            new=AsyncMock(return_value="temporary-hash"),
        ), patch(
            "app.services.subscription_requests.new_temporary_password",
            return_value="Temporary123!",
        ), patch(
            "app.services.subscription_requests.send_temporary_password",
            new=AsyncMock(return_value=False),
        ):
            approved = await self._request(
                app,
                "POST",
                f"/superuser/requests/{reset_request['_id']}/approve",
                self.superadmin_token,
            )
        self.assertEqual(approved.status_code, 200, approved.text)
        self.assertFalse(approved.json()["email_sent"])
        self.assertEqual(approved.json()["temp_password"], "Temporary123!")
        self.assertTrue(cols.admins.documents[0]["must_change_password"])
        self.assertEqual(cols.admins.documents[0]["token_version"], 1)
        audit = await self._request(app, "GET", "/superuser/audit-log", self.superadmin_token)
        self.assertNotIn("Temporary123!", str(audit.json()))

    async def test_manual_seeded_superadmin_username_login_and_wrong_password(self):
        app, cols = self._app()
        password = "test-only-password"
        cols.superadmins.documents[0] = {
            "_id": self.superadmin_id,
            "username": "root-user",
            "password_hash": _password_hash(password),
            "must_change_password": False,
            "created_at": self.now,
        }

        mixed_case = await self._request(
            app, "POST", "/auth/admin/login", None,
            {"username": " ROOT-USER ", "password": password},
        )
        wrong_password = await self._request(
            app, "POST", "/auth/admin/login", None,
            {"username": "root-user", "password": "wrong-test-password"},
        )

        self.assertEqual(mixed_case.status_code, 200)
        self.assertEqual(mixed_case.json()["user"]["role"], "superadmin")
        self.assertEqual(wrong_password.status_code, 401)

    async def test_bootstrap_creates_username_only_account_that_logs_in(self):
        app, cols = self._app()
        cols.superadmins.documents.clear()
        configured = self._bootstrap_settings()
        with patch("app.security.settings", configured):
            with self.assertLogs("app.security", level="INFO") as captured:
                await ensure_bootstrap_superadmin(cols)

        account = cols.superadmins.documents[0]
        self.assertEqual(account["username"], "root-user")
        self.assertEqual(account["role"], "superadmin")
        self.assertTrue(account["must_change_password"])
        self.assertNotIn("email", account)
        self.assertIn(
            "superadmin account present: yes; bootstrap: created",
            captured.output[-1],
        )

        mixed_case = await self._request(
            app, "POST", "/auth/login", None,
            {"username": " ROOT-USER ", "password": configured.superadmin_password},
        )
        admin_login = await self._request(
            app, "POST", "/auth/admin/login", None,
            {"username": " ROOT-USER ", "password": configured.superadmin_password},
        )
        self.assertEqual(mixed_case.status_code, 200)
        self.assertEqual(admin_login.status_code, 200)
        for response in (mixed_case, admin_login):
            self.assertEqual(response.json()["user"]["role"], "superadmin")
            self.assertTrue(response.json()["user"]["must_change_password"])

        wrong_password = await self._request(
            app, "POST", "/auth/login", None,
            {"username": "root-user", "password": "incorrect-test-password"},
        )
        self.assertEqual(wrong_password.status_code, 401)

    async def test_bootstrap_restart_does_not_overwrite_password_unless_reset(self):
        _, cols = self._app()
        cols.superadmins.documents.clear()
        original = self._bootstrap_settings()
        with patch("app.security.settings", original):
            await ensure_bootstrap_superadmin(cols)
            original_hash = cols.superadmins.documents[0]["password_hash"]
            await ensure_bootstrap_superadmin(cols)
        self.assertEqual(
            cols.superadmins.documents[0]["password_hash"],
            original_hash,
        )
        self.assertTrue(
            verify_password(original.superadmin_password, original_hash)
        )

        reset = self._bootstrap_settings(
            password="different-bootstrap-password",
            reset=True,
        )
        with patch("app.security.settings", reset):
            with self.assertLogs("app.security", level="INFO") as captured:
                await ensure_bootstrap_superadmin(cols)
        account = cols.superadmins.documents[0]
        self.assertNotEqual(account["password_hash"], original_hash)
        self.assertFalse(
            verify_password(
                original.superadmin_password,
                account["password_hash"],
            )
        )
        self.assertTrue(
            verify_password(
                reset.superadmin_password,
                account["password_hash"],
            )
        )
        self.assertTrue(account["must_change_password"])
        self.assertIn("SUPERADMIN_RESET_PASSWORD is enabled", "\n".join(captured.output))
        self.assertIn("bootstrap: reset", captured.output[-1])

    async def test_bootstrap_uses_legacy_values_when_new_variables_are_blank(self):
        _, cols = self._app()
        cols.superadmins.documents.clear()
        configured = self._bootstrap_settings(
            username="",
            password="",
            legacy_email=" Legacy-Root ",
            legacy_password="legacy-bootstrap-password",
        )
        with patch("app.security.settings", configured):
            await ensure_bootstrap_superadmin(cols)

        account = cols.superadmins.documents[0]
        self.assertEqual(account["username"], "legacy-root")
        self.assertNotIn("email", account)
        self.assertTrue(
            verify_password(configured.superuser_password, account["password_hash"])
        )

    async def test_bootstrap_skips_invalid_credentials_without_crashing(self):
        for username, password in (
            ("ru", "long-enough-bootstrap-password"),
            ("root user", "long-enough-bootstrap-password"),
            ("root-user", "short"),
        ):
            with self.subTest(username=username, password_length=len(password)):
                _, cols = self._app()
                cols.superadmins.documents.clear()
                configured = self._bootstrap_settings(
                    username=username,
                    password=password,
                )
                with patch("app.security.settings", configured):
                    with self.assertLogs("app.security", level="INFO") as captured:
                        await ensure_bootstrap_superadmin(cols)
                self.assertEqual(cols.superadmins.documents, [])
                self.assertIn("superadmin account present: no", captured.output[-1])
                self.assertIn("bootstrap: skipped", captured.output[-1])

    async def test_bootstrap_logs_existing_account_when_configuration_missing(self):
        _, cols = self._app()
        empty_settings = self._bootstrap_settings(username="", password="")
        with patch("app.security.settings", empty_settings):
            with self.assertLogs("app.security", level="INFO") as captured:
                await ensure_bootstrap_superadmin(cols)
        self.assertIn(
            "superadmin account present: yes; bootstrap: skipped",
            captured.output[-1],
        )

    async def test_superadmin_invalid_username_and_password_return_same_error(self):
        app, _ = self._app()
        with patch("app.routers.auth.verify_password_async", new=AsyncMock(return_value=False)):
            wrong_password = await self._request(
                app,
                "POST",
                "/auth/login",
                self.admin_token,
                {"username": "root-user", "password": "invalid"},
            )
            wrong_username = await self._request(
                app,
                "POST",
                "/auth/login",
                self.admin_token,
                {"username": "missing-user", "password": "invalid"},
            )

        self.assertEqual(wrong_password.status_code, 401)
        self.assertEqual(wrong_username.status_code, 401)
        self.assertEqual(wrong_username.json(), wrong_password.json())

    async def test_username_login_and_legacy_alias_find_superadmin_by_email(self):
        app, cols = self._app()
        cols.superadmins.documents[0]["email"] = "root@example.test"
        with patch("app.routers.auth.verify_password_async", new=AsyncMock(return_value=True)):
            username_response = await self._request(
                app,
                "POST",
                "/auth/login",
                self.admin_token,
                {"username": "ROOT-USER", "password": "pass"},
            )
            alias_response = await self._request(
                app,
                "POST",
                "/auth/superuser/login",
                self.admin_token,
                {"email": "root@example.test", "password": "pass"},
            )

        self.assertEqual(username_response.status_code, 200)
        self.assertEqual(username_response.json()["user"]["role"], "superadmin")
        self.assertEqual(alias_response.status_code, 200)
        self.assertEqual(alias_response.json()["user"]["role"], "superadmin")

    async def test_admin_login_returns_admin_role(self):
        app, cols = self._app()
        cols.admins.documents[0]["password_hash"] = "admin-hash"
        with patch("app.routers.auth.verify_password_async", new=AsyncMock(return_value=True)):
            response = await self._request(
                app,
                "POST",
                "/auth/login",
                self.admin_token,
                {"email": self.admin["email"], "password": "password123"},
            )
        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.json()["user"]["role"], "admin")
        self.assertIn("must_change_password", response.json()["user"])

    async def test_deleted_admin_token_is_rejected(self):
        app, cols = self._app()
        cols.admins.documents.pop(0)
        response = await self._request(app, "GET", "/invites", self.admin_token)
        self.assertEqual(response.status_code, 401)

    async def test_legacy_superusers_migrate_idempotently_to_superadmin_role(self):
        legacy = {
            "_id": self.superadmin_id,
            "email": "old-root@example.test",
            "password_hash": "preserved-hash",
            "created_at": self.now,
        }
        app, cols = self._app()
        cols.superadmins = FakeCollection()
        cols.legacy_superusers = FakeCollection([legacy])

        await migrate_legacy_superusers(cols)
        await migrate_legacy_superusers(cols)

        self.assertEqual(len(cols.superadmins.documents), 1)
        migrated = cols.superadmins.documents[0]
        self.assertEqual(migrated["_id"], self.superadmin_id)
        self.assertEqual(migrated["role"], "superadmin")
        self.assertEqual(migrated["username"], "old-root@example.test")
        self.assertEqual(migrated["password_hash"], "preserved-hash")
        self.assertEqual(cols.legacy_superusers.documents[0]["role"], "superadmin")

    async def test_create_admin_keeps_secrets_out_of_response_and_returns_failed_mail_link(self):
        app, cols = self._app()
        cols.superadmins.documents[0]["username"] = "new.admin@example.com"
        with patch("app.routers.admin_management.hash_password_async", new=AsyncMock(return_value="stored-hash")), \
             patch("app.routers.admin_management.send_admin_credentials", new=AsyncMock(return_value=False)):
            response = await self._request(
                app,
                "POST",
                "/admins",
                self.superadmin_token,
                {"name": "  New admin  ", "email": "New.Admin@example.com", "password": "password123"},
            )
        self.assertEqual(response.status_code, 201)
        payload = response.json()
        self.assertEqual(payload["admin"]["name"], "New admin")
        self.assertEqual(payload["admin"]["email"], "new.admin@example.com")
        self.assertFalse(payload["email_sent"])
        self.assertIn("/accept/", payload["accept_url"])
        self.assertNotIn("password_hash", payload["admin"])
        self.assertNotIn("accept_token_hash", payload["admin"])
        stored = next(doc for doc in cols.admins.documents if doc["email"] == "new.admin@example.com")
        self.assertEqual(stored["password_hash"], "stored-hash")
        self.assertEqual(stored["accept_token_hash"], hash_accept_token(payload["accept_url"].rsplit("/", 1)[-1]))
        self.assertEqual(stored["status"], "pending")
        self.assertIsNone(stored["subscription_expires_at"])

    async def test_approval_extends_future_expiry_by_exactly_thirty_days(self):
        app, cols = self._app()
        initial_expiry = cols.admins.documents[0]["subscription_expires_at"]
        response = await self._request(
            app,
            "POST",
            f"/subscription/requests/{self.request_id}/approve",
            self.superadmin_token,
        )
        self.assertEqual(response.status_code, 200)
        self.assertEqual(
            cols.admins.documents[0]["subscription_expires_at"],
            initial_expiry + timedelta(days=30),
        )

    async def test_request_lists_share_the_unified_model(self):
        app, _ = self._app()
        legacy = await self._request(
            app, "GET", "/subscription/requests", self.superadmin_token
        )
        superuser = await self._request(
            app, "GET", "/superuser/requests", self.superadmin_token
        )
        self.assertEqual(legacy.status_code, 200)
        self.assertEqual(superuser.status_code, 200)
        self.assertEqual(legacy.json(), superuser.json())
        self.assertEqual(
            set(legacy.json()[0]),
            {
                "id", "type", "name", "email", "phone", "message",
                "status", "created_at", "admin_id",
            },
        )
        self.assertEqual(legacy.json()[0]["type"], "renewal")
        self.assertNotIn("admin_name", legacy.json()[0])
        self.assertNotIn("admin_email", legacy.json()[0])
        self.assertNotIn("note", legacy.json()[0])

    async def test_signup_approval_shared_by_both_routes_returns_temp_password(self):
        routes = (
            ("/subscription/requests", None, 1),
            ("/superuser/requests", {"months": 2}, 2),
        )
        for prefix, body, months in routes:
            app, cols = self._app()
            signup_id = ObjectId()
            cols.subscription_requests.documents.append({
                "_id": signup_id,
                "type": "signup",
                "name": "New Farm",
                "email": "new-farm@example.test",
                "phone": "+33123456789",
                "message": "Please activate my account",
                "status": "pending",
                "created_at": self.now,
            })
            before = datetime.now(timezone.utc)
            path = f"{prefix}/{signup_id}/approve"
            with patch(
                "app.services.subscription_requests.hash_password_async",
                new=AsyncMock(return_value="password-hash"),
            ), patch(
                "app.services.subscription_requests.new_temporary_password",
                return_value="Temporary123!",
            ), patch(
                "app.services.subscription_requests.send_temporary_password",
                new=AsyncMock(return_value=False),
            ):
                response = await self._request(
                    app, "POST", path, self.superadmin_token, body
                )

            self.assertEqual(response.status_code, 201, response.text)
            payload = response.json()
            self.assertEqual(payload["temp_password"], "Temporary123!")
            self.assertFalse(payload["email_sent"])
            self.assertTrue(payload["must_change_password"])
            self.assertTrue(payload["admin"]["must_change_password"])
            self.assertEqual(payload["admin"]["email"], "new-farm@example.test")
            admin = next(
                item for item in cols.admins.documents
                if item["email"] == "new-farm@example.test"
            )
            self.assertTrue(admin["must_change_password"])
            self.assertEqual(admin["password_hash"], "password-hash")
            self.assertGreaterEqual(
                admin["subscription_expires_at"] - before,
                timedelta(days=30 * months - 1),
            )
            self.assertLessEqual(
                admin["subscription_expires_at"] - before,
                timedelta(days=30 * months + 1),
            )

    async def test_reject_handles_signup_and_renewal_requests(self):
        for prefix, request_type, extra in (
            ("/subscription/requests", "signup", {}),
            (
                "/superuser/requests",
                "renewal",
                {"admin_id": self.admin_id},
            ),
        ):
            app, cols = self._app()
            request_id = ObjectId()
            cols.subscription_requests.documents.append({
                "_id": request_id,
                "type": request_type,
                "name": "Request",
                "email": "request@example.test",
                "status": "pending",
                "created_at": self.now,
                **extra,
            })
            response = await self._request(
                app,
                "POST",
                f"{prefix}/{request_id}/reject",
                self.superadmin_token,
            )
            self.assertEqual(response.status_code, 200, response.text)
            stored = next(
                item for item in cols.subscription_requests.documents
                if item["_id"] == request_id
            )
            self.assertEqual(stored["status"], "rejected")

    async def test_admin_delete_cascades_through_tenant_data_without_touching_others(self):
        app, cols = self._app()
        other_admin_id = ObjectId("65a000000000000000000006")
        other_eleveur_id = ObjectId("65a000000000000000000007")
        cow_profile_id = ObjectId("65a000000000000000000008")
        other_cow_profile_id = ObjectId("65a000000000000000000009")
        other_admin = {
            "_id": other_admin_id,
            "name": "Other farm",
            "email": "other@example.test",
            "status": "active",
        }
        other_eleveur = {
            "_id": other_eleveur_id,
            "admin_id": other_admin_id,
            "name": "Other farmer",
        }
        cols.admins.documents.append(other_admin)
        cols.eleveurs.documents.append(other_eleveur)
        cols.profiles.documents.extend([
            {
                "_id": cow_profile_id,
                "admin_id": self.admin_id,
                "cow_id": "COW-01",
                "nfc_uid": "RFID-01",
            },
            {
                "_id": other_cow_profile_id,
                "admin_id": other_admin_id,
                "cow_id": "COW-02",
                "nfc_uid": "RFID-02",
            },
        ])
        cols.subscription_requests.documents.extend([
            {
                "_id": ObjectId(),
                "type": "signup",
                "name": "Farm",
                "email": self.admin["email"],
                "status": "approved",
            },
            {
                "_id": ObjectId(),
                "type": "renewal",
                "admin_id": other_admin_id,
                "email": other_admin["email"],
                "status": "pending",
            },
        ])
        cols.tasks.documents.extend([
            {
                "_id": ObjectId(),
                "admin_id": self.admin_id,
                "eleveur_id": self.eleveur_id,
                "cow_id": "COW-01",
            },
            {
                "_id": ObjectId(),
                "admin_id": other_admin_id,
                "eleveur_id": other_eleveur_id,
                "cow_id": "COW-02",
            },
        ])
        cols.alerts.documents.extend([
            {
                "_id": ObjectId(),
                "admin_id": self.admin_id,
                "eleveur_id": self.eleveur_id,
                "cow_id": "COW-01",
            },
            {
                "_id": ObjectId(),
                "admin_id": other_admin_id,
                "eleveur_id": other_eleveur_id,
                "cow_id": "COW-02",
            },
        ])
        cols.qr_tokens.documents.extend([
            {"_id": ObjectId(), "admin_id": self.admin_id, "eleveur_id": self.eleveur_id},
            {"_id": ObjectId(), "admin_id": other_admin_id, "eleveur_id": other_eleveur_id},
        ])
        cols.invites.documents.extend([
            {"_id": ObjectId(), "admin_id": self.admin_id},
            {"_id": ObjectId(), "admin_id": other_admin_id},
        ])
        for collection in (cols.daily, cols.realtime, cols.dispatch):
            collection.documents.extend([
                {"_id": ObjectId(), "cow_id": "COW-01"},
                {"_id": ObjectId(), "rfid": "RFID-01"},
                {"_id": ObjectId(), "cow_id": "COW-02"},
            ])

        missing_confirmation = await self._request(
            app, "DELETE", f"/superuser/admins/{self.admin_id}", self.superadmin_token
        )
        self.assertEqual(missing_confirmation.status_code, 400)
        deleted = await self._request(
            app,
            "DELETE",
            f"/superuser/admins/{self.admin_id}?confirm=true",
            self.superadmin_token,
        )
        self.assertEqual(deleted.status_code, 200, deleted.text)
        self.assertIsNone(await cols.admins.find_one({"_id": self.admin_id}))
        self.assertIsNotNone(await cols.admins.find_one({"_id": other_admin_id}))
        self.assertEqual(
            [item["admin_id"] for item in cols.eleveurs.documents],
            [other_admin_id],
        )
        self.assertEqual(
            [item["admin_id"] for item in cols.profiles.documents],
            [other_admin_id],
        )
        self.assertEqual(
            {item["email"] for item in cols.subscription_requests.documents},
            {other_admin["email"]},
        )
        for collection in (
            cols.tasks, cols.alerts, cols.qr_tokens, cols.invites,
            cols.daily, cols.realtime, cols.dispatch,
        ):
            self.assertEqual(len(collection.documents), 1, collection.documents)
        self.assertEqual(cols.daily.documents[0]["cow_id"], "COW-02")
        self.assertEqual(cols.realtime.documents[0]["cow_id"], "COW-02")
        self.assertEqual(cols.dispatch.documents[0]["cow_id"], "COW-02")

    async def test_admin_statuses_include_expired_and_unknown_values_fall_back(self):
        app, cols = self._app()
        future = self.now + timedelta(days=10)
        past = self.now - timedelta(days=1)
        records = (
            ("pending", "pending", future),
            ("active", "active", future),
            ("suspended", "suspended", future),
            ("expired", "active", past),
            ("unknown", "unexpected", future),
        )
        for index, (email, status, expiry) in enumerate(records, start=10):
            cols.admins.documents.append({
                "_id": ObjectId(f"65a0000000000000000000{index:02d}"),
                "name": email,
                "email": f"{email}@example.test",
                "status": status,
                "subscription_expires_at": expiry,
            })

        response = await self._request(app, "GET", "/admins", self.superadmin_token)
        expired_only = await self._request(
            app, "GET", "/admins?status=expired", self.superadmin_token
        )
        self.assertEqual(response.status_code, 200)
        statuses = {
            item["name"]: item["status"]
            for item in response.json()
            if item["name"] in {name for name, _, _ in records}
        }
        self.assertEqual(
            statuses,
            {
                "pending": "pending",
                "active": "active",
                "suspended": "suspended",
                "expired": "expired",
                "unknown": "active",
            },
        )
        self.assertEqual(
            {item["status"] for item in expired_only.json()},
            {"expired"},
        )

    async def test_subscription_me_has_status_expiry_and_days_left(self):
        app, cols = self._app()
        active = await self._request(
            app, "GET", "/subscription/me", self.admin_token
        )
        self.assertEqual(active.status_code, 200)
        self.assertEqual(active.json()["status"], "active")
        self.assertIn("expires_at", active.json())
        self.assertIsInstance(active.json()["days_left"], int)

        cols.admins.documents[0]["subscription_expires_at"] = (
            self.now - timedelta(days=1)
        )
        expired = await self._request(
            app, "GET", "/subscription/me", self.admin_token
        )
        self.assertEqual(expired.json()["status"], "expired")
        self.assertEqual(expired.json()["days_left"], 0)

    async def test_superadmin_stats_return_tenant_specific_cow_and_eleveur_counts(self):
        app, cols = self._app()
        other_admin_id = ObjectId("65a000000000000000000011")
        cols.admins.documents.append({
            "_id": other_admin_id,
            "name": "Other",
            "email": "other-stats@example.test",
            "status": "active",
            "subscription_expires_at": self.now + timedelta(days=10),
        })
        cols.eleveurs.documents.append({
            "_id": ObjectId("65a000000000000000000012"),
            "admin_id": self.admin_id,
            "name": "Second farmer",
        })
        cols.eleveurs.documents.append({
            "_id": ObjectId("65a000000000000000000013"),
            "admin_id": other_admin_id,
            "name": "Other farmer",
        })
        cols.profiles.documents.extend([
            {
                "_id": ObjectId("65a000000000000000000014"),
                "admin_id": self.admin_id,
                "cow_id": "COW-01",
            },
            {
                "_id": ObjectId("65a000000000000000000015"),
                "admin_id": other_admin_id,
                "cow_id": "COW-02",
            },
        ])

        response = await self._request(
            app, "GET", "/superuser/admins", self.superadmin_token
        )
        self.assertEqual(response.status_code, 200, response.text)
        admins = {item["id"]: item for item in response.json()}
        self.assertEqual(admins[str(self.admin_id)]["eleveurs_count"], 2)
        self.assertEqual(admins[str(self.admin_id)]["cows_count"], 1)
        self.assertEqual(admins[str(other_admin_id)]["eleveurs_count"], 1)
        self.assertEqual(admins[str(other_admin_id)]["cows_count"], 1)

    async def test_password_change_gate_exempts_only_me_and_change_password(self):
        app, cols = self._app()
        cols.admins.documents[0]["must_change_password"] = True
        me = await self._request(app, "GET", "/auth/me", self.admin_token)
        blocked = await self._request(app, "GET", "/subscription/me", self.admin_token)
        with patch("app.routers.auth.verify_password_async", new=AsyncMock(return_value=True)), \
             patch("app.routers.auth.hash_password_async", new=AsyncMock(return_value="updated-hash")):
            changed = await self._request(
                app,
                "POST",
                "/auth/change-password",
                self.admin_token,
                {"current_password": "oldpass", "new_password": "newpass123"},
            )
        self.assertEqual(me.status_code, 200)
        self.assertEqual(blocked.status_code, 403)
        self.assertEqual(blocked.json()["error"], "password_change_required")
        self.assertEqual(changed.status_code, 200)

    async def test_superadmin_password_change_gate_and_eleveur_role_rejection(self):
        app, cols = self._app()
        cols.superadmins.documents[0]["must_change_password"] = True
        me = await self._request(app, "GET", "/auth/me", self.superadmin_token)
        blocked = await self._request(app, "GET", "/admins", self.superadmin_token)
        with patch("app.routers.auth.verify_password_async", new=AsyncMock(return_value=True)), \
             patch("app.routers.auth.hash_password_async", new=AsyncMock(return_value="updated-hash")):
            changed = await self._request(
                app,
                "POST",
                "/auth/change-password",
                self.superadmin_token,
                {"current_password": "oldpass", "new_password": "newpass123"},
            )
            farmer_change = await self._request(
                app,
                "POST",
                "/auth/change-password",
                self.eleveur_token,
                {"current_password": "oldpass", "new_password": "newpass123"},
            )
        self.assertEqual(me.status_code, 200)
        self.assertEqual(blocked.status_code, 403)
        self.assertEqual(blocked.json()["error"], "password_change_required")
        self.assertEqual(changed.status_code, 200)
        self.assertEqual(farmer_change.status_code, 403)
        self.assertEqual(me.json()["username"], "root-user")
        self.assertEqual(me.json()["email"], "root@example.test")

    async def test_subscription_request_is_rejected_when_another_is_pending(self):
        app, _ = self._app()
        response = await self._request(
            app,
            "POST",
            "/subscription/requests",
            self.admin_token,
            {"message": "Another renewal"},
        )
        self.assertEqual(response.status_code, 400)
        self.assertEqual(response.json()["error"], "request_pending")

    async def test_expired_business_subscription_blocks_admin_and_eleveur(self):
        app, cols = self._app()
        cols.admins.documents[0]["subscription_expires_at"] = self.now - timedelta(days=1)
        @app.get("/test-business")
        async def test_business(actor=Depends(get_actor)):
            return {"role": actor["role"]}

        expired_admin = await self._request(app, "GET", "/test-business", self.admin_token)
        expired_eleveur = await self._request(app, "GET", "/test-business", self.eleveur_token)
        self.assertEqual(expired_admin.status_code, 402)
        self.assertEqual(expired_admin.json()["error"], "subscription_expired")
        self.assertEqual(expired_eleveur.status_code, 402)

    def test_password_verification_supports_standard_bcrypt_hashes(self):
        password = b"team-created-password"
        stored_hash = bcrypt.hashpw(password, bcrypt.gensalt(rounds=4)).decode("ascii")
        self.assertTrue(verify_password(password.decode("ascii"), stored_hash))


if __name__ == "__main__":
    unittest.main()
