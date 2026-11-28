import asyncio
import contextlib
import logging
import re
import unicodedata
from contextlib import asynccontextmanager

from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse
from pymongo import AsyncMongoClient
from pymongo.errors import PyMongoError
from starlette.exceptions import HTTPException as StarletteHTTPException
from fastapi.exceptions import RequestValidationError

from app.config import settings
from app.db import Cols, adopt_orphans, ensure_index
from app.ingest.consumer import run_queue
from app.ingest.handlers import handle_daily, handle_dispatch, handle_realtime
from app.jobs.appetite import appetite_scheduler
from app.routers import (
    admin_management,
    alerts,
    auth,
    cows,
    eleveurs,
    feeders,
    invites,
    profiles,
    requests,
    subscription,
    superuser,
    tasks,
    ws,
)
from app.security import (
    ensure_bootstrap_superadmin,
    ensure_default_admin,
    migrate_legacy_superusers,
)

log = logging.getLogger(__name__)


@asynccontextmanager
async def lifespan(app: FastAPI):
    client = None
    try:
        client = AsyncMongoClient(settings.mongo_uri, tz_aware=True)
        cols = Cols(client[settings.mongo_db])
        app.state.cols = cols
        await ensure_index(cols)
        await migrate_legacy_superusers(cols)
        await ensure_bootstrap_superadmin(cols)
        default_admin_id = await ensure_default_admin(cols)
        if default_admin_id is not None:
            await adopt_orphans(cols, default_admin_id)
    except PyMongoError as error:
        log.error(
            "superadmin account present: unknown; bootstrap: skipped "
            "(MongoDB unavailable)."
        )
        log.error(
            "MongoDB startup/bootstrap failed (%s); check MONGO_URI, MONGO_DB, "
            "and network access.",
            type(error).__name__,
        )
        if client is not None:
            await client.close()
        raise RuntimeError(
            "MongoDB startup failed; check MONGO_URI, MONGO_DB, and network access."
        ) from None
    queues = [(settings.daily_queue, handle_daily),
              (settings.realtime_queue, handle_realtime),
              (settings.dispatch_queue, handle_dispatch)]
    tasks = [asyncio.create_task(run_queue(q, h, cols)) for q, h in queues if q]
    if settings.eod_enabled:
        tasks.append(asyncio.create_task(appetite_scheduler(cols)))
    yield
    for t in tasks:
        t.cancel()
    for t in tasks:
        with contextlib.suppress(asyncio.CancelledError):
            await t
    await client.close()


app = FastAPI(lifespan=lifespan)

_FRENCH_ERRORS = {
    "Not authenticated": "Authentification requise.",
    "Invalid or expired token": "Le jeton est invalide ou a expiré.",
    "Invalid token": "Le jeton est invalide.",
    "Invalid email or password": "Adresse e-mail ou mot de passe invalide.",
    "Invalid username or password": "Nom d’utilisateur ou mot de passe invalide.",
    "Invalid current password": "Le mot de passe actuel est invalide.",
    "QR code not found": "Code QR introuvable.",
    "QR code expired, ask your admin for a new one": "Le code QR a expiré. Demandez-en un nouveau à votre administrateur.",
    "QR code already used": "Ce code QR a déjà été utilisé.",
    "Name does not match": "Le nom ne correspond pas au compte.",
    "Too many requests": "Trop de requêtes. Veuillez réessayer plus tard.",
}


def _error_code(detail: str) -> str:
    normalized = unicodedata.normalize("NFKD", detail).encode("ascii", "ignore").decode()
    return re.sub(r"[^a-z0-9]+", "_", normalized.lower()).strip("_") or "request_failed"


@app.exception_handler(StarletteHTTPException)
async def http_error(_: Request, exc: StarletteHTTPException):
    if isinstance(exc.detail, dict):
        return JSONResponse(exc.detail, status_code=exc.status_code)
    raw_detail = str(exc.detail)
    detail = _FRENCH_ERRORS.get(raw_detail, "La requête n’a pas pu être traitée.")
    return JSONResponse(
        {"error": _error_code(raw_detail), "detail": detail},
        status_code=exc.status_code,
    )


@app.exception_handler(RequestValidationError)
async def validation_error(_: Request, exc: RequestValidationError):
    _ = exc
    return JSONResponse(
        {"error": "validation_error", "detail": "Les données fournies sont invalides."},
        status_code=422,
    )


app.include_router(cows.router)
app.include_router(auth.router)
app.include_router(requests.router)
app.include_router(invites.router)
app.include_router(eleveurs.router)
app.include_router(tasks.router)
app.include_router(profiles.router)
app.include_router(alerts.router)
app.include_router(admin_management.router)
app.include_router(subscription.router)
app.include_router(superuser.router)
app.include_router(ws.router)
app.include_router(feeders.router)
