from datetime import datetime, timezone

from fastapi import APIRouter, Depends, HTTPException, Request
from pydantic import BaseModel, Field

from app.deps import admin_only


router = APIRouter(prefix="/feeders", tags=["feeders"])


class RefillIn(BaseModel):
    quantity_g: float = Field(gt=0, le=1_000_000)


def _feeder_out(feeder: dict) -> dict:
    return {
        "id": str(feeder["_id"]),
        "name": feeder.get("name", str(feeder["_id"])),
        "capacity_g": feeder.get("capacity_g", 0),
        "current_quantity_g": feeder.get("current_quantity_g", 0),
        "online": feeder.get("online", False),
        "visits_today": feeder.get("visits_today", 0),
        "cows_today": feeder.get("cows_today", 0),
        "last_refill_at": feeder.get("last_refill_at"),
        "current_cow_id": feeder.get("current_cow_id"),
    }


@router.get("")
async def list_feeders(
    request: Request,
    admin: dict = Depends(admin_only),
):
    cursor = request.app.state.cols.feeders.find({"admin_id": admin["id"]}).sort("_id", 1)
    return [_feeder_out(feeder) async for feeder in cursor]


@router.post("/{feeder_id}/refill")
async def refill_feeder(
    feeder_id: str,
    body: RefillIn,
    request: Request,
    admin: dict = Depends(admin_only),
):
    cols = request.app.state.cols
    feeder = await cols.feeders.find_one(
        {"_id": feeder_id, "admin_id": admin["id"]}
    )
    if feeder is None:
        raise HTTPException(404, "Feeder not found")

    capacity = float(feeder.get("capacity_g", 0))
    current = float(feeder.get("current_quantity_g", 0))
    new_quantity = current + body.quantity_g
    if new_quantity > capacity:
        raise HTTPException(422, "Refill exceeds feeder capacity")

    now = datetime.now(timezone.utc)
    await cols.feeders.update_one(
        {"_id": feeder_id, "admin_id": admin["id"]},
        {"$set": {
            "current_quantity_g": new_quantity,
            "last_refill_at": now,
        }},
    )
    return {"ok": True, "current_quantity_g": new_quantity}
