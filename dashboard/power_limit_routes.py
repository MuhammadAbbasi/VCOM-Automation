"""
power_limit_routes.py — Active Power Limit (PPC) from the three Logger4000s.

Data arrives over MQTT (topic telemetry/plant/power_limit, sent every 15 min by
the gateway PC "18 - Logger4000 Power Limit/power_limit_sync.py") and is stored
by tracker_testing/receiver.py in  db/power_limit.json  (latest + events).

Routes:
  GET /api/power_limit   → {"latest": {...}, "events": [...], "received_at": ..., "stale": bool}
"""

import json
from datetime import datetime
from pathlib import Path

from fastapi import APIRouter, Depends, HTTPException, Request

ROOT = Path(__file__).resolve().parent.parent
STATE_FILE = ROOT / "db" / "power_limit.json"
STALE_AFTER_S = 40 * 60          # readings every 15 min → stale after ~2.5 missed readings


async def check_auth(request: Request):
    from dashboard.app import is_authenticated
    if not is_authenticated(request):
        raise HTTPException(status_code=401, detail="Unauthorized")


router = APIRouter(prefix="/api", tags=["power-limit"], dependencies=[Depends(check_auth)])


@router.get("/power_limit")
async def get_power_limit():
    if not STATE_FILE.exists():
        return {"latest": None, "events": [], "received_at": None, "stale": True}
    try:
        state = json.loads(STATE_FILE.read_text(encoding="utf-8"))
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"power_limit.json unreadable: {e}")
    received = state.get("received_at")
    age = (datetime.now() - datetime.fromisoformat(received)).total_seconds() if received else None
    state["stale"] = age is None or age > STALE_AFTER_S
    state["age_s"] = None if age is None else int(age)
    state["events"] = state.get("events", [])[:30]
    return state
