"""
power_limit_routes.py — Active Power Limit (PPC) from the three Logger4000s.

Data arrives over MQTT (topic telemetry/plant/power_limit, sent every 15 min by
the gateway PC "18 - Logger4000 Power Limit/power_limit_sync.py") and is stored
by tracker_testing/receiver.py in  db/power_limit.json  (latest + events).

Routes:
  GET /api/power_limit   → {"latest": {...}, "events": [...], "received_at": ..., "stale": bool}
  GET /api/plant/live    → live AC power per inverter / TX / plant and the current of every
                           layout string (Logger4000, every minute, db/plant_live.json)
"""

import json
import re
from datetime import datetime
from pathlib import Path

from fastapi import APIRouter, Depends, HTTPException, Request

ROOT = Path(__file__).resolve().parent.parent
STATE_FILE = ROOT / "db" / "power_limit.json"
STALE_AFTER_S = 40 * 60          # readings every 15 min → stale after ~2.5 missed readings
LIVE_FILE = ROOT / "db" / "plant_live.json"
LIVE_STALE_AFTER_S = 5 * 60      # live readings every minute
LAYOUT_FILE = ROOT / "db" / "plant_layout_surveyed.json"
MAPPING_FILE = ROOT / "configuration" / "mppt_string_mapping.json"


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


# ── live plant data ──────────────────────────────────────────────────────────
_input_map = {"mtime": None, "map": {}}


def _string_inputs() -> dict:
    """layout string id → index 0-23 of the logger's String 1..24.

    Same rule the map uses for VCOM: the layout strings of MPPT n, sorted by id,
    take the non-reserve inputs of MPPT n in order; input k of MPPT n is the
    logger's String 2(n-1)+k."""
    mt = (LAYOUT_FILE.stat().st_mtime, MAPPING_FILE.stat().st_mtime if MAPPING_FILE.exists() else 0)
    if _input_map["mtime"] == mt:
        return _input_map["map"]
    layout = json.loads(LAYOUT_FILE.read_text(encoding="utf-8"))
    inputs = {}                                   # ("TX1-07", mppt) → [input_number, ...]
    if MAPPING_FILE.exists():
        for v in json.loads(MAPPING_FILE.read_text(encoding="utf-8")).get("col_to_info", {}).values():
            if not v.get("is_reserve"):
                inputs.setdefault((v["inverter_id"], int(v["mppt"])), []).append(int(v["input_number"]))
    groups = {}
    for st in layout.get("strings", []):
        m = re.search(r"MPPT(\d+)", st.get("mppt", ""))
        if m:
            groups.setdefault((st["inverter"].replace("-INV", "-"), int(m.group(1))), []).append(st["id"])
    out = {}
    for (inv, n), ids in groups.items():
        nums = sorted(inputs.get((inv, n), [1, 2]))
        for sid, k in zip(sorted(ids), nums):
            out[sid] = 2 * (n - 1) + k - 1
    _input_map.update(mtime=mt, map=out)
    return out


@router.get("/plant/live")
async def get_plant_live():
    if not LIVE_FILE.exists():
        return {"timestamp": None, "stale": True, "inverters": {}, "strings": {}, "tx": {}}
    try:
        raw = json.loads(LIVE_FILE.read_text(encoding="utf-8"))
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"plant_live.json unreadable: {e}")
    received = raw.get("received_at")
    age = (datetime.now() - datetime.fromisoformat(received)).total_seconds() if received else None
    inverters, tx = {}, {}
    for t in raw.get("transformers", []):
        invs = t.get("inverters", [])
        tx[t["tx"]] = {"kw": t.get("kw"), "error": t.get("error"),
                       "online": sum(1 for i in invs if i.get("online") and not i.get("err")),
                       "running": sum(1 for i in invs if i.get("run")), "inverters": len(invs)}
        for i in invs:
            inverters[f"{t['tx']}-INV{i['num']:02d}"] = {
                "kw": i.get("kw"), "pdc": i.get("pdc"), "st": i.get("st"), "run": i.get("run"),
                "online": bool(i.get("online")) and not i.get("err") and not t.get("error"), "a": i.get("a")}
    strings = {}
    for sid, idx in _string_inputs().items():
        a = (inverters.get(sid.rsplit("-", 1)[0]) or {}).get("a")
        if a and idx < len(a) and a[idx] is not None:
            strings[sid] = a[idx]
    return {"timestamp": raw.get("timestamp"), "received_at": received,
            "age_s": None if age is None else int(age),
            "stale": age is None or age > LIVE_STALE_AFTER_S,
            "total_kw": raw.get("total_kw"), "tx": tx, "inverters": inverters, "strings": strings}
