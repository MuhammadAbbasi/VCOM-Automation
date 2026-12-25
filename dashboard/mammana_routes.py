"""
dashboard/mammana_routes.py — FastAPI routes for Castellare Mammana (VCOM 2171130).
"""

import asyncio
import subprocess
import sys
from datetime import datetime
from pathlib import Path
from typing import Optional

from fastapi import APIRouter, BackgroundTasks, HTTPException, Query, Request
from fastapi.responses import FileResponse, JSONResponse, RedirectResponse

from plants.mammana.analyzer import analyze_date
from plants.mammana.db import (
    get_available_dates,
    get_extraction_status,
    get_inverter_series,
    get_last_sync_timestamp,
    get_metric_table,
    load_config,
    load_settings,
    load_snapshot,
    save_settings,
)
from plants.mammana.telegram_alerts import send_test_message

DASHBOARD_DIR = Path(__file__).resolve().parent
STATIC_DIR = DASHBOARD_DIR / "static"
ROOT = DASHBOARD_DIR.parent
BUSY_FLAG = ROOT / ".mammana_extraction_busy"

router = APIRouter(tags=["mammana"])


def _check_auth(request: Request) -> bool:
    from dashboard.app import is_authenticated
    return is_authenticated(request)


def _require_auth(request: Request) -> None:
    if not _check_auth(request):
        raise HTTPException(status_code=401, detail="Unauthorized")


def _sync_freshness(stale_after_seconds: int = 40 * 60) -> dict:
    last_sync_at = get_last_sync_timestamp()
    age_seconds: Optional[int] = None
    if last_sync_at:
        try:
            dt = datetime.fromisoformat(str(last_sync_at))
            age_seconds = max(0, int((datetime.now() - dt).total_seconds()))
        except Exception:
            age_seconds = None
    stale = (age_seconds is None) or (age_seconds > stale_after_seconds)
    return {
        "last_sync_at": last_sync_at,
        "age_seconds": age_seconds,
        "stale": stale,
    }


@router.get("/mammana")
async def mammana_dashboard(request: Request):
    if not _check_auth(request):
        return RedirectResponse(url="/login", status_code=307)
    return FileResponse(str(STATIC_DIR / "mammana.html"))


@router.get("/api/mammana/state")
async def api_mammana_state(request: Request, date: Optional[str] = Query(None)):
    _require_auth(request)
    cfg = load_config()
    dates = await asyncio.to_thread(get_available_dates)
    snap = await asyncio.to_thread(load_snapshot, date)
    fresh = await asyncio.to_thread(_sync_freshness)
    selected_date = (snap or {}).get("date") or date or (dates[0] if dates else datetime.now().strftime("%Y-%m-%d"))
    return JSONResponse({
        "status": "success",
        "selected_date": selected_date,
        "available_dates": dates,
        "is_extracting": BUSY_FLAG.exists(),
        "last_sync_at": fresh["last_sync_at"],
        "age_seconds": fresh["age_seconds"],
        "stale": fresh["stale"],
        "plant_meta": {
            "plant_id": cfg["plant_id"],
            "name": cfg["name"],
            "vcom_name": cfg["vcom_name"],
            "vcom_system_id": cfg["vcom_system_id"],
            "vcom_code": cfg["vcom_code"],
            "location": cfg["location"],
            "capacity_kwp": cfg["capacity_kwp"],
            "inverter_model": cfg["inverter_model"],
            "inverter_rated_kw": cfg["inverter_rated_kw"],
            "total_inverters": cfg["total_inverters"],
            "layout_label": "4-6-6-4",
            "modules": cfg["modules"],
            "commissioning_date": cfg["commissioning_date"],
            "subdomain": cfg["subdomain"],
        },
        "extraction_status": await asyncio.to_thread(get_extraction_status, selected_date),
        "snapshot": snap,
    })


@router.get("/api/mammana/summary")
async def api_mammana_summary(request: Request):
    _require_auth(request)
    cfg = load_config()
    snap = await asyncio.to_thread(load_snapshot, None)
    fresh = await asyncio.to_thread(_sync_freshness)
    mh = (snap or {}).get("macro_health") or {}
    return JSONResponse({
        "status": "success",
        "plant_id": cfg["plant_id"],
        "name": cfg["name"],
        "vcom_system_id": cfg["vcom_system_id"],
        "capacity_kwp": cfg["capacity_kwp"],
        "active_power": round(mh.get("total_ac_power_kw", 0.0), 1),
        "daily_energy": round(mh.get("daily_energy_kwh", 0.0), 0),
        "peak_power": round(mh.get("peak_ac_kw", 0.0), 1),
        "poa_wm2": mh.get("poa_wm2"),
        "inverters_online": mh.get("online", 0),
        "total_inverters": cfg["total_inverters"],
        "latest_date": (snap or {}).get("date"),
        "eval_ora": (snap or {}).get("eval_ora"),
        "eval_mode": (snap or {}).get("eval_mode"),
        "last_sync_at": fresh["last_sync_at"],
        "age_seconds": fresh["age_seconds"],
        "stale": fresh["stale"],
    })


@router.get("/api/mammana/inverter/{inv_id}")
async def api_mammana_inverter(request: Request, inv_id: str, date: Optional[str] = Query(None)):
    _require_auth(request)
    snap = await asyncio.to_thread(load_snapshot, date)
    if not snap:
        raise HTTPException(status_code=404, detail="No snapshot available")
    d = snap.get("date")
    inv_info = (snap.get("inverters") or {}).get(inv_id)
    if not inv_info:
        raise HTTPException(status_code=404, detail=f"Inverter {inv_id} not found")
    series = await asyncio.to_thread(get_inverter_series, d, inv_id)
    return JSONResponse({
        "status": "success",
        "date": d,
        "inverter": inv_info,
        "series": series,
    })


@router.get("/api/mammana/heatmap")
async def api_mammana_heatmap(request: Request, date: Optional[str] = Query(None)):
    """Return 15-min (96-slot) AC Power heatmap matrix for the 20 inverters (TX1-01..TX4-04)."""
    _require_auth(request)
    cfg = load_config()
    snap = await asyncio.to_thread(load_snapshot, date)
    target_date = (snap or {}).get("date") or date or datetime.now().strftime("%Y-%m-%d")
    ac_tbl = await asyncio.to_thread(get_metric_table, target_date, "Potenza AC")

    slots = [f"{h:02d}:{m:02d}" for h in range(24) for m in (0, 15, 30, 45)]
    inv_order = [inv["id"] for tx in cfg.get("transformers", []) for inv in tx.get("inverters", [])]

    rows = []
    max_val = 0.0
    for iid in inv_order:
        vals = []
        for s in slots:
            hh, mm = int(s[:2]), int(s[3:])
            bucket = [f"{hh:02d}:{mm + off:02d}" for off in (0, 5, 10)]
            pts = [ac_tbl[b][iid] for b in bucket if b in ac_tbl and iid in ac_tbl[b] and ac_tbl[b][iid] is not None]
            v = round(sum(pts) / len(pts), 1) if pts else None
            if v is not None and v > max_val:
                max_val = v
            vals.append(v)
        rows.append({"id": iid, "values": vals})

    return JSONResponse({
        "status": "success",
        "date": target_date,
        "slots": slots,
        "rows": rows,
        "max_kw": round(max_val, 1) if max_val > 0 else 330.0,
    })


@router.get("/api/mammana/settings")
async def api_mammana_get_settings(request: Request):
    _require_auth(request)
    cfg = load_settings()
    # Mask bot token slightly? Keep editable safely by returning masked indicator + non-secret fields
    safe = dict(cfg)
    tg = dict(safe.get("telegram", {}))
    tok = tg.get("bot_token", "")
    tg["bot_token_configured"] = bool(tok)
    tg["bot_token"] = ""  # never expose full bot token back to frontend
    safe["telegram"] = tg
    return JSONResponse(safe)


@router.post("/api/mammana/settings")
async def api_mammana_update_settings(request: Request, background_tasks: BackgroundTasks):
    _require_auth(request)
    patch = await request.json()
    if not isinstance(patch, dict):
        return JSONResponse({"status": "error", "message": "Payload non valido"}, status_code=400)

    # Ignore blank bot_token so user doesn't overwrite stored token when saving thresholds
    if isinstance(patch.get("telegram"), dict) and not (patch["telegram"].get("bot_token") or "").strip():
        patch["telegram"].pop("bot_token", None)

    merged = save_settings(patch)

    def _reanalyze():
        snap = load_snapshot(None)
        if snap and snap.get("date"):
            analyze_date(snap["date"], send_alerts=False)

    background_tasks.add_task(_reanalyze)

    resp = dict(merged)
    tg = dict(resp.get("telegram", {}))
    tg["bot_token_configured"] = bool(tg.get("bot_token"))
    tg["bot_token"] = ""
    resp["telegram"] = tg
    return JSONResponse({"status": "success", "settings": resp})


@router.post("/api/mammana/telegram/discover")
async def api_mammana_tg_discover(request: Request):
    _require_auth(request)
    return JSONResponse({
        "ok": False,
        "chats": [],
        "message": "Usa /bind@Mammana_bot nel gruppo Telegram per collegare la chat (evita conflitti di polling con @Mammana_bot).",
    })


@router.post("/api/mammana/telegram/test")
async def api_mammana_tg_test(request: Request):
    _require_auth(request)
    snap = await asyncio.to_thread(load_snapshot, None)
    res = await asyncio.to_thread(send_test_message, None, snap)
    return JSONResponse(res, status_code=200 if res.get("ok") else 400)


@router.post("/api/mammana/extract")
async def api_mammana_extract(request: Request, date: Optional[str] = Query(None)):
    _require_auth(request)
    if BUSY_FLAG.exists():
        return JSONResponse({"status": "error", "message": "Estrazione Mammana già in corso."}, status_code=400)
    cmd = [sys.executable, "-u", str(ROOT / "plants" / "mammana" / "extractor.py"), "--once"]
    if date:
        cmd.extend(["--date", date])
    subprocess.Popen(
        cmd,
        cwd=str(ROOT),
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
        creationflags=subprocess.CREATE_NO_WINDOW if sys.platform == "win32" else 0,
    )
    return JSONResponse({"status": "success", "message": "Estrazione VCOM Mammana avviata."})
