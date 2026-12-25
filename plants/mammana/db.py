"""
plants/mammana/db.py — Isolated SQLite WAL database and config/settings helpers
for Castellare Mammana (PCLM - Castellamare del Golfo, VCOM 2171130).
"""

import json
import logging
import os
import re
import sqlite3
from datetime import datetime
from pathlib import Path
from typing import Any, Optional

logger = logging.getLogger(__name__)

PLANT_DIR = Path(__file__).resolve().parent
ROOT = PLANT_DIR.parent.parent
CONFIG_PATH = PLANT_DIR / "config.json"
SETTINGS_PATH = PLANT_DIR / "settings.json"
DB_PATH = ROOT / "db" / "mammana_data.db"

DEFAULT_SETTINGS: dict[str, Any] = {
    "thresholds": {
        "ac_drop_below_pct": 45.0,
        "ac_warn_below_pct": 20.0,
        "ac_crit_passes": 2,
        "min_poa": 50.0,
        "standard_grid_limit_pct": 100.0,
        "cooldown_minutes": 120,
    },
    "telegram": {
        "enabled": True,
        "bot_username": "Mammana_bot",
        "bot_token": "",
        "chat_id": "",
        "personal_id": "",
    },
    "alert_preferences": {
        "plant_outage": {"dashboard": True, "telegram": True},
        "cabin_offline": {"dashboard": True, "telegram": True},
        "inverter_trip": {"dashboard": True, "telegram": True},
        "ac_drop": {"dashboard": True, "telegram": True},
        "comm_lost": {"dashboard": True, "telegram": False},
        "grid_limit_change": {"dashboard": True, "telegram": True},
        "recovery": {"telegram": True},
    },
}


def deep_merge(base: dict, patch: dict) -> dict:
    out = dict(base)
    for k, v in patch.items():
        if isinstance(v, dict) and isinstance(out.get(k), dict):
            out[k] = deep_merge(out[k], v)
        else:
            out[k] = v
    return out


def load_config() -> dict:
    return json.loads(CONFIG_PATH.read_text(encoding="utf-8"))


def load_settings() -> dict:
    if SETTINGS_PATH.exists():
        try:
            raw = json.loads(SETTINGS_PATH.read_text(encoding="utf-8"))
            merged = deep_merge(DEFAULT_SETTINGS, raw)
        except Exception as exc:
            logger.warning(f"[MAMMANA] Failed reading settings.json: {exc}")
            merged = json.loads(json.dumps(DEFAULT_SETTINGS))
    else:
        merged = json.loads(json.dumps(DEFAULT_SETTINGS))

    tg = merged.setdefault("telegram", {})
    if not (tg.get("bot_token") or "").strip():
        env_tok = os.environ.get("MAMMANA_TG_BOT_TOKEN", "").strip()
        if env_tok:
            tg["bot_token"] = env_tok
    if not (tg.get("chat_id") or "").strip():
        env_cid = os.environ.get("MAMMANA_TG_CHAT_ID", "").strip()
        if env_cid:
            tg["chat_id"] = env_cid
    return merged


def get_vcom_credentials() -> tuple[str, str]:
    """Return (username, password) from gitignored settings.json, env vars, or legacy config.json."""
    settings = load_settings()
    vcom = settings.get("vcom") if isinstance(settings.get("vcom"), dict) else {}
    user = (vcom.get("username") or "").strip() or os.environ.get("MAMMANA_VCOM_USER", "").strip()
    pwd = (vcom.get("password") or "").strip() or os.environ.get("MAMMANA_VCOM_PASS", "").strip()
    if not user or not pwd:
        cfg = load_config()
        if not user:
            user = str(cfg.get("username") or "").strip()
        if not pwd:
            pwd = str(cfg.get("password") or "").strip()
    return user, pwd


def save_settings(patch: dict) -> dict:
    current = load_settings()
    merged = deep_merge(current, patch)
    th = merged.get("thresholds", {})
    if isinstance(th, dict):
        if "ac_drop_below_pct" in th:
            try:
                th["ac_drop_below_pct"] = round(min(94.0, max(5.0, float(th["ac_drop_below_pct"]))), 1)
            except (TypeError, ValueError):
                th["ac_drop_below_pct"] = 45.0
        if "ac_warn_below_pct" in th:
            try:
                th["ac_warn_below_pct"] = round(min(90.0, max(5.0, float(th["ac_warn_below_pct"]))), 1)
            except (TypeError, ValueError):
                th["ac_warn_below_pct"] = 20.0
        if "ac_crit_passes" in th:
            try:
                th["ac_crit_passes"] = min(10, max(1, int(round(float(th["ac_crit_passes"])))))
            except (TypeError, ValueError):
                th["ac_crit_passes"] = 2
        if "min_poa" in th:
            try:
                th["min_poa"] = round(min(500.0, max(5.0, float(th["min_poa"]))), 1)
            except (TypeError, ValueError):
                th["min_poa"] = 50.0
        if "standard_grid_limit_pct" in th:
            try:
                th["standard_grid_limit_pct"] = round(min(100.0, max(10.0, float(th["standard_grid_limit_pct"]))), 1)
            except (TypeError, ValueError):
                th["standard_grid_limit_pct"] = 100.0
        if "cooldown_minutes" in th:
            try:
                th["cooldown_minutes"] = min(1440, max(5, int(round(float(th["cooldown_minutes"])))))
            except (TypeError, ValueError):
                th["cooldown_minutes"] = 120

    SETTINGS_PATH.write_text(json.dumps(merged, indent=2), encoding="utf-8")
    return merged


def get_serial_to_inv_map() -> dict[str, str]:
    cfg = load_config()
    mapping: dict[str, str] = {}
    for tx in cfg.get("transformers", []):
        for inv in tx.get("inverters", []):
            mapping[inv["serial"].upper()] = inv["id"]
    return mapping


def get_all_inverters_flat() -> list[dict]:
    cfg = load_config()
    items = []
    for tx in cfg.get("transformers", []):
        for inv in tx.get("inverters", []):
            items.append({**inv, "tx": tx["id"], "tx_name": tx["name"]})
    return items


def parse_italian_number(val: Any) -> Optional[float]:
    if val is None:
        return None
    if isinstance(val, (int, float)):
        try:
            f = float(val)
            return None if (f != f) else f
        except Exception:
            return None
    s = str(val).strip()
    if not s or s in ("-", "—", "–", "n/a", "N/A", "--", "nan", "NaN"):
        return None
    # VCOM Italian format: "54.440,26" -> 54440.26
    s_clean = s.replace(" ", "")
    if "," in s_clean and "." in s_clean:
        s_clean = s_clean.replace(".", "").replace(",", ".")
    elif "," in s_clean:
        s_clean = s_clean.replace(",", ".")
    try:
        return float(s_clean)
    except ValueError:
        return None


def normalize_ora(ora_raw: Any) -> str:
    """Convert '12.25' or '12:25' or '0.00' into 'HH:MM'."""
    s = str(ora_raw or "").strip()
    m = re.match(r"^(\d{1,2})[.:](\d{2})", s)
    if m:
        return f"{int(m.group(1)):02d}:{m.group(2)}"
    return s


def _connect() -> sqlite3.Connection:
    DB_PATH.parent.mkdir(parents=True, exist_ok=True)
    con = sqlite3.connect(str(DB_PATH), timeout=60)
    con.execute("PRAGMA journal_mode=WAL")
    con.execute("PRAGMA synchronous=NORMAL")
    con.execute("PRAGMA busy_timeout=60000")
    return con


def init_db() -> None:
    con = _connect()
    try:
        con.execute("""
            CREATE TABLE IF NOT EXISTS metric_series (
                date TEXT NOT NULL,
                metric TEXT NOT NULL,
                ora TEXT NOT NULL,
                col TEXT NOT NULL,
                value REAL,
                PRIMARY KEY (date, metric, ora, col)
            )
        """)
        con.execute("CREATE INDEX IF NOT EXISTS idx_mammana_metric_date ON metric_series (date, metric)")
        con.execute("""
            CREATE TABLE IF NOT EXISTS snapshots (
                date TEXT PRIMARY KEY,
                updated_at TEXT NOT NULL,
                payload_json TEXT NOT NULL
            )
        """)
        con.execute("""
            CREATE TABLE IF NOT EXISTS extraction_status (
                date TEXT NOT NULL,
                metric TEXT NOT NULL,
                status TEXT NOT NULL,
                rows INTEGER DEFAULT 0,
                updated_at TEXT NOT NULL,
                PRIMARY KEY (date, metric)
            )
        """)
        con.execute("""
            CREATE TABLE IF NOT EXISTS alarm_state (
                alarm_id TEXT PRIMARY KEY,
                state_json TEXT NOT NULL
            )
        """)
        con.execute("""
            CREATE TABLE IF NOT EXISTS alarm_history (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                date TEXT NOT NULL,
                alarm_id TEXT NOT NULL,
                inverter TEXT,
                type TEXT,
                severity TEXT,
                trip_time TEXT,
                recovery_time TEXT,
                message TEXT
            )
        """)
        con.execute("CREATE INDEX IF NOT EXISTS idx_mammana_hist_date ON alarm_history (date)")
        con.commit()
    finally:
        con.close()


def _canonical_col_name(metric: str, header: str, serial_map: dict[str, str]) -> str:
    h = header.strip()
    if metric == "Potenza AC":
        m = re.search(r"(ES\d+)", h.upper())
        if m and m.group(1) in serial_map:
            return serial_map[m.group(1)]
        return h
    if metric == "Irraggiamento":
        m = re.search(r"\(([^)]+)\)", h)
        if m:
            return m.group(1).strip()
        return h
    return h


def save_metric_rows(date_str: str, metric: str, headers: list[str], rows: list[list[Any]]) -> int:
    """Save extracted table (headers + raw row lists) into metric_series.
    Returns number of non-empty data points written.
    """
    init_db()
    if not headers or not rows:
        return 0

    serial_map = get_serial_to_inv_map()
    col_names = [_canonical_col_name(metric, h, serial_map) for h in headers]

    batch = []
    for row in rows:
        if not row:
            continue
        ora = normalize_ora(row[0])
        if not ora or not re.match(r"^\d{2}:\d{2}$", ora):
            continue
        for idx in range(1, min(len(col_names), len(row))):
            val = parse_italian_number(row[idx])
            if val is None:
                continue
            # Convert Potenza AC from Watts (VCOM unit [W]) to kW
            if metric == "Potenza AC" and "[W]" in headers[idx]:
                val = round(val / 1000.0, 4)
            else:
                val = round(val, 4)
            batch.append((date_str, metric, ora, col_names[idx], val))

    if not batch:
        return 0

    con = _connect()
    try:
        con.executemany(
            "INSERT OR REPLACE INTO metric_series (date, metric, ora, col, value) VALUES (?, ?, ?, ?, ?)",
            batch,
        )
        con.commit()
    finally:
        con.close()
    return len(batch)


def save_extraction_status(date_str: str, metric: str, status: str, rows: int = 0) -> None:
    init_db()
    now_iso = datetime.now().isoformat(timespec="seconds")
    con = _connect()
    try:
        con.execute(
            "INSERT OR REPLACE INTO extraction_status (date, metric, status, rows, updated_at) VALUES (?, ?, ?, ?, ?)",
            (date_str, metric, status, int(rows), now_iso),
        )
        con.commit()
    finally:
        con.close()


def get_extraction_status(date_str: str) -> dict[str, dict]:
    init_db()
    con = _connect()
    try:
        cur = con.execute(
            "SELECT metric, status, rows, updated_at FROM extraction_status WHERE date = ?",
            (date_str,),
        )
        return {
            metric: {"status": status, "rows": rows, "updated_at": updated_at}
            for metric, status, rows, updated_at in cur.fetchall()
        }
    finally:
        con.close()


def get_last_sync_timestamp() -> Optional[str]:
    """Return newest ISO updated_at across extraction_status and snapshots."""
    init_db()
    con = _connect()
    try:
        row = con.execute(
            "SELECT MAX(ts) FROM ("
            "  SELECT MAX(updated_at) AS ts FROM extraction_status "
            "  UNION ALL "
            "  SELECT MAX(updated_at) AS ts FROM snapshots"
            ")"
        ).fetchone()
        return row[0] if (row and row[0]) else None
    finally:
        con.close()


def get_metric_table(date_str: str, metric: str) -> dict[str, dict[str, float]]:
    """Return {ora: {col: value}} ordered by ora."""
    init_db()
    con = _connect()
    try:
        cur = con.execute(
            "SELECT ora, col, value FROM metric_series WHERE date = ? AND metric = ? ORDER BY ora ASC",
            (date_str, metric),
        )
        table: dict[str, dict[str, float]] = {}
        for ora, col, value in cur.fetchall():
            table.setdefault(ora, {})[col] = value
        return table
    finally:
        con.close()


def get_available_dates() -> list[str]:
    init_db()
    con = _connect()
    try:
        cur = con.execute(
            "SELECT DISTINCT date FROM snapshots "
            "UNION SELECT DISTINCT date FROM metric_series "
            "ORDER BY date DESC"
        )
        return [r[0] for r in cur.fetchall() if r[0]]
    finally:
        con.close()


def save_snapshot(date_str: str, payload: dict) -> None:
    init_db()
    now_iso = datetime.now().isoformat(timespec="seconds")
    con = _connect()
    try:
        con.execute(
            "INSERT OR REPLACE INTO snapshots (date, updated_at, payload_json) VALUES (?, ?, ?)",
            (date_str, now_iso, json.dumps(payload, ensure_ascii=False)),
        )
        con.commit()
    finally:
        con.close()


def load_snapshot(date_str: Optional[str] = None) -> Optional[dict]:
    init_db()
    con = _connect()
    try:
        if date_str:
            row = con.execute("SELECT payload_json FROM snapshots WHERE date = ?", (date_str,)).fetchone()
            return json.loads(row[0]) if row else None

        # Prefer the newest date that actually has production data (>0 kWh)
        rows = con.execute("SELECT date, payload_json FROM snapshots ORDER BY date DESC LIMIT 14").fetchall()
        if not rows:
            return None
        first_payload = json.loads(rows[0][1])
        first_mh = first_payload.get("macro_health") or {}
        first_kwh = first_mh.get("daily_energy_kwh") or 0.0
        # Sun already up with 0 kWh = blackout day: show it, never fall back to yesterday.
        min_poa = float((first_payload.get("thresholds") or {}).get("min_poa") or 50.0)
        sun_up = (first_mh.get("poa_peak_wm2") or 0.0) >= min_poa
        if first_kwh > 0 or sun_up:
            return first_payload
        for _, p_json in rows[1:]:
            p = json.loads(p_json)
            if ((p.get("macro_health") or {}).get("daily_energy_kwh") or 0.0) > 0:
                return p
        return first_payload
    finally:
        con.close()


def get_inverter_series(date_str: str, inv_id: str) -> dict:
    """Return 5-min aligned intraday AC power series for a single inverter."""
    init_db()
    con = _connect()
    try:
        cur = con.execute(
            "SELECT ora, value FROM metric_series WHERE date = ? AND metric = 'Potenza AC' AND col = ? ORDER BY ora ASC",
            (date_str, inv_id),
        )
        rows = cur.fetchall()
        poa_rows = con.execute(
            "SELECT ora, value FROM metric_series WHERE date = ? AND metric = 'Potenza attiva' AND col LIKE '%POA%' ORDER BY ora ASC",
            (date_str,),
        ).fetchall()
        poa_map = {ora: val for ora, val in poa_rows}
        return {
            "ora": [r[0] for r in rows],
            "ac_kw": [round(r[1], 2) if r[1] is not None else None for r in rows],
            "poa_wm2": [round(poa_map[r[0]], 1) if r[0] in poa_map and poa_map[r[0]] is not None else None for r in rows],
        }
    finally:
        con.close()


def load_alarm_state() -> dict[str, dict]:
    init_db()
    con = _connect()
    try:
        cur = con.execute("SELECT alarm_id, state_json FROM alarm_state")
        out = {}
        for aid, s_json in cur.fetchall():
            try:
                out[aid] = json.loads(s_json)
            except Exception:
                pass
        return out
    finally:
        con.close()


def save_alarm_state(state: dict[str, dict]) -> None:
    init_db()
    con = _connect()
    try:
        con.execute("DELETE FROM alarm_state")
        if state:
            con.executemany(
                "INSERT OR REPLACE INTO alarm_state (alarm_id, state_json) VALUES (?, ?)",
                [(aid, json.dumps(val, ensure_ascii=False)) for aid, val in state.items()],
            )
        con.commit()
    finally:
        con.close()


def append_alarm_history(date_str: str, alarm: dict) -> None:
    init_db()
    con = _connect()
    try:
        con.execute(
            "INSERT INTO alarm_history (date, alarm_id, inverter, type, severity, trip_time, recovery_time, message) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
            (
                date_str,
                alarm.get("id", ""),
                alarm.get("inverter", ""),
                alarm.get("type", ""),
                alarm.get("severity", "yellow"),
                alarm.get("trip_time", ""),
                alarm.get("recovery_time", ""),
                alarm.get("message", ""),
            ),
        )
        con.commit()
    finally:
        con.close()


def get_alarm_history(date_str: Optional[str] = None, limit: int = 100) -> list[dict]:
    init_db()
    con = _connect()
    try:
        if date_str:
            cur = con.execute(
                "SELECT date, alarm_id, inverter, type, severity, trip_time, recovery_time, message "
                "FROM alarm_history WHERE date = ? ORDER BY id DESC LIMIT ?",
                (date_str, limit),
            )
        else:
            cur = con.execute(
                "SELECT date, alarm_id, inverter, type, severity, trip_time, recovery_time, message "
                "FROM alarm_history ORDER BY id DESC LIMIT ?",
                (limit,),
            )
        return [
            {
                "date": r[0],
                "id": r[1],
                "inverter": r[2],
                "type": r[3],
                "severity": r[4],
                "trip_time": r[5],
                "recovery_time": r[6],
                "message": r[7],
            }
            for r in cur.fetchall()
        ]
    finally:
        con.close()
