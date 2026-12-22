"""
processor_watchdog_final.py — VCOM Forensic Analysis (Memory-Efficient)

Analyzes extracted data without massive merges:
- Potenza_AC: Master time series (23,040 rows per day)
- Other metrics: Loaded as-needed for rule evaluation
- No full merges - lookups and comparisons only

Generates JSON snapshots (health flags) + optional CSV audit trails.
"""

import json
import logging
import os
import signal
import sys
import time
import re
from datetime import datetime
from pathlib import Path

import pandas as pd
import numpy as np
from watchdog.events import FileSystemEventHandler
from watchdog.observers import Observer
from mppt_dc_analyzer import analyze_dc_current
from logging.handlers import RotatingFileHandler

from db.snapshot_queue import shutdown_snapshot_worker
from db.db_manager import NumpyEncoder

# Ensure UTF-8 for console output on Windows
if sys.platform == "win32":
    if hasattr(sys.stdout, "reconfigure"):
        try:
            sys.stdout.reconfigure(encoding='utf-8')
            sys.stderr.reconfigure(encoding='utf-8')
        except Exception:
            pass

# ---------------------------------------------------------------------------
# Paths & Logging
# ---------------------------------------------------------------------------

ROOT = Path(__file__).resolve().parent
CONFIG_PATH = ROOT / "config.json"
DATA_DIR = ROOT / "extracted_data"
DATA_DIR.mkdir(parents=True, exist_ok=True)

# --- User Settings ---
USER_SETTINGS_PATH = ROOT / "user_settings.json"

DEFAULT_SETTINGS = {
    "collection_interval": 15,
    "thresholds": {
        "pr": {
            "green": 85.0,
            "yellow": 75.0
        },
        "temp": {
            "yellow": 40.0,
            "red": 45.0
        },
        "dc": {
            "morning_green": 10.0,
            "morning_yellow": 2.0,
            "afternoon_green": 5.0,
            "afternoon_yellow": 0.5
        },
        "ac": {
            "green": 5000.0,
            "yellow": 1000.0
        },
        "min_downtime_minutes": 9,
        "tracker_deviation": 5.0,
        "ac_drop_below_pct": 45.0,
        "ac_crit_passes": 2
    },
    "colors": {
        "green": "#10b981",
        "yellow": "#f59e0b",
        "red": "#ef4444",
        "grey": "#6b7280"
    },
    "telegram": {
        "enabled": False,
        "bot_token": "",
        "chat_id": "",
        "personal_id": ""
    },
    "odoo": {
        "enabled": False,
        "url": "http://localhost:8069",
        "db": "odoo_db",
        "user": "admin",
        "password": "api_password_or_key",
        "ticket_model": "helpdesk.ticket",
        "min_duration_minutes": 60,
        "assignments": {
            "TX1": 1,
            "TX2": 2,
            "TX3": 3,
            "DEFAULT": 1
        }
    },
    "alert_preferences": {
        "comm_lost": { "dashboard": True, "telegram": True },
        "plant_drop": { "dashboard": True, "telegram": True },
        "inverter_trip": { "dashboard": True, "telegram": True },
        "ac_drop": { "dashboard": True, "telegram": True },
        "low_pr": { "dashboard": True, "telegram": True },
        "crit_pr": { "dashboard": True, "telegram": True },
        "high_temp": { "dashboard": True, "telegram": True },
        "crit_temp": { "dashboard": True, "telegram": True },
        "dc_warning": { "dashboard": True, "telegram": True },
        "dc_critical": { "dashboard": True, "telegram": True },
        "iso_fault": { "dashboard": True, "telegram": True },
        "grid_limit_change": { "dashboard": True, "telegram": True },
        "tracker_comm": { "dashboard": True, "telegram": True },
        "mqtt_pulse": { "dashboard": True, "telegram": True },
        "recovery": { "telegram": True },
        "tracker_deviation": { "dashboard": True, "telegram": True }
    }
}

def load_user_settings() -> dict:
    if not USER_SETTINGS_PATH.exists():
        with open(USER_SETTINGS_PATH, "w", encoding="utf-8") as f:
            json.dump(DEFAULT_SETTINGS, f, indent=4)
        return DEFAULT_SETTINGS
    try:
        with open(USER_SETTINGS_PATH, "r", encoding="utf-8") as f:
            return json.load(f)
    except Exception as e:
        logger.error(f"Failed to load user settings: {e}. using defaults.")
        return DEFAULT_SETTINGS


def load_config() -> dict:
    """Load configuration from config.json."""
    if not CONFIG_PATH.exists():
        return {}
    with open(CONFIG_PATH, "r", encoding="utf-8") as f:
        return json.load(f)

LOG_PATH = ROOT / "logs" / "watchdog.log"
LOG_PATH.parent.mkdir(parents=True, exist_ok=True)

# Avoid basicConfig if we're imported by dashboard/uvicorn to prevent file lock issues on Windows
is_watchdog_proc = (__name__ == "__main__" or (len(sys.argv) > 0 and "processor_watchdog" in sys.argv[0]))

if is_watchdog_proc:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s [WATCHDOG] %(levelname)s %(message)s",
        handlers=[
            logging.StreamHandler(sys.stdout),
            RotatingFileHandler(LOG_PATH, maxBytes=10_000_000, backupCount=3, encoding="utf-8"),
        ],
    )
else:
    # Dashboard or other process: only output to standard logs, do NOT open/lock watchdog.log
    pass

logger = logging.getLogger("watchdog_final")

# Keyed by alarm_id → last_sent ISO string. Lives for the process lifetime so
# cooldown windows survive alarm-object recreation (fault clears and re-fires).
_tg_cooldown: dict = {}

if is_watchdog_proc:
    # Add SQLite log handler for the watchdog process only
    try:
        from db.db_manager import SQLiteLogHandler
        _sqlite_handler = SQLiteLogHandler(source_name="watchdog")
        _sqlite_handler.setFormatter(logging.Formatter("%(asctime)s [WATCHDOG] %(levelname)s %(message)s"))
        logger.addHandler(_sqlite_handler)
    except Exception:
        pass  # DB module may not be ready yet


# ---------------------------------------------------------------------------
# Constants
# ---------------------------------------------------------------------------

INVERTER_IDS = [
    "TX1-01", "TX1-02", "TX1-03", "TX1-04", "TX1-05", "TX1-06",
    "TX1-07", "TX1-08", "TX1-09", "TX1-10", "TX1-11", "TX1-12",
    "TX2-01", "TX2-02", "TX2-03", "TX2-04", "TX2-05", "TX2-06",
    "TX2-07", "TX2-08", "TX2-09", "TX2-10", "TX2-11", "TX2-12",
    "TX3-01", "TX3-02", "TX3-03", "TX3-04", "TX3-05", "TX3-06",
    "TX3-07", "TX3-08", "TX3-09", "TX3-10", "TX3-11", "TX3-12",
]

DAYLIGHT_END = 20.0
STABILIZATION_MINUTES = 30  # Wait 30m after production start before PR alarms

# In-memory cache for the latest snapshot to avoid race conditions with async DB writes
LATEST_SNAPSHOT_CACHE = {}

def calculate_sunrise(date_str: str) -> float:
    """Calculate approximate sunrise for Mazara del Vallo (37.6N, 12.6E)."""
    try:
        dt = datetime.strptime(date_str, "%Y-%m-%d")
        doy = dt.timetuple().tm_yday
        lat_rad = np.radians(37.67)
        # Solar declination
        decl = 0.409 * np.sin(2 * np.pi * (doy - 81) / 365)
        # Hour angle sunset/sunrise: cos(h) = -tan(lat)*tan(decl)
        cos_h = -np.tan(lat_rad) * np.tan(decl)
        cos_h = np.clip(cos_h, -1, 1)
        h = np.arccos(cos_h)
        # Sunrise base 12:00 - hour angle offset
        sunrise_utc_base = 12.0 - (np.degrees(h) / 15.0)
        # Longitude adjustment (Mazara 12.6E is ~9.6 mins later than 15E meridian)
        lon_adj = (15.0 - 12.59) * 4 / 60.0
        # Equation of time approx
        b = 2 * np.pi * (doy - 81) / 365
        eot = 9.87 * np.sin(2 * b) - 7.53 * np.cos(b) - 1.5 * np.sin(b)
        eot_adj = eot / 60.0
        # DST: April to October is +1
        dst_adj = 1.0 if (3 <= dt.month <= 10) else 0.0
        
        sunrise = sunrise_utc_base + lon_adj + dst_adj - eot_adj
        
        # Sunset is 12:00 + hour angle
        sunset_utc_base = 12.0 + (np.degrees(h) / 15.0)
        sunset = sunset_utc_base + lon_adj + dst_adj - eot_adj
        
        # Hard safety: Sunrise cannot be at midnight
        if sunrise < 4.0: sunrise = 6.0
        if sunset < 16.0: sunset = 19.5
        
        return to_hhmm(sunrise), to_hhmm(sunset)
    except Exception as e:
        logger.error(f"Sun calculation failed: {e}")
        return 6.30, 19.30

def to_hhmm(val: float) -> float:
    """Convert decimal hours (6.5) to HH.mm format (6.30)."""
    h = int(val)
    m = int(round((val - h) * 60))
    if m >= 60:
        h += 1
        m = 0
    return h + (m / 100.0)

def is_floatable(val):
    if pd.isna(val) or val == "" or val is None:
        return False
    try:
        float(str(val).replace(",", "."))
        return True
    except ValueError:
        return False

def format_ora(val):
    """Convert float like 9.25 (HH.mm) to '09:25'"""
    if pd.isna(val): return "Unknown"
    try:
        h = int(val)
        m = int(round((val % 1) * 100))
        if m >= 60: # Handle cases like 9.60 or floating errors
            h += 1
            m = 0
        return f"{h:02d}:{m:02d}"
    except:
        return "Unknown"

def get_production_start_time(ac_df: pd.DataFrame) -> tuple:
    """Find the first and last Ora where production is active and return (start_ora, end_ora, theo_sunset)."""
    if ac_df is None or "Ora" not in ac_df.columns:
        return 7.0, 19.5, 19.5
    
    ac_cols = [c for c in ac_df.columns if "Potenza AC" in c]
    df_clean = ac_df.replace(["x", " x "], np.nan).apply(pd.to_numeric, errors='coerce')
    
    # Dynamic search bound: 30 mins before sunrise
    date_str = ac_df["Data"].iloc[0] if ("Data" in ac_df.columns and not pd.isna(ac_df["Data"].iloc[0])) else datetime.now().strftime("%Y-%m-%d")
    sunrise, sunset = calculate_sunrise(date_str)
    
    # HARD SAFETY: Ignore anything before 5 AM
    search_start = max(5.0, sunrise - 0.5)
    
    prod_start = sunrise
    found_start = False
    for idx, row in df_clean.iterrows():
        ora = float(row.get("Ora", 0))
        if ora < search_start: continue
        
        producing = sum(1 for c in ac_cols if row.get(c, 0) > 300)
        if producing > 15: 
            prod_start = ora
            found_start = True
            break
    
    prod_end = sunset
    found_end = False
    # Backward scan for production end
    for idx, row in df_clean.iloc[::-1].iterrows():
        ora = float(row.get("Ora", 0))
        if ora < prod_start: break
        
        producing = sum(1 for c in ac_cols if row.get(c, 0) > 300)
        if producing > 15:
            prod_end = ora
            found_end = True
            break

    if found_start:
        logger.info(f"Production START at {format_ora(prod_start)} (Sun: {format_ora(sunrise)})")
    if found_end:
        logger.info(f"Production END at {format_ora(prod_end)} (Sun: {format_ora(sunset)})")
            
    return prod_start, prod_end, sunset






def send_telegram_notification(text: str, settings: dict, use_personal: bool = False) -> None:
    """Send a notification via Telegram Bot API to configured recipients with markdown retry."""
    tg = settings.get("telegram", {})
    if not tg.get("enabled", False):
        return

    token = tg.get("bot_token")
    if not token:
        logger.warning("Telegram enabled but bot_token missing.")
        return

    if use_personal:
        targets = [tg.get("personal_id") or tg.get("chat_id")]
    else:
        # Send to group and personal ID if configured (deduplicated)
        targets = []
        for cid in [tg.get("chat_id"), tg.get("personal_id")]:
            if cid and str(cid) not in targets:
                targets.append(str(cid))

    if not targets:
        logger.warning("Telegram enabled but no target chat_id/personal_id found.")
        return

    import requests
    url = f"https://api.telegram.org/bot{token}/sendMessage"

    for target in targets:
        payload = {
            "chat_id": target,
            "text": text,
            "parse_mode": "Markdown"
        }
        try:
            resp = requests.post(url, json=payload, timeout=10)
            if resp.status_code != 200:
                # Retry without markdown in case of unescaped formatting error
                logger.warning(f"Telegram Markdown error for chat {target}: {resp.text}. Retrying plain text...")
                payload.pop("parse_mode", None)
                resp = requests.post(url, json=payload, timeout=10)
                if resp.status_code != 200:
                    logger.error(f"Telegram plain text error for chat {target}: {resp.text}")
                else:
                    logger.info(f"Telegram notification sent to {target} (plain text fallback)")
            else:
                logger.info(f"Telegram notification sent to {target}")
        except Exception as e:
            logger.error(f"Failed to send Telegram notification to {target}: {e}")


# ---------------------------------------------------------------------------
# Data Loading
# ---------------------------------------------------------------------------

def load_metric(date_str: str, metric_prefix: str) -> pd.DataFrame:
    """Load metric from the SQLite database. Falls back to CSV if DB has no data."""
    # Try database first
    try:
        from db.db_manager import load_metric as db_load_metric
        df = db_load_metric(date_str, metric_prefix)
        if df is not None and not df.empty:
            return df
    except Exception as e:
        logger.debug(f"[DB] Failed to load {metric_prefix} from DB: {e}")

    # Fallback: try CSV files (backward compatibility)
    paths = [
        DATA_DIR / f"{metric_prefix}_{date_str}.csv",
        DATA_DIR / f"{metric_prefix.replace('_', ' ')}_{date_str}.csv"
    ]
    
    csv_path = None
    for p in paths:
        if p.exists():
            csv_path = p
            break

    if csv_path:
        try:
            df = pd.read_csv(str(csv_path), sep=",", encoding="utf-8")
            
            if not df.empty and "Ora" in df.columns:
                df = df.drop_duplicates(subset=["Ora"], keep="last").reset_index(drop=True)
                
            logger.info(f"[CSV Fallback] Loaded {csv_path.name} ({len(df)} unique rows)")
            return df
        except Exception as e:
            logger.error(f"Failed to load {csv_path.name}: {e}")
            pass

    logger.warning(f"{metric_prefix}_{date_str} not found in DB or CSV")
    return None


def normalize_pr(val):
    """Convert PR to 0-100% scale, handles Italian strings like '95,5'."""
    if pd.isna(val):
        return None
    if isinstance(val, str):
        try:
            val = float(val.replace(".", "").replace(",", "."))
        except:
            return None
    return val if val > 1.5 else val * 100


def _pick_latest_valid_row(df: pd.DataFrame, cols: list) -> tuple:
    """Return (latest_valid_row, sorted_dedup_df) from a time-series metric table.

    Deduplicates by Ora, sorts descending, counts non-empty valid values across
    `cols`, and selects the newest slot with at least half of the day's peak
    valid column count (never falling back to an all-NaN future-timestamp row).
    """
    if df is None or len(df) == 0 or not cols:
        return None, None

    if "Ora" in df.columns:
        dedup = df.drop_duplicates(subset=["Ora"], keep="last").copy()
        dedup["Ora_num"] = pd.to_numeric(dedup["Ora"], errors="coerce")
        dedup = dedup.sort_values("Ora_num", ascending=False)
    else:
        dedup = df.copy()
        dedup["Ora_num"] = pd.Series(range(len(dedup)), index=dedup.index, dtype=float)
        dedup = dedup.iloc[::-1]

    def _valid_count(row) -> int:
        cnt = 0
        for c in cols:
            val = row.get(c)
            if pd.notna(val) and str(val).strip().lower() not in ("x", ""):
                cnt += 1
        return cnt

    counts = [_valid_count(row) for _, row in dedup.iterrows()]
    max_valid = max(counts) if counts else 0
    if max_valid == 0:
        return None, dedup

    min_req = max(1, (max_valid + 1) // 2)
    for (_, row), cnt in zip(dedup.iterrows(), counts):
        if cnt >= min_req:
            return row, dedup

    for (_, row), cnt in zip(dedup.iterrows(), counts):
        if cnt > 0:
            return row, dedup

    return None, dedup


# ---------------------------------------------------------------------------
# Health Computation (from latest data)
# ---------------------------------------------------------------------------

def compute_latest_health(date_str: str, ac_df: pd.DataFrame, temp_df: pd.DataFrame,
                         dc_df: pd.DataFrame, pr_df: pd.DataFrame, irrad_df: pd.DataFrame, 
                         iso_df: pd.DataFrame = None,
                         daylight_start: float = 7.0, daylight_end: float = 19.5, settings: dict = None,
                         attiva_df: pd.DataFrame = None) -> dict:
    """
    Compute health flags from the latest available NON-NAN values in each metric file.
    """
    if settings is None:
        settings = DEFAULT_SETTINGS
    thresholds = settings.get("thresholds", DEFAULT_SETTINGS["thresholds"])

    try:
        ac_drop_below_pct = min(94.0, max(5.0, float(thresholds.get("ac_drop_below_pct", 45.0))))
    except (ValueError, TypeError):
        ac_drop_below_pct = 45.0
    crit_ac_ratio_thresh = 1.0 - (ac_drop_below_pct / 100.0)
    try:
        req_ac_passes = min(10, max(1, int(round(float(thresholds.get("ac_crit_passes", 2))))))
    except (ValueError, TypeError):
        req_ac_passes = 2

    # Get latest Potenza attiva limit
    act_val = None
    if attiva_df is not None and not attiva_df.empty:
        priority_names = [
            "Potenza attiva",
            "Valore nominale potenza attiva",
            "Valore nominale della potenza attiva (gestore di rete)",
            "Valore nominale della potenza attiva (terzi)",
            "Regolazione della potenza attiva",
        ]
        limit_col = None
        for p_name in priority_names:
            found = [c for c in attiva_df.columns if p_name in c]
            if found:
                limit_col = found[0]
                break
        if not limit_col:
            limit_cols = [c for c in attiva_df.columns if "Valore nominale" in c and "potenza attiva" in c.lower()]
            if limit_cols:
                limit_col = limit_cols[0]
        if limit_col:
            temp_df_act = attiva_df.dropna(subset=[limit_col])
            if not temp_df_act.empty:
                latest_row = temp_df_act.iloc[-1]
                val_raw = latest_row[limit_col]
                try:
                    if isinstance(val_raw, str):
                        act_val = float(val_raw.replace("%", "").replace(",", ".").strip())
                    else:
                        act_val = float(val_raw)
                except:
                    pass

    inverter_health = {}
    poa_val = 0 # Initialize here so it's available for the AC logic below

    # Get latest PR values
    pr_latest = {}
    if pr_df is not None:
        pr_df_clean = pr_df.copy()
        pr_col = "PR" if "PR" in pr_df_clean.columns else "PR inverter [%]" if "PR inverter [%]" in pr_df_clean.columns else None
        inv_col = "Inverter" if "Inverter" in pr_df_clean.columns else "PR inverter" if "PR inverter" in pr_df_clean.columns else None

        if pr_col and inv_col:
            pr_df_clean[pr_col] = pr_df_clean[pr_col].apply(normalize_pr)
            for inv_id in INVERTER_IDS:
                rows = pr_df_clean[pr_df_clean[inv_col] == f"INV {inv_id}"]
                if len(rows) > 0:
                    pr_latest[inv_id] = rows.iloc[-1][pr_col]
        else:
            logger.warning(f"PR column or Inverter column not found in PR data. Columns: {pr_df_clean.columns.tolist()}")

    # Find the latest AC row with valid data.
    # The file has many appended batches (each with Ora 0.00-23.55).
    # We deduplicate by Ora (keep the LAST value for each slot), then
    # find the highest Ora that has real data.
    ac_row = None
    ac_dedup = None
    ora = 0
    latest_ac_missing = set()
    
    if ac_df is not None and len(ac_df) > 0:
        ac_cols = [c for c in ac_df.columns if "Potenza AC" in c]
        ac_row, ac_dedup = _pick_latest_valid_row(ac_df, ac_cols)
        if ac_row is not None:
            ora = ac_row.get("Ora", 0)
            try:
                ora = float(ora)
            except Exception:
                ora = 0.0
            valid_count = sum(
                1 for c in ac_cols
                if pd.notna(ac_row.get(c)) and str(ac_row.get(c)).strip().lower() not in ('x', '')
            )
            logger.info(f"Found latest valid AC data at Ora={ora} ({valid_count} valid inverters)")
        else:
            ac_row = ac_df.iloc[-1]
            try:
                ora = float(ac_row.get("Ora", 0))
            except Exception:
                ora = 0.0
            logger.warning(f"No valid AC row found, using last row (Ora={ora})")

        # Now figure out which specific inverters are offline in this row
        for c in ac_df.columns:
            if "Potenza AC" in c:
                val = ac_row.get(c)
                if pd.isna(val) or str(val).strip().lower() in ['x', '']:
                    latest_ac_missing.add(c)
        
        # Site-wide data drop history
        # Identify internal gaps during active production hours.
        plant_drop_history = []
        if not ac_dedup.empty:
            # Look at everything from start to theoretical end of day
            hist_day = ac_dedup[(ac_dedup["Ora_num"] >= daylight_start) & (ac_dedup["Ora_num"] <= daylight_end)].sort_values("Ora_num")
            
            potential_blocks = []
            for _, row in hist_day.iterrows():
                v_count = sum(1 for c in ac_cols if pd.notna(row.get(c)) and str(row.get(c)).strip().lower() not in ['x', ''])
                if v_count < 2:
                    potential_blocks.append({"ora": row.get("Ora_num"), "time": format_ora(row.get("Ora_num"))})
                else:
                    if len(potential_blocks) >= 5: # Increased threshold to 5 mins
                        # Internal gap closed by valid data
                        start_time = potential_blocks[0]["time"]
                        end_time = format_ora(row.get("Ora_num"))
                        duration = len(potential_blocks)
                        plant_drop_history.append({
                            "type": "INTERNAL GAP",
                            "start": start_time,
                            "end": end_time,
                            "duration": duration,
                            "time": start_time,
                            "ora": potential_blocks[0]["ora"]
                        })
                    potential_blocks = []
            
            # Check for trailing drop
            if len(potential_blocks) >= 5:
                start_time = potential_blocks[0]["time"]
                duration = len(potential_blocks)
                poa_is_low = (poa_val < 30)
                # Only report trailing drop if it starts before 18:00 (prime hours)
                # AND only if POA is still high (meaning we SHOULD be producing)
                # OR if it's still well before theoretical end of day.
                if potential_blocks[0]["ora"] < 18.0 and not poa_is_low and potential_blocks[0]["ora"] < (daylight_end - 0.5):
                    plant_drop_history.append({
                        "type": "POST-PRODUCTION DROP",
                        "start": start_time,
                        "end": "still missing",
                        "duration": duration,
                        "time": start_time,
                        "ora": potential_blocks[0]["ora"]
                    })

    else:
        plant_drop_history = []

    # Get latest temp row (deduplicated by Ora)
    temp_row = None
    temp_dedup = None
    if temp_df is not None and len(temp_df) > 0:
        temp_cols = [c for c in temp_df.columns if "Temperatura" in c]
        temp_row, temp_dedup = _pick_latest_valid_row(temp_df, temp_cols)

    # Get latest DC row (deduplicated by Ora)
    dc_row = None
    if dc_df is not None and len(dc_df) > 0:
        dc_cols = [c for c in dc_df.columns if "Corrente DC" in c]
        dc_row, _ = _pick_latest_valid_row(dc_df, dc_cols)

    # Get latest ISO row (deduplicated by Ora)
    iso_row = None
    if iso_df is not None and len(iso_df) > 0:
        iso_cols = [c for c in iso_df.columns if "Resistenza" in c]
        iso_row, _ = _pick_latest_valid_row(iso_df, iso_cols)

    # -------------------------------------------------------------------
    # NEW AC LOGIC (Dynamic POA + Peer Median & 2-Pass Critical Derating)
    # -------------------------------------------------------------------
    avg_ac_power = 0
    peer_ac_ref = 0.0
    poa_val = 0
    ac_valid_vals = []
    sustained_crit_ac_invs = set()

    def _ora_hhmm_to_min(o_val) -> int:
        if pd.isna(o_val):
            return 0
        try:
            f = float(o_val)
            h = int(f)
            m = int(round((f - h) * 100))
            if m >= 60:
                m = int(round((f - h) * 60))
            return h * 60 + m
        except Exception:
            return 0

    if ac_row is not None:
        for c in ac_df.columns:
            if "Potenza AC" in c:
                val = ac_row.get(c)
                if pd.notna(val) and str(val).strip().lower() not in ['x', '']:
                    try:
                        ac_valid_vals.append(float(val))
                    except Exception:
                        pass
        if ac_valid_vals:
            avg_ac_power = sum(ac_valid_vals) / len(ac_valid_vals)
            peer_ac_ref = float(np.median(ac_valid_vals))

        # Verify multi-row persistence (< crit_ac_ratio_thresh peer median across recent active rows)
        # so Watchdog recognizes req_ac_passes+ passes immediately even after a service restart.
        if (
            peer_ac_ref >= 20000.0
            and daylight_start <= ora <= DAYLIGHT_END
            and ac_dedup is not None
            and not ac_dedup.empty
        ):
            try:
                cur_min = _ora_hhmm_to_min(ora)
                lookback_min = max(35, req_ac_passes * 18)
                hist_rows = ac_dedup[
                    ac_dedup["Ora_num"].notna() & (ac_dedup["Ora_num"] <= ora)
                ].head(max(45, req_ac_passes * 25))
                inv_ac_cols = [
                    f"Potenza AC (INV {iid}) [W]" for iid in INVERTER_IDS
                    if f"Potenza AC (INV {iid}) [W]" in hist_rows.columns
                ]
                if inv_ac_cols and not hist_rows.empty:
                    ora_mins = hist_rows["Ora_num"].map(_ora_hhmm_to_min)
                    win_rows = hist_rows[ora_mins >= (cur_min - lookback_min)].copy()
                    if not win_rows.empty:
                        num_ac = win_rows[inv_ac_cols].apply(pd.to_numeric, errors="coerce")
                        row_meds = num_ac.median(axis=1)
                        active_mask = row_meds >= 20000.0
                        active_num = num_ac[active_mask]
                        active_meds = row_meds[active_mask]
                        active_mins = ora_mins.loc[active_num.index]
                        for iid in INVERTER_IDS:
                            col = f"Potenza AC (INV {iid}) [W]"
                            if col not in active_num.columns:
                                continue
                            cur_v = pd.to_numeric(ac_row.get(col), errors="coerce")
                            if pd.isna(cur_v) or cur_v >= peer_ac_ref * crit_ac_ratio_thresh or cur_v < peer_ac_ref * 0.05:
                                continue
                            if req_ac_passes <= 1:
                                sustained_crit_ac_invs.add(iid)
                                continue
                            s_val = active_num[col]
                            low_mask = s_val.notna() & (s_val >= active_meds * 0.05) & (s_val < active_meds * crit_ac_ratio_thresh)
                            low_mins = active_mins[low_mask].tolist()
                            if (len(low_mins) >= req_ac_passes and (max(low_mins) - min(low_mins)) >= (req_ac_passes - 1) * 10) or len(low_mins) >= (req_ac_passes + 1):
                                sustained_crit_ac_invs.add(iid)
            except Exception as e:
                logger.warning(f"2-pass sustained AC persistence check failed: {e}")
            
    sensor_data = {}
    if irrad_df is not None and not irrad_df.empty:
        # 1. Unified POA for AC logic (keep existing poa_val for backward compatibility)
        poa_cols = [c for c in irrad_df.columns if "POA" in c]
        if ac_row is not None:
            ac_ora = ac_row.get("Ora", 0)
            try:
                irrad_copy = irrad_df.copy()
                irrad_copy.columns = [str(c).encode('ascii', 'ignore').decode('utf-8') for c in irrad_copy.columns]
                irrad_copy["Ora_num"] = pd.to_numeric(irrad_copy["Ora"], errors="coerce")
                
                # Re-calculate poa_cols on sanitized names
                poa_cols = [c for c in irrad_copy.columns if "POA" in c]
                
                diff = (irrad_copy["Ora_num"] - ac_ora).abs()
                best_idx = diff.idxmin()
                
                if poa_cols:
                    val = irrad_copy.loc[best_idx, poa_cols[0]]
                    if is_floatable(val):
                        poa_val = float(str(val).replace(",", "."))
                
                # 2. Extract ALL relevant sensor columns at this timestamp
                # (Excluding Ora and internal numeric columns)
                for col in irrad_copy.columns:
                    if col not in ["Ora", "Ora_num"]:
                        val = irrad_copy.loc[best_idx, col]
                        if pd.notna(val) and val != "x" and not (isinstance(val, str) and "Irraggiamento" in val):
                            try:
                                sensor_data[col] = float(str(val).replace(",", "."))
                            except:
                                sensor_data[col] = val
            except Exception as e:
                logger.error(f"Error mapping irradiance sensors: {e}")
                poa_val = 0

    # Compute health for each inverter
    is_stabilized = True
    if ac_row is not None:
        try:
            ora_val = float(ac_row.get("Ora", 0))
            if ora_val < daylight_start + (STABILIZATION_MINUTES / 60.0):
                is_stabilized = False
            if ora_val > daylight_end - 0.25: # Suppress near sunset
                is_stabilized = False
            if poa_val < 100: # Low light PR is meaningless
                is_stabilized = False
        except:
            pass

    for inv_id in INVERTER_IDS:
        inv_label = f"INV {inv_id}"
        health = {"is_stabilized": is_stabilized}

        # PR LED
        pr_val = pr_latest.get(inv_id)
        health["pr_v"] = pr_val
        if pr_val is None:
            health["pr"] = "grey"
        elif pr_val >= thresholds["pr"].get("green", 85.0):
            health["pr"] = "green"
        elif pr_val >= thresholds["pr"].get("yellow", 75.0):
            health["pr"] = "yellow"
        else:
            health["pr"] = "red"

        # Temperature LED
        temp_col = f"Temperatura inverter (INV {inv_id}) [°C]"
        inv_comms_lost = (f"Potenza AC ({inv_label}) [W]" in latest_ac_missing)
        temp_raw = None
        if temp_row is not None and temp_col in temp_row.index:
            temp_raw = temp_row[temp_col]

        # If a reporting (online) inverter lagged by 5 min, check up to 3 recent rows
        if (temp_raw is None or pd.isna(temp_raw) or str(temp_raw).strip().lower() in ("x", "")) and not inv_comms_lost and temp_dedup is not None and temp_col in temp_dedup.columns:
            recent_temp = temp_dedup[temp_dedup["Ora_num"] >= (ora - 0.15)].head(3)
            for _, trow in recent_temp.iterrows():
                cand = trow.get(temp_col)
                if pd.notna(cand) and str(cand).strip().lower() not in ("x", ""):
                    temp_raw = cand
                    break

        temp_val = None
        if temp_raw is not None and not pd.isna(temp_raw) and str(temp_raw).strip().lower() not in ("x", ""):
            try:
                temp_val = float(str(temp_raw).replace(",", "."))
            except (ValueError, TypeError):
                temp_val = None

        if temp_val is None:
            health["temp_v"] = None
            health["temp"] = "grey"
        else:
            health["temp_v"] = temp_val
            if temp_val > thresholds["temp"].get("red", 45.0):
                health["temp"] = "red"
            elif temp_val > thresholds["temp"].get("yellow", 40.0):
                health["temp"] = "yellow"
            else:
                health["temp"] = "green"

        # DC Current LED (average of all MPPTs or total inverter current)
        dc_values = []
        if dc_row is not None:
            # 1. Try finding specific MPPT columns (standard naming)
            for mppt in range(1, 13):
                dc_col = f"Corrente DC MPPT {mppt} (INV {inv_id}) [A]"
                if dc_col in dc_row.index:
                    val = dc_row[dc_col]
                    if val is not None and not pd.isna(val):
                        dc_values.append(val)
            
            # 2. If no MPPT columns found, try finding ANY column with DC and Inv ID
            # This handles 'Corrente DC (INV TX#-##) [A]' or other variants
            if not dc_values:
                for col in dc_row.index:
                    if "Corrente DC" in col and inv_id in col:
                        val = dc_row[col]
                        if val is not None and not pd.isna(val):
                            dc_values.append(val)

        if dc_values:
            avg_dc = float(np.mean(dc_values))
            total_dc = float(np.sum(dc_values))
            health["dc_v"] = avg_dc
            health["dc_total_a"] = round(total_dc, 1)
            # Contextualize to time of day: early morning/evening < afternoon
            if daylight_start <= ora <= 12:  # Morning ramp-up
                dc_threshold_green = thresholds["dc"].get("morning_green", 10.0)
                dc_threshold_yellow = thresholds["dc"].get("morning_yellow", 2.0)
            elif 12 < ora <= DAYLIGHT_END:  # Afternoon decline
                dc_threshold_green = thresholds["dc"].get("afternoon_green", 5.0)
                dc_threshold_yellow = thresholds["dc"].get("afternoon_yellow", 0.5)
            else:  # Off-hours
                dc_threshold_green = 0.1
                dc_threshold_yellow = 0

            if avg_dc >= dc_threshold_green:
                health["dc_current"] = "green"
            elif avg_dc >= dc_threshold_yellow:
                health["dc_current"] = "yellow"
            elif avg_dc > 0:
                health["dc_current"] = "red"
            else:
                health["dc_current"] = "grey"
        else:
            health["dc_v"] = None
            health["dc_total_a"] = None
            health["dc_current"] = "grey"

        # AC Power LED (uses peer median reference so derated units do not pull down threshold)
        ac_col = f"Potenza AC (INV {inv_id}) [W]"
        val_raw = ac_row.get(ac_col) if ac_row is not None else None
        ref_ac = peer_ac_ref if peer_ac_ref > 0 else avg_ac_power

        try:
            ac_val = float(val_raw)
        except (ValueError, TypeError):
            ac_val = None

        health["peer_ac_w"] = round(ref_ac, 1) if ref_ac > 0 else None
        health["ac_ratio"] = round(ac_val / ref_ac, 3) if (ac_val is not None and not pd.isna(ac_val) and ref_ac > 0) else None
        health["ac_sustained_2passes"] = (inv_id in sustained_crit_ac_invs)
        health["ac_fault_kind"] = None

        if ac_val is None or pd.isna(ac_val):
            health["ac_v"] = None
            health["ac_power"] = "grey"
        else:
            health["ac_v"] = ac_val
            if poa_val < 50 and ref_ac < 1000:
                health["ac_power"] = "green" if (daylight_start <= ora <= DAYLIGHT_END) else "grey"
            else:
                if ac_val < ref_ac * 0.05:
                    if daylight_start <= ora <= DAYLIGHT_END:
                        health["ac_power"] = "red"  # Effectively tripped (< 5% peer median)
                        health["ac_fault_kind"] = "tripped"
                    else:
                        health["ac_power"] = "grey"  # Off-hours is OK
                elif (daylight_start <= ora <= DAYLIGHT_END) and ref_ac >= 20000.0 and ac_val < ref_ac * crit_ac_ratio_thresh:
                    health["ac_power"] = "red"  # Severely derated / power-capped (< crit_ac_ratio_thresh peer median)
                    health["ac_fault_kind"] = "derated"
                elif ac_val < ref_ac * 0.85:
                    if daylight_start <= ora <= DAYLIGHT_END:
                        health["ac_power"] = "yellow"
                        health["ac_fault_kind"] = "low"
                    else:
                        health["ac_power"] = "grey"
                else:
                    health["ac_power"] = "green"

        if ac_col in latest_ac_missing:
            health["comms_lost_flag"] = True
        else:
            health["comms_lost_flag"] = False

        # ISO LED (Insulation Resistance)
        iso_col = next((c for c in iso_row.index if inv_id in c and "Resistenza" in c), None) if iso_row is not None else None
        iso_val = None
        if iso_row is not None and iso_col:
            raw_val = iso_row[iso_col]
            if pd.notna(raw_val) and str(raw_val).strip().lower() not in ['x', '']:
                try:
                    iso_val = float(str(raw_val).replace(",", "."))
                except:
                    iso_val = None
        
        health["iso_v"] = iso_val
        if iso_val is None:
            health["iso"] = "grey"
        elif iso_val < 50:
            health["iso"] = "red"
        else:
            health["iso"] = "green"

        # Overall = worst of 4 LEDs
        scores = []
        score_map = {"green": 0, "yellow": 1, "red": 2, "grey": -1}
        for k in ["pr", "temp", "dc_current", "ac_power", "iso"]:
            score = score_map.get(health[k], -1)
            if score >= 0:
                scores.append(score)

        if health.get("comms_lost_flag"):
            health["overall_status"] = "grey"
            health["ac_power"] = "grey"
        elif ac_val is None or pd.isna(ac_val):
            health["overall_status"] = "no_state"
            health["ac_power"] = "no_state"
        elif not scores:
            health["overall_status"] = "grey"
        else:
            worst = max(scores)
            health["overall_status"] = ["green", "yellow", "red"][worst]
        health["status"] = health["overall_status"]

        # Also store raw values and metadata
        health["raw_pr"] = float(pr_val) if pr_val is not None else None
        health["data_time"] = format_ora(ora)
        health["is_stabilized"] = bool(ora >= (daylight_start + (STABILIZATION_MINUTES / 60.0)))

        # Irradiance zone check for each inverter
        irr_val = None
        if sensor_data:
            # Determine zone keywords based on inv_id
            if "TX1" in inv_id:
                zone_keywords = ["JB1", "JB-SM1"]
            elif "TX2" in inv_id:
                zone_keywords = ["JB2"]
            elif "TX3" in inv_id:
                zone_keywords = ["JB3", "JB-SM3"]
            else:
                zone_keywords = []

            zone_vals = []
            for col, val in sensor_data.items():
                if any(kw in col for kw in zone_keywords):
                    if val is not None and not pd.isna(val):
                        try:
                            zone_vals.append(float(val))
                        except:
                            pass
            if zone_vals:
                irr_val = float(np.mean(zone_vals))
        
        health["irr_v"] = irr_val
        health["act_v"] = act_val

        inverter_health[inv_label] = health

    return inverter_health, plant_drop_history, sensor_data



# ---------------------------------------------------------------------------
# Downtime Tracker
# ---------------------------------------------------------------------------

def compute_downtime(ac_df: pd.DataFrame, irrad_df: pd.DataFrame, daylight_start: float = 7.0, daylight_end: float = 19.5, settings: dict = None) -> dict:
    """Calculate downtime events based on 0.0 W strings during daylight hours."""
    if settings is None:
        settings = {
            "min_downtime_minutes": 9,
            "collection_interval": 15,
            "thresholds": DEFAULT_SETTINGS["thresholds"]
        }
    
    min_downtime_minutes = settings.get("thresholds", DEFAULT_SETTINGS["thresholds"]).get("min_downtime_minutes", 9)

    downtime_tracker = {}
    if ac_df is None or len(ac_df) == 0:
        return downtime_tracker

    # Filter for daylight hours
    if "Ora" not in ac_df.columns:
        return downtime_tracker

    # Deduplicate by Ora (keep last batch's values)
    ac_dedup = ac_df.drop_duplicates(subset=["Ora"], keep="last").copy()
    ac_dedup["Ora"] = pd.to_numeric(ac_dedup["Ora"], errors="coerce")
    
    # HARD FILTER: Ensure we never count downtime before 5:00 AM or after sunset
    d_start = max(5.0, daylight_start)
    mask = (ac_dedup["Ora"] >= d_start) & (ac_dedup["Ora"] <= daylight_end)
    df_day = ac_dedup[mask].copy()


    if len(df_day) == 0:
        return downtime_tracker

    df_day = df_day.replace(["x", " x "], np.nan)
    
    # KEY FIX: The extractor writes empty rows for future timestamps.
    # These all-NaN rows look like "off" periods and cause phantom downtime.
    # Trim df_day to only include rows up to the last row where ANY inverter
    # had real data, removing empty future-timestamp rows before analysis.
    all_ac_cols = [c for c in df_day.columns if "Potenza AC" in c]
    if all_ac_cols:
        any_valid = df_day[all_ac_cols].apply(pd.to_numeric, errors='coerce').notna().any(axis=1)
        valid_rows = any_valid[any_valid].index
        if len(valid_rows) > 0:
            last_valid_idx = valid_rows[-1]
            df_day = df_day.loc[:last_valid_idx].copy()
            logger.debug(f"Trimmed df_day to {len(df_day)} rows (last real data @ {format_ora(df_day['Ora'].iloc[-1])})")
        else:
            return downtime_tracker  # No real data at all — nothing to track
    
    # Get POA array if available
    poa_array = None
    if irrad_df is not None and not irrad_df.empty:
        poa_cols = [c for c in irrad_df.columns if "POA" in c]
        if poa_cols:
            poa_array = irrad_df[poa_cols[0]].replace(["x", " x "], np.nan)
            poa_array = pd.to_numeric(poa_array, errors="coerce")


    def ora_to_minutes(o):
        """Convert VCOM HH.MM float (e.g. 8.30 → 8:30 → 510 min) to total minutes."""
        if pd.isna(o): return 0
        try:
            f = float(o)
            hours = int(f)
            minutes = int(round((f - hours) * 100))
            if minutes >= 60:
                minutes = int(round((f - hours) * 60))
            return hours * 60 + minutes
        except:
            return 0

    # ── Step 1: Determine "plant active" rows ────────────────────────────────
    # A row is "plant active" if ≥ 20 of the 36 inverters are producing > 200 W.
    # This filters out natural startup, shutdown and full-plant outages.
    all_ac_cols = [c for c in df_day.columns if "Potenza AC" in c and "[W]" in c]
    ac_numeric = df_day[all_ac_cols].apply(pd.to_numeric, errors='coerce')
    plant_active = (ac_numeric > 200).sum(axis=1) >= 20   # Series[bool], index = df_day.index

    # Last available POA for display
    last_poa = "—"
    if poa_array is not None and len(poa_array.dropna()) > 0:
        last_poa_val = poa_array.dropna().iloc[-1]
        last_poa = f"{last_poa_val:.1f}"

    # ── Step 2: Per-inverter analysis — only during plant-active windows ─────
    for inv_id in INVERTER_IDS:
        inv_label = f"INV {inv_id}"
        ac_col = f"Potenza AC ({inv_label}) [W]"
        if ac_col not in df_day.columns:
            continue

        data = pd.to_numeric(df_day[ac_col], errors='coerce')

        # An inverter is "off" when it produces ≤50 W or has no data
        inv_off = (data <= 50.0) | (pd.isna(data))

        # Only flag rows where the PLANT is active but THIS inverter is off
        fault = inv_off & plant_active

        fault_indices = fault[fault].index
        if len(fault_indices) == 0:
            continue   # Inverter was fine during all plant-active periods

        # ── Find the last contiguous fault block ────────────────────────────
        blocks = (fault != fault.shift()).cumsum()
        fault_blocks = blocks[fault]
        last_block_id = fault_blocks.iloc[-1]
        last_block_indices = fault_blocks[fault_blocks == last_block_id].index

        idx_start = last_block_indices[0]
        idx_end   = last_block_indices[-1]

        time_stopped = format_ora(df_day.loc[idx_start].get("Ora"))

        # Determine if it recovered after this block
        # Look for a plant-active row WHERE the inverter is also on after idx_end
        after = data.loc[idx_end:]
        recovered_rows = after[(after > 50) & plant_active.loc[idx_end:]]
        if len(recovered_rows) > 0:
            rec_idx = recovered_rows.index[0]
            started_again = format_ora(df_day.loc[rec_idx].get("Ora"))
        else:
            started_again = "still off"

        # Last data timestamp (last row where this inverter had ANY data)
        valid_data_idx = data.dropna().index
        last_data_idx = valid_data_idx[-1] if len(valid_data_idx) > 0 else df_day.index[-1]
        last_ts = format_ora(df_day.loc[last_data_idx].get("Ora"))

        # ── Duration ────────────────────────────────────────────────────────
        stop_min = ora_to_minutes(df_day.loc[idx_start].get("Ora"))
        if started_again == "still off":
            # End = last plant-active row (most recent time we know it was off)
            active_rows = plant_active[plant_active].index
            last_active_idx = active_rows[-1] if len(active_rows) > 0 else idx_end
            end_min = ora_to_minutes(df_day.loc[last_active_idx].get("Ora"))
        else:
            end_min = ora_to_minutes(df_day.loc[rec_idx].get("Ora"))

        total_time_off_calc = end_min - stop_min
        if total_time_off_calc <= 0:
            total_time_off_calc = settings.get("collection_interval", 15)

        if total_time_off_calc >= min_downtime_minutes:
            downtime_tracker[inv_label] = {
                "inverter": inv_label,
                "last_data_fetched": last_ts,
                "last_poa": last_poa,
                "time_stopped": time_stopped,
                "started_again": started_again,
                "total_time_off": int(total_time_off_calc),
            }

    return downtime_tracker


# Macro Health
# ---------------------------------------------------------------------------

def format_duration(minutes):
    """Convert minutes to readable Xh Ym or Xm."""
    if pd.isna(minutes) or minutes is None: return "0m"
    try:
        m_int = int(minutes)
        if m_int < 60:
            return f"{m_int}m"
        h = m_int // 60
        remainder = m_int % 60
        return f"{h}h {remainder}m"
    except:
        return f"{minutes}m"

def compute_macro_health(inverter_health: dict, daylight_start: float = 7.0, ac_df: pd.DataFrame = None) -> dict:
    """Compute plant-wide health summary."""
    total = len(inverter_health)
    online = sum(
        1 for h in inverter_health.values()
        if h["ac_power"] in ["green", "yellow"]
        or (h["ac_power"] == "red" and h.get("ac_fault_kind") == "derated")
    )
    tripped = sum(
        1 for h in inverter_health.values()
        if h["ac_power"] == "red" and h.get("ac_fault_kind") != "derated"
    )
    comms_lost = sum(1 for h in inverter_health.values() if h["ac_power"] == "grey")
    no_state = sum(1 for h in inverter_health.values() if h["ac_power"] == "no_state")

    total_ac_w = sum(h.get("ac_v", 0.0) or 0.0 for h in inverter_health.values())
    total_ac_power_mw = total_ac_w / 1_000_000.0

    pr_values = [h.get("pr_v") for h in inverter_health.values() if h.get("pr_v") is not None]
    avg_pr = sum(pr_values) / len(pr_values) if pr_values else 0.0

    total_energy_mwh = 0.0
    if ac_df is not None:
        try:
            ac_cols = [c for c in ac_df.columns if "Potenza AC" in c]
            if ac_cols:
                # Calculate total power at each 1-min interval
                total_power_curve = ac_df[ac_cols].apply(pd.to_numeric, errors='coerce').fillna(0).sum(axis=1)
                # Integration (summing minute-by-minute W and dividing by 60 to get Wh)
                total_energy_mwh = total_power_curve.sum() / 60 / 1_000_000
        except Exception as e:
            logger.error(f"Error computing total energy: {e}")

    return {
        "total_inverters": total,
        "online": online,
        "tripped": tripped,
        "comms_lost": comms_lost,
        "no_state": no_state,
        "total_ac_power_mw": total_ac_power_mw,
        "total_energy_mwh": total_energy_mwh,
        "avg_pr": avg_pr,
        "plant_start_time": format_ora(daylight_start),
        "last_sync": datetime.now().isoformat(timespec="seconds"),
    }


# ---------------------------------------------------------------------------
# Main Analysis
# ---------------------------------------------------------------------------

def _load_site_metrics(date_str: str):
    """Clear the metric cache and load the day's raw metric DataFrames.

    Returns None if Potenza_AC is missing, since nothing downstream can run
    without the AC power baseline.
    """
    # Invalidate the cross-process LRU cache so every watchdog cycle reads
    # fresh data. The extraction process clears it on its side but that
    # does not affect this separate process's in-memory cache.
    try:
        from db.db_manager import _load_metric_cached
        _load_metric_cached.cache_clear()
    except Exception:
        pass

    # Load metrics
    logger.info("Loading metrics...")
    ac_df = load_metric(date_str, "Potenza_AC")
    pr_df = load_metric(date_str, "PR inverter")
    temp_df = load_metric(date_str, "Temperatura")
    dc_df = load_metric(date_str, "Corrente_DC")
    irrad_df = load_metric(date_str, "Irraggiamento")
    iso_df = load_metric(date_str, "Resistenza di isolamento")
    attiva_df = load_metric(date_str, "Potenza attiva")

    if ac_df is None:
        logger.warning(f"Potenza_AC not found for {date_str}")
        return None

    return ac_df, pr_df, temp_df, dc_df, irrad_df, iso_df, attiva_df


def _detect_grid_limit(attiva_df):
    """Parse the grid-imposed power limit percentage from the potenza_attiva metric."""
    current_grid_limit = 87.6
    if attiva_df is not None and not attiva_df.empty:
        # Priority 1: General limit, Priority 2: Gestore (Network), Priority 3: Terzi
        # Priority 4: New VCOM column name introduced 2026-06 (Regolazione della potenza attiva)
        # Priority 5: VCOM tab renamed to "Potenza attiva" in 2026-07
        priority_names = [
            "Potenza attiva",
            "Valore nominale potenza attiva",
            "Valore nominale della potenza attiva (gestore di rete)",
            "Valore nominale della potenza attiva (terzi)",
            "Regolazione della potenza attiva",
        ]

        limit_col = None
        for p_name in priority_names:
            found = [c for c in attiva_df.columns if p_name in c]
            if found:
                limit_col = found[0]
                break

        if not limit_col:
            # Fallback to any column containing "Valore nominale" and "potenza attiva"
            limit_cols = [c for c in attiva_df.columns if "Valore nominale" in c and "potenza attiva" in c.lower()]
            if limit_cols:
                limit_col = limit_cols[0]

        if limit_col:
            logger.info(f"[GRID] Using limit column: {limit_col}")
            # Get the latest non-null value
            temp_df = attiva_df.dropna(subset=[limit_col])
            if not temp_df.empty:
                latest_row = temp_df.iloc[-1]
                try:
                    val_raw = latest_row[limit_col]
                    # Handle strings like "87,6 %"
                    if isinstance(val_raw, str):
                        val_str = val_raw.replace("%", "").replace(",", ".").strip()
                        current_grid_limit = float(val_str)
                    else:
                        current_grid_limit = float(val_raw)

                    logger.info(f"[GRID] Detected Grid Limit: {current_grid_limit}% (from {limit_col})")
                except Exception as e:
                    logger.warning(f"[GRID] Failed to parse grid limit value '{val_raw}': {e}")
            else:
                logger.warning(f"[GRID] Column '{limit_col}' has no non-null values.")

    return current_grid_limit


def _compute_health(date_str, ac_df, pr_df, temp_df, dc_df, irrad_df, iso_df, attiva_df, daylight_start, actual_sunset, theory_sunset, settings):
    """Compute per-inverter and macro health, POA, and the current grid limit."""
    # Compute health from latest values (use actual_sunset and theory_sunset for context)
    logger.info("Computing health flags...")
    inverter_health, plant_drop_history, sensor_data = compute_latest_health(date_str, ac_df, temp_df, dc_df, pr_df, irrad_df=irrad_df, iso_df=iso_df, daylight_start=daylight_start, daylight_end=actual_sunset, settings=settings, attiva_df=attiva_df)

    macro_health = compute_macro_health(inverter_health, daylight_start=daylight_start, ac_df=ac_df)
    macro_health["sunset_time"] = format_ora(theory_sunset)

    # Extract POA from sensor data for header summary
    poa_key = next((k for k in sensor_data if "POA" in k), None)
    poa_val = sensor_data.get(poa_key, 0) if poa_key else 0
    macro_health["poa"] = poa_val # Plane of Array Irradiance
    macro_health["MW"] = macro_health["total_ac_power_mw"] # Alias for chatbot compatibility

    macro_health["grid_limit"] = _detect_grid_limit(attiva_df)

    # Latest sync from extraction status if available
    try:
        from db.db_manager import get_extraction_status
        estatus = get_extraction_status(date_str)
        if estatus:
            ts_list = [v["timestamp"] for v in estatus.values() if "timestamp" in v]
            if ts_list:
                macro_health["last_data_fetch"] = max(ts_list)
    except Exception:
        pass

    return inverter_health, macro_health, sensor_data, plant_drop_history, macro_health["grid_limit"], poa_val


def _run_dc_analysis(dc_df, date_str, inverter_health):
    """Run MPPT DC fault analysis and merge per-inverter details into inverter_health.
    Mutates inverter_health in place. Returns dc_faults.
    """
    logger.info("Evaluating MPPT DC Data...")
    md_report_path = DATA_DIR / f"mppt_analysis_report_{date_str}.md"
    dc_analysis_results = analyze_dc_current(dc_df, md_report_path, date_str)

    if isinstance(dc_analysis_results, dict):
        dc_faults = dc_analysis_results.get("faults", [])
        mppt_details = dc_analysis_results.get("mppt_details", {})
    else:
        dc_faults = dc_analysis_results if dc_analysis_results else []
        mppt_details = {}

    # Add MPPT details to inverter_health
    for inv_label, details in mppt_details.items():
        if inv_label in inverter_health:
            inverter_health[inv_label]["mppt_data"] = details

    return dc_faults


def _evaluate_alarms(date_str, settings, macro_health, inverter_health, plant_drop_history, dc_faults, current_grid_limit, daylight_start, actual_sunset, poa_val, ac_df):
    """Evaluate all site-wide and per-inverter alarms, dispatch Telegram notifications.

    Returns (current_active, historical_trail, timestamp) for the analysis snapshot.
    """
    # Build JSON snapshot and process anomalies
    timestamp = datetime.now().isoformat(timespec="seconds")

    # Load previous state (check in-memory cache first to avoid race conditions with background persistence)
    last_snap = LATEST_SNAPSHOT_CACHE.get(date_str)
    if last_snap is None:
        try:
            from db.db_manager import load_latest_snapshot
            last_snap = load_latest_snapshot(date_str)
        except Exception:
            last_snap = None

    historical_trail = []
    active_anomalies_prev = []

    if last_snap:
        historical_trail = last_snap.get("historical_trail", [])
        active_anomalies_prev = last_snap.get("active_anomalies", [])

    current_active = []

    # We need a quick lookup of previous alarms
    prev_alarm_map = {a.get("id"): a for a in active_anomalies_prev}

    tg_groups = {} # { "Category": [ "Message line 1", "Message line 2" ] }

    def add_tg_msg(category, line):
        if category not in tg_groups: tg_groups[category] = []
        if line not in tg_groups[category]:
            tg_groups[category].append(line)

    # --- USER ALARM PREFERENCES ---
    prefs = settings.get("alert_preferences", {})
    def should_alert(category, target):
        # Default to True if preference is missing
        return prefs.get(category, {}).get(target, True)

    # --- TELEGRAM RE-FIRE RULES ---
    # To avoid spamming the technician:
    # Critical (red): re-fire every 4 hours while active.
    # Non-critical (yellow/grey): re-fire every 8 hours while active.
    now_dt = datetime.fromisoformat(timestamp)
    TG_REFIRE_CRIT_SEC = 14400   # 4 hours
    TG_REFIRE_NONCRIT_SEC = 28800 # 8 hours
    TG_REFIRE_ISO_SEC = 3600      # insulation fault: every hour until back above the threshold

    def should_send_tg(alarm: dict) -> bool:
        """Decide whether to push a Telegram message for this active alarm now."""
        alarm_id = alarm.get("id", "")
        # _tg_cooldown persists across cycles even when the alarm object is recreated
        last_sent = _tg_cooldown.get(alarm_id) or alarm.get("last_tg_sent")
        if not last_sent:
            return True  # First time notifying

        severity = alarm.get("severity", "yellow")
        threshold = TG_REFIRE_CRIT_SEC if severity == "red" else TG_REFIRE_NONCRIT_SEC
        if alarm_id.startswith("ISO_"):
            threshold = TG_REFIRE_ISO_SEC

        try:
            last_dt = datetime.fromisoformat(last_sent)
            return (now_dt - last_dt).total_seconds() >= threshold
        except Exception:
            return True

    def fire_tg(alarm: dict, category: str, line: str) -> None:
        """Queue a Telegram line and stamp the alarm with the send time only when actually queued."""
        severity = alarm.get("severity", "yellow")
        if severity == "red" or "GRID" in category:
            add_tg_msg(category, line)
            alarm["last_tg_sent"] = timestamp
            alarm["last_tg_severity"] = severity
            _tg_cooldown[alarm.get("id", "")] = timestamp

    # Track ALL evaluated IDs to prevent filtered alerts from leaking back in via cleanup loop
    checked_ids = set()

    # --- Site-Wide Data Drop Alarms ---
    active_site_drop_ids = set()
    # Handle site data drop alerts with preferences
    site_comm_db = should_alert("plant_drop", "dashboard")
    site_comm_tg = should_alert("plant_drop", "telegram")

    for idx, gap in enumerate(plant_drop_history):
        drop_alarm_id = f"SITE_DATA_GAP_{gap['start'].replace(':', '')}"
        active_site_drop_ids.add(drop_alarm_id)
        checked_ids.add(drop_alarm_id)

        message = f"Interruzione dati dalle {gap['start']} alle {gap['end']} ({gap['duration']} min)."
        if gap['type'] == "POST-PRODUCTION DROP":
            # Suppress if irradiance is low (likely evening)
            poa = macro_health.get("poa", 100) 
            if poa is not None and poa < 10:
                continue
            message = f"Interruzione dati globale dalle {gap['start']}, non ancora ripristinata."

        if drop_alarm_id in prev_alarm_map:
            alarm = prev_alarm_map[drop_alarm_id]
            alarm["message"] = message  # refresh duration/end time
        else:
            alarm = {
                "id": drop_alarm_id,
                "inverter": "SITE",
                "type": gap['type'],
                "severity": "red",
                "trip_time": gap['start'],
                "message": message
            }

        if site_comm_db:
            current_active.append(alarm)
        if site_comm_tg and should_send_tg(alarm):
            fire_tg(alarm, alarm['type'], f"📡 *{alarm['type']}* (SITE)\n{alarm['message']}")

    # Recover resolved site drops
    for past_alarm_id, past_alarm in prev_alarm_map.items():
        if past_alarm_id.startswith("SITE_DATA_GAP_") and past_alarm_id not in active_site_drop_ids:
            past_alarm["recovery_time"] = timestamp
            historical_trail.append(past_alarm)
            checked_ids.add(past_alarm_id)
            if should_alert("recovery", "telegram"):
                add_tg_msg("RIPRISTINO", f"✅ {past_alarm['type']} (SITO)")

    # Retire the legacy SITE_DATA_DROP id (flat id, never re-created)
    if "SITE_DATA_DROP" in prev_alarm_map:
        checked_ids.add("SITE_DATA_DROP")
        prev_alarm = prev_alarm_map["SITE_DATA_DROP"]
        prev_alarm["recovery_time"] = timestamp
        historical_trail.append(prev_alarm)
        if should_alert("recovery", "telegram"):
            add_tg_msg("RIPRISTINO", f"✅ INTERRUZIONE DATI SITO (pulizia)")

    # --- Site-Wide Plant Outage (Blackout) Alarm ---
    outage_alarm_id = "PLANT_OUTAGE"

    ac_cols = [c for c in ac_df.columns if "Potenza AC" in c] if ac_df is not None else []
    ac_row, _ = _pick_latest_valid_row(ac_df, ac_cols) if ac_cols else (None, None)
    ora = 0.0
    avg_ac_power = 0.0
    if ac_row is not None:
        try:
            ora = float(ac_row.get("Ora", 0))
        except Exception:
            ora = 0.0

        ac_valid_vals = []
        for c in ac_cols:
            val = ac_row.get(c)
            if pd.notna(val) and str(val).strip().lower() not in ("x", ""):
                try:
                    ac_valid_vals.append(float(val))
                except Exception:
                    pass
        if ac_valid_vals:
            avg_ac_power = sum(ac_valid_vals) / len(ac_valid_vals)

    has_ac_data = (ac_row is not None and any(pd.notna(ac_row.get(c)) and str(ac_row.get(c)).strip().lower() not in ['x', ''] for c in ac_cols))
    is_daylight = (daylight_start + 0.5 <= ora <= actual_sunset - 0.5)
    is_poa_active = (poa_val is not None and poa_val >= 100.0)
    is_power_zero = (avg_ac_power is not None and avg_ac_power < 2000.0)
    is_grid_active = (current_grid_limit > 5.0)

    is_outage = has_ac_data and is_daylight and is_poa_active and is_power_zero and is_grid_active

    if is_outage:
        checked_ids.add(outage_alarm_id)
        message = f"Allarme blackout: produzione impianto a zero ({format_ora(ora)}) con irraggiamento a {poa_val:.1f} W/m²."

        if outage_alarm_id in prev_alarm_map:
            alarm = prev_alarm_map[outage_alarm_id]
            alarm["message"] = message  # refresh message/time
        else:
            alarm = {
                "id": outage_alarm_id,
                "inverter": "SITE",
                "type": "PLANT OUTAGE",
                "severity": "red",
                "trip_time": timestamp,
                "message": message
            }

        if site_comm_db:
            current_active.append(alarm)
        if site_comm_tg and should_send_tg(alarm):
            fire_tg(alarm, "PLANT OUTAGE", f"🚨 *PLANT OUTAGE* (SITE)\n{alarm['message']}")
    else:
        if outage_alarm_id in prev_alarm_map:
            past_alarm = prev_alarm_map[outage_alarm_id]
            past_alarm["recovery_time"] = timestamp
            historical_trail.append(past_alarm)
            checked_ids.add(outage_alarm_id)
            if should_alert("recovery", "telegram"):
                add_tg_msg("RIPRISTINO", f"✅ PLANT OUTAGE (SITO) ripristinato")

    # --- Grid Limit Change Alarm ---
    grid_alarm_id = "GRID_LIMIT_CHANGE"
    checked_ids.add(grid_alarm_id)

    # Standard is 87.6% (maximum allowed for this plant)
    STANDARD_LIMIT = 87.6
    current_limit = macro_health.get("grid_limit", STANDARD_LIMIT)

    # We alert if the limit drops BELOW 87.6%
    if current_limit < (STANDARD_LIMIT - 0.01):
        if grid_alarm_id in prev_alarm_map:
            alarm = prev_alarm_map[grid_alarm_id]
            alarm["type"]    = "Limitazione da Rete"
            alarm["message"] = f"Limite produzione rete al {current_limit:.1f}% (Sotto il max. impianto 87.6%)."
            alarm["severity"] = "red"
        else:
            alarm = {
                "id": grid_alarm_id,
                "inverter": "GRID",
                "type": "Limitazione da Rete",
                "severity": "red",
                "trip_time": timestamp,
                "message": f"Limite produzione rete sceso al {current_limit:.1f}% (Sotto il max. impianto 87.6%)."
            }
        if should_alert("grid_limit_change", "dashboard"):
            current_active.append(alarm)
        if should_alert("grid_limit_change", "telegram") and should_send_tg(alarm):
            fire_tg(alarm, "Limitazione da Rete", f"🚨 *Limitazione da Rete*\nLimite ora al *{current_limit:.1f}%* (Sotto il massimo consentito 87.6%)")
    else:
        if grid_alarm_id in prev_alarm_map:
            past_alarm = prev_alarm_map[grid_alarm_id]
            past_alarm["recovery_time"] = timestamp
            historical_trail.append(past_alarm)
            checked_ids.add(grid_alarm_id)
            if should_alert("recovery", "telegram"):
                add_tg_msg("RIPRISTINO", f"✅ LIMITE RETE ripristinato al {current_limit:.1f}%")

    # --- MQTT Pulse Alert ---
    mqtt_alarm_id = "MQTT_PULSE_LOST"
    checked_ids.add(mqtt_alarm_id)

    link_status_path = ROOT / "db" / "link_status.json"
    link_info = {"status": "offline"}
    if link_status_path.exists():
        try:
            with open(link_status_path, "r") as f:
                link_info = json.load(f)
            if "last_heartbeat" in link_info:
                last_ts = datetime.fromisoformat(link_info["last_heartbeat"])
                if (datetime.now() - last_ts).total_seconds() > 300: # 5 minutes
                    link_info["status"] = "stale"
        except:
            pass

    if link_info["status"] != "online":
        msg = "Link MQTT Bridge OFFLINE." if link_info["status"] == "offline" else "Link MQTT Bridge INATTIVO (ultimo dato > 5 min fa)."
        if mqtt_alarm_id in prev_alarm_map:
            alarm = prev_alarm_map[mqtt_alarm_id]
            alarm["message"] = msg
        else:
            alarm = {
                "id": mqtt_alarm_id,
                "inverter": "MQTT",
                "type": "LINK MQTT PERSO",
                "severity": "red",
                "trip_time": timestamp,
                "message": msg
            }
        if should_alert("mqtt_pulse", "dashboard"):
            current_active.append(alarm)
        if should_alert("mqtt_pulse", "telegram") and should_send_tg(alarm):
            fire_tg(alarm, "MQTT", f"📡 *LINK MQTT {link_info['status'].upper()}*")
    else:
        if mqtt_alarm_id in prev_alarm_map:
            past_alarm = prev_alarm_map[mqtt_alarm_id]
            past_alarm["recovery_time"] = timestamp
            historical_trail.append(past_alarm)
            checked_ids.add(mqtt_alarm_id)
            if should_alert("recovery", "telegram"):
                add_tg_msg("RIPRISTINO", f"✅ LINK MQTT ripristinato")

    # --- VCOM Outage Alert ---
    vcom_alarm_id = "VCOM_PORTAL_DOWN"
    checked_ids.add(vcom_alarm_id)
    try:
        from db.vcom_status_helpers import get_vcom_status
        vcom_info = get_vcom_status()
    except Exception:
        vcom_info = {"status": "online"}

    if vcom_info.get("status") == "down":
        err_msg = vcom_info.get("error_message") or "Portale VCOM non raggiungibile (Nginx / Errore HTTP)"
        http_code = vcom_info.get("http_code", 404)
        msg = f"PORTALE VCOM DOWN ({err_msg})"
        
        if vcom_alarm_id in prev_alarm_map:
            alarm = prev_alarm_map[vcom_alarm_id]
            alarm["message"] = msg
        else:
            alarm = {
                "id": vcom_alarm_id,
                "inverter": "VCOM",
                "type": "PORTALE VCOM DOWN",
                "severity": "red",
                "trip_time": timestamp,
                "message": msg
            }
        current_active.append(alarm)
        if should_send_tg(alarm):
            fire_tg(alarm, "VCOM", f"🚨 *ALLARME PORTALE VCOM DOWN*\nImpossibile raggiungere vcom.meteocontrol.com\n_Dettaglio_: `{err_msg}` (Codice HTTP: {http_code})")
    else:
        if vcom_alarm_id in prev_alarm_map:
            past_alarm = prev_alarm_map[vcom_alarm_id]
            past_alarm["recovery_time"] = timestamp
            historical_trail.append(past_alarm)
            checked_ids.add(vcom_alarm_id)
            add_tg_msg("RIPRISTINO", "✅ *PORTALE VCOM RIPRISTINATO*\nIl portale Meteocontrol VCOM è di nuovo raggiungibile.")

    # --- Tracker Comms Alert ---
    try:
        from db.db_manager import get_all_tracker_status
        trackers = get_all_tracker_status()
        if trackers:
            TOTAL_TRACKERS = 370
            connected_count = len([t for t in trackers if t.get("mode")])

            if connected_count < TOTAL_TRACKERS * 0.9: # More than 10% offline
                tracker_alarm_id = "TRACKER_MASS_OFFLINE"
                checked_ids.add(tracker_alarm_id)

                msg = f"{TOTAL_TRACKERS - connected_count} tracker offline o senza dati."
                if tracker_alarm_id in prev_alarm_map:
                    alarm = prev_alarm_map[tracker_alarm_id]
                    alarm["message"] = msg
                else:
                    alarm = {
                        "id": tracker_alarm_id,
                        "inverter": "TRACKER",
                        "type": "TRACKER OFFLINE DI MASSA",
                        "severity": "yellow",
                        "trip_time": timestamp,
                        "message": msg
                    }
                if should_alert("tracker_comm", "dashboard"):
                    current_active.append(alarm)
                if should_alert("tracker_comm", "telegram") and should_send_tg(alarm):
                    fire_tg(alarm, "TRACKER", f"🛰️ *ALLARME TRACKER*\n{msg}")
            else:
                if "TRACKER_MASS_OFFLINE" in prev_alarm_map:
                    past_alarm = prev_alarm_map["TRACKER_MASS_OFFLINE"]
                    past_alarm["recovery_time"] = timestamp
                    historical_trail.append(past_alarm)
                    checked_ids.add("TRACKER_MASS_OFFLINE")
                    if should_alert("recovery", "telegram") and past_alarm.get("severity") == "red":
                        add_tg_msg("RIPRISTINO", f"✅ Connettività tracker ripristinata")
    except Exception as e:
        logger.debug(f"Tracker alert check failed: {e}")

    def _format_elapsed_duration(trip_time_str: str) -> str:
        if not trip_time_str:
            return ""
        try:
            if "T" in trip_time_str:
                trip_dt = datetime.fromisoformat(trip_time_str)
            else:
                trip_dt = datetime.strptime(f"{date_str} {trip_time_str}", "%Y-%m-%d %H:%M")
            duration_min = int(round((datetime.now() - trip_dt).total_seconds() / 60))
            if duration_min <= 0:
                return "appena rilevato"
            if duration_min < 60:
                return f"attivo da {duration_min} min"
            hrs, mins = divmod(duration_min, 60)
            return f"attivo da {hrs} h {mins} min" if mins > 0 else f"attivo da {hrs} h"
        except Exception as e:
            logger.error(f"Error calculating alarm duration: {e}")
            return ""

    # --- Substation / Cabin Offline Alarms (all 12 inverters of TX1/TX2/TX3 down) ---
    CABIN_NAMES = {"TX1": "Cabina Est", "TX2": "Cabina Centro", "TX3": "Cabina Ovest"}
    offline_cabins = set()
    for tx in ("TX1", "TX2", "TX3"):
        cabin_alarm_id = f"SUB_OFFLINE_{tx}"
        checked_ids.add(cabin_alarm_id)

        tx_invs = [f"{tx}-{i:02d}" for i in range(1, 13)]
        tx_health = [inverter_health.get(f"INV {iid}", {}) for iid in tx_invs]
        comms_lost_count = sum(1 for h in tx_health if h.get("comms_lost_flag"))
        zero_power_count = sum(
            1 for h in tx_health
            if h.get("comms_lost_flag") or h.get("ac_v") is None or (isinstance(h.get("ac_v"), (int, float)) and h.get("ac_v") <= 50.0)
        )

        other_health = [inverter_health.get(f"INV {iid}", {}) for iid in INVERTER_IDS if not iid.startswith(tx)]
        other_reporting = sum(1 for h in other_health if not h.get("comms_lost_flag") and h.get("ac_v") is not None)
        other_producing = sum(1 for h in other_health if isinstance(h.get("ac_v"), (int, float)) and h.get("ac_v") > 500.0)

        is_cabin_comms_offline = (comms_lost_count == 12 and other_reporting >= 6)
        is_cabin_power_offline = (
            zero_power_count == 12
            and other_producing >= 6
            and (daylight_start <= ora <= actual_sunset)
            and (poa_val is not None and poa_val >= 50.0)
            and current_grid_limit > 5.0
        )

        if is_cabin_comms_offline or is_cabin_power_offline:
            offline_cabins.add(tx)
            prev_cabin = prev_alarm_map.get(cabin_alarm_id)
            trip_time = prev_cabin.get("trip_time", timestamp) if prev_cabin else timestamp
            dur_label = _format_elapsed_duration(trip_time) or "appena rilevato"
            if is_cabin_comms_offline:
                cabin_msg = (
                    f"Intera sottostazione {tx} ({CABIN_NAMES[tx]}) OFFLINE: 12/12 inverter senza comunicazione/telemetria "
                    f"({dur_label}) — verificare interruttore MT cabina o datalogger."
                )
            else:
                cabin_msg = (
                    f"Intera sottostazione {tx} ({CABIN_NAMES[tx]}) FERMA: 0 kW su 12/12 inverter con impianto in produzione "
                    f"({dur_label}) — probabile sgancio cabina MT."
                )

            if prev_cabin:
                alarm = prev_cabin
                alarm["inverter"] = f"CABINA {tx}"
                alarm["type"] = "CABINA OFFLINE"
                alarm["severity"] = "red"
                alarm["message"] = cabin_msg
            else:
                alarm = {
                    "id": cabin_alarm_id,
                    "inverter": f"CABINA {tx}",
                    "type": "CABINA OFFLINE",
                    "severity": "red",
                    "trip_time": trip_time,
                    "message": cabin_msg,
                }

            if should_alert("plant_drop", "dashboard") or should_alert("inverter_trip", "dashboard"):
                current_active.append(alarm)
            if (should_alert("inverter_trip", "telegram") or should_alert("plant_drop", "telegram")) and should_send_tg(alarm):
                fire_tg(alarm, "CABINA OFFLINE", f"🚨 *CABINA {tx} ({CABIN_NAMES[tx]}) OFFLINE*\n{cabin_msg}")
        else:
            if cabin_alarm_id in prev_alarm_map:
                past_alarm = prev_alarm_map[cabin_alarm_id]
                past_alarm["recovery_time"] = timestamp
                historical_trail.append(past_alarm)
                _tg_cooldown.pop(cabin_alarm_id, None)
                if should_alert("recovery", "telegram"):
                    add_tg_msg("RIPRISTINO", f"✅ CABINA {tx} ({CABIN_NAMES[tx]}) tornata online")

    # --- Per-Inverter Alarms ---
    thresh = settings.get("thresholds", DEFAULT_SETTINGS["thresholds"])
    pr_yellow_thresh = thresh["pr"].get("yellow", 75.0)
    pr_green_thresh  = thresh["pr"].get("green", 85.0)

    for inv_id in INVERTER_IDS:
        inv_label = f"INV {inv_id}"
        inv_tx = inv_id.split("-")[0]
        h = inverter_health.get(inv_label, {})

        # --- 1. COMMS LOST ---
        comms_alarm_id = f"{inv_id}_COMMS_LOST"
        checked_ids.add(comms_alarm_id)
        is_comms_lost = h.get("comms_lost_flag", False)

        if is_comms_lost:
            is_day_prod = (
                (daylight_start <= ora <= actual_sunset)
                and ((poa_val is not None and poa_val >= 50.0) or avg_ac_power >= 1000.0)
            )
            if inv_tx in offline_cabins:
                comms_sev = "grey"
                comms_msg = f"Cabina {inv_tx} offline — nessun dato telemetrico per questo inverter."
            elif is_day_prod:
                comms_sev = "red"
                comms_msg = "Comunicazione inverter persa durante produzione diurna — verificare inverter/Modbus."
            else:
                comms_sev = "grey"
                comms_msg = "Missing data for this inverter."

            if comms_alarm_id in prev_alarm_map:
                alarm = prev_alarm_map[comms_alarm_id]
                alarm["severity"] = comms_sev
                alarm["message"] = comms_msg
            else:
                alarm = {
                    "id": comms_alarm_id,
                    "inverter": inv_label,
                    "type": "COMUNICAZIONE PERSA",
                    "severity": comms_sev,
                    "trip_time": timestamp,
                    "message": comms_msg
                }
            if should_alert("comm_lost", "dashboard"):
                current_active.append(alarm)
            if comms_sev == "red" and should_alert("comm_lost", "telegram") and should_send_tg(alarm):
                fire_tg(alarm, "COM. PERSA", f"⚠️ {inv_label} — {comms_msg}")
        else:
            if comms_alarm_id in prev_alarm_map:
                prev_alarm = prev_alarm_map[comms_alarm_id]
                prev_alarm["recovery_time"] = timestamp
                historical_trail.append(prev_alarm)
                _tg_cooldown.pop(comms_alarm_id, None)
                if should_alert("recovery", "telegram") and prev_alarm.get("severity") == "red":
                    add_tg_msg("RIPRISTINO", f"✅ COMUNICAZIONE ({inv_label}) ripristinata")

        # --- 2. PR Alarm ---
        pr_alarm_id = f"{inv_id}_LOW_PR"
        checked_ids.add(pr_alarm_id)
        pr_val = h.get("raw_pr")
        is_stabilized = h.get("is_stabilized", True)

        # Suppress low PR alarms if the plant is curtailed or the inverter is offline
        is_curtailed = current_grid_limit < 87.0
        if pr_val is not None and is_stabilized and pr_val < pr_green_thresh and not is_curtailed and not is_comms_lost:
            is_critical_pr = pr_val < pr_yellow_thresh
            pr_cat      = "crit_pr" if is_critical_pr else "low_pr"
            pr_severity = "red"    if is_critical_pr else "yellow"
            pr_type     = "PR CRITICO" if is_critical_pr else "PR BASSO"

            if pr_alarm_id in prev_alarm_map:
                alarm = prev_alarm_map[pr_alarm_id]
                prev_sev = alarm.get("severity", "yellow")
                alarm["severity"] = pr_severity
                alarm["type"]     = pr_type
                alarm["message"]  = f"PR al {pr_val:.1f}% (Soglia: {pr_yellow_thresh}%)"
                alarm["pref_category"] = pr_cat
                if prev_sev != "red" and pr_severity == "red":
                    alarm.pop("last_tg_sent", None)
                    _tg_cooldown.pop(pr_alarm_id, None)
            else:
                alarm = {
                    "id": pr_alarm_id,
                    "inverter": inv_label,
                    "type": pr_type,
                    "severity": pr_severity,
                    "trip_time": timestamp,
                    "message": f"PR al {pr_val:.1f}% (Soglia: {pr_yellow_thresh}%)",
                    "pref_category": pr_cat
                }
            if should_alert(pr_cat, "dashboard"):
                current_active.append(alarm)
            if should_alert(pr_cat, "telegram") and should_send_tg(alarm):
                icon = "🚨" if is_critical_pr else "⚡"
                fire_tg(alarm, pr_type, f"{icon} {inv_label} — PR *{pr_val:.1f}%*")
        else:
            if pr_alarm_id in prev_alarm_map:
                prev_alarm = prev_alarm_map[pr_alarm_id]
                prev_alarm["recovery_time"] = timestamp
                historical_trail.append(prev_alarm)
                _tg_cooldown.pop(pr_alarm_id, None)
                orig_cat = prev_alarm.get("pref_category", "low_pr")
                orig_sev = prev_alarm.get("severity", "yellow")
                if should_alert("recovery", "telegram") and should_alert(orig_cat, "telegram"):
                    # Only send recovery to telegram if the original alert was critical (red)
                    if orig_sev == "red":
                        add_tg_msg("RIPRISTINO", f"✅ {prev_alarm['type']} ({inv_label}) ripristinato")

        # --- 3. AC Power Alarm ---
        ac_alarm_id = f"{inv_id}_LOW_AC"
        checked_ids.add(ac_alarm_id)
        ac_status = h.get("ac_power")
        # Mirror the PR stabilization gate: skip AC trip/low-power alarms during
        # the first STABILIZATION_MINUTES after plant start to avoid false positives
        # caused by inverters that take a few minutes longer to come online at dawn.
        ac_is_stabilized = h.get("is_stabilized", True)

        if ac_status in ["red", "yellow"] and ac_is_stabilized:
            ac_fault_kind = h.get("ac_fault_kind")
            ac_val = h.get("ac_v")
            peer_w = h.get("peer_ac_w")
            ac_ratio = h.get("ac_ratio")
            pr_val_ac = h.get("raw_pr")
            sustained_2p = bool(h.get("ac_sustained_2passes"))

            if ac_status == "red" and ac_fault_kind == "tripped":
                ac_cat  = "inverter_trip"
                ac_type = "INVERTER SCATTATO"
                ac_msg  = (
                    f"Produzione <5% della mediana impianto ({(ac_val or 0)/1000:.1f} kW vs {(peer_w or 0)/1000:.1f} kW) — probabilmente scattato."
                    if peer_w else "Produzione <5% della media impianto — probabilmente scattato."
                )
            elif ac_status == "red":
                ac_cat  = "ac_drop"
                ac_type = "POTENZA AC CRITICA"
                pct = int(round((ac_ratio or 0) * 100))
                ac_msg  = f"Potenza AC bloccata/ridotta a {(ac_val or 0)/1000:.1f} kW vs {(peer_w or 0)/1000:.1f} kW mediana impianto ({pct}%)."
            else:
                ac_cat  = "ac_drop"
                ac_type = "POTENZA AC BASSA"
                if ac_ratio is not None and peer_w:
                    pct = int(round(ac_ratio * 100))
                    ac_msg = f"Potenza sotto la mediana impianto ({(ac_val or 0)/1000:.1f} kW vs {(peer_w or 0)/1000:.1f} kW, {pct}%)."
                else:
                    ac_msg = "Potenza significativamente sotto la media impianto."

            try:
                req_ac_passes = min(10, max(1, int(round(float(settings.get("thresholds", {}).get("ac_crit_passes", 2))))))
            except (ValueError, TypeError):
                req_ac_passes = 2

            if ac_alarm_id in prev_alarm_map:
                alarm = prev_alarm_map[ac_alarm_id]
                prev_sev = alarm.get("severity", "yellow")
                prev_passes = int(alarm.get("crit_passes", 0))
                alarm["severity"] = ac_status
                alarm["type"] = ac_type
                alarm["message"] = ac_msg
                alarm["pref_category"] = ac_cat
                if ac_status == "red":
                    crit_passes = prev_passes + 1
                    if sustained_2p:
                        crit_passes = max(crit_passes, req_ac_passes)
                    alarm["crit_passes"] = crit_passes
                    if prev_sev != "red" or alarm.get("last_tg_severity") != "red":
                        alarm.pop("last_tg_sent", None)
                        _tg_cooldown.pop(ac_alarm_id, None)
                else:
                    alarm["crit_passes"] = 0
            else:
                init_passes = (req_ac_passes if sustained_2p else 1) if ac_status == "red" else 0
                alarm = {
                    "id": ac_alarm_id,
                    "inverter": inv_label,
                    "type": ac_type,
                    "severity": ac_status,
                    "trip_time": timestamp,
                    "message": ac_msg,
                    "pref_category": ac_cat,
                    "crit_passes": init_passes,
                }
            if should_alert(ac_cat, "dashboard"):
                current_active.append(alarm)

            ready_for_tg = (ac_status == "red") and (
                ac_fault_kind == "tripped" or alarm.get("crit_passes", 0) >= req_ac_passes
            )
            if ready_for_tg and should_alert(ac_cat, "telegram") and should_send_tg(alarm):
                if ac_fault_kind == "derated":
                    pct = int(round((ac_ratio or 0) * 100))
                    tg_line = (
                        f"🔴 *{inv_label}* — *{(ac_val or 0)/1000:.1f} kW* vs *{(peer_w or 0)/1000:.1f} kW* mediana (*{pct}%*)"
                        + (f" | PR *{pr_val_ac:.0f}%*" if pr_val_ac is not None else "")
                    )
                else:
                    tg_line = f"🔴 *{inv_label}* — *{(ac_val or 0)/1000:.1f} kW* (<5% mediana, scattato)"
                fire_tg(alarm, ac_type, tg_line)
        else:
            if ac_alarm_id in prev_alarm_map:
                prev_alarm = prev_alarm_map[ac_alarm_id]
                prev_alarm["recovery_time"] = timestamp
                historical_trail.append(prev_alarm)
                _tg_cooldown.pop(ac_alarm_id, None)
                orig_cat = prev_alarm.get("pref_category", "ac_drop")
                orig_sev = prev_alarm.get("severity", "yellow")
                if should_alert("recovery", "telegram") and should_alert(orig_cat, "telegram"):
                    # Only send recovery for critical trips
                    if orig_sev == "red":
                        add_tg_msg("RIPRISTINO", f"✅ {prev_alarm['type']} ({inv_label}) ripristinato")

        # --- 4. Temperature Alarm ---
        temp_alarm_id = f"TEMP_{inv_id}"
        checked_ids.add(temp_alarm_id)
        temp_status = h.get("temp")
        temp_val    = h.get("temp_v")

        if temp_status in ["red", "yellow"]:
            temp_cat  = "crit_temp" if temp_status == "red" else "high_temp"
            temp_type = "TEMPERATURA CRITICA" if temp_status == "red" else "TEMPERATURA ALTA"

            if temp_alarm_id in prev_alarm_map:
                alarm = prev_alarm_map[temp_alarm_id]
                prev_sev = alarm.get("severity", "yellow")
                alarm["severity"] = temp_status
                alarm["type"]     = temp_type
                alarm["message"]  = f"Temperatura {'critica' if temp_status == 'red' else 'alta'}: {temp_val}°C"
                alarm["pref_category"] = temp_cat
                if prev_sev != "red" and temp_status == "red":
                    alarm.pop("last_tg_sent", None)
                    _tg_cooldown.pop(temp_alarm_id, None)
            else:
                alarm = {
                    "id": temp_alarm_id,
                    "inverter": inv_label,
                    "type": temp_type,
                    "severity": temp_status,
                    "trip_time": timestamp,
                    "message": f"Temperatura {'critica' if temp_status == 'red' else 'alta'}: {temp_val}°C",
                    "pref_category": temp_cat
                }
            if should_alert(temp_cat, "dashboard"):
                current_active.append(alarm)
            if should_alert(temp_cat, "telegram") and should_send_tg(alarm):
                icon = "🔥" if temp_status == "red" else "🌡️"
                fire_tg(alarm, temp_type, f"{icon} {inv_label} — *{temp_val}°C*")
        else:
            if temp_alarm_id in prev_alarm_map:
                prev_alarm = prev_alarm_map[temp_alarm_id]
                prev_alarm["recovery_time"] = timestamp
                historical_trail.append(prev_alarm)
                _tg_cooldown.pop(temp_alarm_id, None)
                orig_cat = prev_alarm.get("pref_category", "high_temp")
                orig_sev = prev_alarm.get("severity", "yellow")
                if should_alert("recovery", "telegram") and should_alert(orig_cat, "telegram"):
                    if orig_sev == "red":
                        add_tg_msg("RIPRISTINO", f"✅ {prev_alarm['type']} ({inv_label}) ripristinato")

        # --- 5. Insulation Resistance (ISO) Alarm ---
        iso_alarm_id = f"ISO_{inv_id}"
        checked_ids.add(iso_alarm_id)
        iso_status = h.get("iso")
        iso_val    = h.get("iso_v")

        if iso_status == "red":
            if iso_alarm_id in prev_alarm_map:
                alarm = prev_alarm_map[iso_alarm_id]
            else:
                alarm = {
                    "id": iso_alarm_id,
                    "inverter": inv_label,
                    "type": "GUASTO ISOLAMENTO",
                    "severity": "red",
                    "trip_time": timestamp
                }

            duration_str = ""
            try:
                trip_time_str = alarm.get("trip_time")
                if trip_time_str:
                    if "T" in trip_time_str:
                        trip_dt = datetime.fromisoformat(trip_time_str)
                    else:
                        trip_dt = datetime.strptime(f"{date_str} {trip_time_str}", "%Y-%m-%d %H:%M")
                    duration_min = int(round((datetime.now() - trip_dt).total_seconds() / 60))
                    if duration_min <= 0:
                        duration_str = "appena rilevato"
                    elif duration_min < 60:
                        duration_str = f"attivo da {duration_min} min"
                    else:
                        hrs = duration_min // 60
                        mins = duration_min % 60
                        if mins > 0:
                            duration_str = f"attivo da {hrs} h {mins} min"
                        else:
                            duration_str = f"attivo da {hrs} h"
            except Exception as e:
                logger.error(f"Error calculating ISO alarm duration: {e}")

            msg_suffix = " — necessaria ispezione sul campo"
            if duration_str:
                msg_suffix += f" ({duration_str})"

            alarm["message"] = f"Resistenza isolamento critica: {iso_val} kΩ (Soglia: 50 kΩ){msg_suffix}"

            if should_alert("iso_fault", "dashboard"):
                current_active.append(alarm)
            if should_alert("iso_fault", "telegram") and should_send_tg(alarm):
                fire_tg(alarm, "GUASTO ISOLAMENTO", f"🔌 *GUASTO ISOLAMENTO* ({inv_label})\nValore: *{iso_val} kΩ*{msg_suffix}")
        else:
            if iso_alarm_id in prev_alarm_map:
                prev_alarm = prev_alarm_map[iso_alarm_id]
                prev_alarm["recovery_time"] = timestamp
                historical_trail.append(prev_alarm)
                _tg_cooldown.pop(iso_alarm_id, None)
                if should_alert("recovery", "telegram"):
                    add_tg_msg("RIPRISTINO", f"✅ GUASTO ISOLAMENTO ({inv_label}) ripristinato")

    # --- DC MPPT Faults Aggregation ---
    active_dc_fault_ids = set()
    inv_dc_summary = {} # { "INV TX1-05": { "crit": [], "warn": [], "alarms": [] } }

    for f in dc_faults:
        inv_id_f    = f["Inverter"]
        inv_label_f = f"INV {inv_id_f}"
        dc_alarm_id = f"DC_{inv_id_f}_MPPT_{f['MPPT']}"
        active_dc_fault_ids.add(dc_alarm_id)
        checked_ids.add(dc_alarm_id)

        is_crit  = f['Severity'] == "CRITICAL"
        dc_cat   = "dc_critical" if is_crit else "dc_warning"
        dc_type  = "DC CRITICO" if is_crit else "AVVISO DC"

        if inv_label_f not in inv_dc_summary:
            inv_dc_summary[inv_label_f] = {"crit": [], "warn": [], "alarms": []}

        if dc_alarm_id in prev_alarm_map:
            alarm = prev_alarm_map[dc_alarm_id]
            alarm["severity"] = "red" if is_crit else "yellow"
            alarm["type"]     = dc_type
            alarm["message"]  = f"{f['Type']} on MPPT {f['MPPT']} (Measured: {f['Measured']} A, Expected: {f['Expected']} A)"
        else:
            alarm = {
                "id": dc_alarm_id,
                "inverter": inv_label_f,
                "type": dc_type,
                "severity": "red" if is_crit else "yellow",
                "trip_time": timestamp,
                "message": f"{f['Type']} on MPPT {f['MPPT']} (Measured: {f['Measured']} A, Expected: {f['Expected']} A)"
            }

        if should_alert(dc_cat, "dashboard"):
            current_active.append(alarm)

        if should_alert(dc_cat, "telegram") and should_send_tg(alarm):
            if is_crit:
                inv_dc_summary[inv_label_f]["crit"].append(str(f['MPPT']))
            else:
                inv_dc_summary[inv_label_f]["warn"].append(str(f['MPPT']))
            inv_dc_summary[inv_label_f]["alarms"].append((alarm, dc_type))

    # Send aggregated DC alerts
    for inv_label, details in inv_dc_summary.items():
        if details["crit"]:
            mppt_list = ", ".join(details["crit"])
            msg = f"⚡ {inv_label} — DC CRITICO (MPPT: {mppt_list})"
            add_tg_msg("DC CRITICO", msg)
            for alarm, dtype in details["alarms"]:
                if alarm["severity"] == "red":
                    alarm["last_tg_sent"] = timestamp
                    _tg_cooldown[alarm.get("id", "")] = timestamp
        if details["warn"]:
            mppt_list = ", ".join(details["warn"])
            msg = f"🔌 {inv_label} — Avviso DC (MPPT: {mppt_list})"
            add_tg_msg("AVVISO DC", msg)
            for alarm, dtype in details["alarms"]:
                if alarm["severity"] != "red":
                    alarm["last_tg_sent"] = timestamp
                    _tg_cooldown[alarm.get("id", "")] = timestamp

    # Recover resolved DC faults
    for past_alarm_id, past_alarm in prev_alarm_map.items():
        if past_alarm_id.startswith("DC_") and past_alarm_id not in active_dc_fault_ids:
            past_alarm["recovery_time"] = timestamp
            historical_trail.append(past_alarm)
            checked_ids.add(past_alarm_id)
            _tg_cooldown.pop(past_alarm_id, None)
            if should_alert("recovery", "telegram") and past_alarm.get("severity") == "red":
                add_tg_msg("RIPRISTINO", f"✅ {past_alarm['type']} ({past_alarm['inverter']}) ripristinato")

    # Final recovery grouping
    if "RECOVERED" in tg_groups:
        try:
            import re # Local import to be absolutely safe
            raw_rec = tg_groups["RECOVERED"]
            grouped_rec = []
            type_map = {} # { "TYPE": [ "INV1", "INV2" ] }

            for msg in raw_rec:
                match = re.search(r'✅ (.*) \((.*)\)', msg)
                if match:
                    atype, target = match.groups()
                    if atype not in type_map: type_map[atype] = []
                    if target not in type_map[atype]: type_map[atype].append(target)
                else:
                    grouped_rec.append(msg)

            for atype, targets in type_map.items():
                if len(targets) > 3:
                    grouped_rec.append(f"✅ {atype} ({len(targets)} components recovered)")
                else:
                    grouped_rec.append(f"✅ {atype} ({', '.join(targets)})")
            tg_groups["RECOVERED"] = grouped_rec
        except Exception as e:
            logger.error(f"Error grouping recoveries: {e}")

    # Send Telegram updates grouped by type
    for category, lines in tg_groups.items():
        combined_msg = f"🔔 *{category}* ({timestamp})\n\n" + "\n".join(lines)
        send_telegram_notification(combined_msg, settings)

    # Preserve any other active anomalies that we didn't handle in this loop
    # (e.g. manually added alerts or categories not yet in the forensic loop)
    for a in active_anomalies_prev:
        aid = a.get("id")
        if aid not in checked_ids:
            current_active.append(a)

    return current_active, historical_trail, timestamp


def _persist_snapshot(date_str, timestamp, macro_health, inverter_health, current_active, historical_trail, downtime_tracker, sensor_data):
    """Assemble the analysis snapshot, cache it, and persist it (DB queue, JSON fallback)."""
    # Load extraction status for dashboard ingestion cards
    file_status = {}
    try:
        from db.db_manager import get_extraction_status
        file_status = get_extraction_status(date_str)
    except Exception:
        pass

    snapshot = {
        "macro_health": macro_health,
        "inverter_health": inverter_health,
        "active_anomalies": current_active,
        "historical_trail": historical_trail,
        "downtime_tracker": downtime_tracker,
        "file_status": file_status,
        "sensor_data": sensor_data
    }

    # Quality Guard: Validate that inverter_health has meaningful data before overwriting.
    # If the newly generated inverter_health is completely empty or all inverters are degraded/missing,
    # and a valid previous snapshot already exists, preserve the previous valid snapshot.
    valid_new_inverters = sum(
        1 for h in (inverter_health or {}).values()
        if isinstance(h, dict) and h.get("overall_status") in ("green", "yellow", "red")
    )
    prev_snapshot = LATEST_SNAPSHOT_CACHE.get(date_str)
    if prev_snapshot is None:
        try:
            from db.db_manager import load_latest_snapshot
            prev_snapshot = load_latest_snapshot(date_str)
        except Exception:
            prev_snapshot = None

    prev_valid_inverters = 0
    if prev_snapshot and isinstance(prev_snapshot.get("inverter_health"), dict):
        prev_valid_inverters = sum(
            1 for h in prev_snapshot["inverter_health"].values()
            if isinstance(h, dict) and h.get("overall_status") in ("green", "yellow", "red")
        )

    busy_path = ROOT / ".extraction_busy"
    if valid_new_inverters == 0 and prev_valid_inverters > 0 and busy_path.exists():
        logger.warning(
            f"[SNAPSHOT-GUARD] Refusing to overwrite valid snapshot ({prev_valid_inverters} active inverters) "
            f"with empty/degraded snapshot during active extraction. Preserving last known valid state."
        )
        return

    # Update in-memory cache immediately to prevent race conditions during rapid re-runs
    LATEST_SNAPSHOT_CACHE[date_str] = snapshot

    # Save snapshot to database via background single-writer queue
    try:
        from db.snapshot_queue import enqueue_snapshot
        enqueue_snapshot(date_str, timestamp, snapshot)
        logger.info(f"Enqueued analysis snapshot for {date_str} at {timestamp}")
    except Exception as e:
        logger.error(f"Failed to enqueue snapshot: {e}")
        # Fallback: write JSON file
        json_path = DATA_DIR / f"dashboard_data_{date_str}.json"
        existing_data = {}
        if json_path.exists():
            try:
                with open(json_path, "r", encoding="utf-8") as f:
                    existing_data = json.load(f)
            except Exception:
                pass
        existing_data[timestamp] = snapshot
        timestamps_sorted = sorted(existing_data.keys())
        if len(timestamps_sorted) > 50:
            for old_ts in timestamps_sorted[:-50]:
                del existing_data[old_ts]
        with open(json_path, "w", encoding="utf-8") as f:
            json.dump(existing_data, f, indent=2, cls=NumpyEncoder)
        logger.warning(f"[FALLBACK] Wrote JSON: {json_path}")


def analyze_site(date_str: str) -> None:
    """Main analysis: load data, compute health, write JSON."""
    plant_drop_history = []
    try:
        logger.info(f"Starting analysis for {date_str}...")

        metrics = _load_site_metrics(date_str)
        if metrics is None:
            return
        ac_df, pr_df, temp_df, dc_df, irrad_df, iso_df, attiva_df = metrics

        # Compute dynamic production start
        daylight_start, actual_sunset, theory_sunset = get_production_start_time(ac_df)
        logger.info(f"Dynamic Daylight Start detected at: {format_ora(daylight_start)}")
        logger.info(f"Dynamic Sunset (actual) at: {format_ora(actual_sunset)}")
        logger.info(f"Dynamic Sunset (theoretical) at: {format_ora(theory_sunset)}")

        settings = load_user_settings()

        inverter_health, macro_health, sensor_data, plant_drop_history, current_grid_limit, poa_val = _compute_health(
            date_str, ac_df, pr_df, temp_df, dc_df, irrad_df, iso_df, attiva_df,
            daylight_start, actual_sunset, theory_sunset, settings
        )

        dc_faults = _run_dc_analysis(dc_df, date_str, inverter_health)

        # Compute Downtime array
        logger.info("Evaluating downtime...")
        downtime_tracker = compute_downtime(ac_df, irrad_df, daylight_start=daylight_start, daylight_end=actual_sunset, settings=settings)

        current_active, historical_trail, timestamp = _evaluate_alarms(
            date_str, settings, macro_health, inverter_health, plant_drop_history,
            dc_faults, current_grid_limit, daylight_start, actual_sunset, poa_val, ac_df
        )

        _persist_snapshot(date_str, timestamp, macro_health, inverter_health, current_active, historical_trail, downtime_tracker, sensor_data)

        # Log summary
        logger.info(f"Health: {macro_health['online']} online, {macro_health['tripped']} tripped, "
                   f"{macro_health['comms_lost']} comms_lost")

    except Exception as e:
        logger.error(f"Analysis failed: {e}", exc_info=True)


# ---------------------------------------------------------------------------
# File Watcher
# ---------------------------------------------------------------------------

class MetricFileHandler(FileSystemEventHandler):
    """Watches for database or CSV file changes and triggers analysis."""
    def __init__(self):
        super().__init__()
        self.last_run = 0
        self.last_extraction_ts = None  # timestamp of the extraction we last analyzed
        self.debounce_seconds = 30  # 30s: coalesce rapid burst events without blocking 2-min data cycles
        self.is_running = False

    def on_created(self, event):
        if event.is_directory:
            return
        if event.src_path.endswith((".csv", ".db", ".db-wal", ".trigger")):
            time.sleep(1)
            self._check_and_analyze()

    def on_modified(self, event):
        if event.is_directory:
            return
        if event.src_path.endswith((".csv", ".db", ".db-wal", ".trigger")):
            self._check_and_analyze()

    def _check_and_analyze(self):
        if self.is_running:
            return

        # Guard: Defer analysis if extraction cycle is actively running
        busy_path = ROOT / ".extraction_busy"
        if busy_path.exists():
            try:
                age_s = time.time() - busy_path.stat().st_mtime
                if age_s < 1800:
                    logger.debug(f"[WATCHDOG] Extraction actively running ({int(age_s)}s) — deferring analysis until completion.")
                    return
                else:
                    logger.warning(f"[WATCHDOG] Removing stale .extraction_busy flag ({int(age_s)}s old).")
                    busy_path.unlink()
            except Exception:
                return

        now = time.time()
        if now - self.last_run < self.debounce_seconds:
            return

        self.is_running = True
        try:
            today = datetime.now().strftime("%Y-%m-%d")

            # 1. Check database for available metrics
            try:
                from db.db_manager import get_extraction_status
                estatus = get_extraction_status(today)
                if len(estatus) >= 5:
                    # Skip if we already analyzed this exact extraction run
                    latest_ts = max(
                        (v.get("timestamp") or "" for v in estatus.values() if isinstance(v, dict)),
                        default=""
                    )
                    if latest_ts and latest_ts == self.last_extraction_ts:
                        logger.debug("No new extraction since last analysis — skipping.")
                        self.last_run = time.time()
                        return
                    logger.info(f"DB has {len(estatus)} metrics for {today}. Analyzing...")
                    analyze_site(today)
                    self.last_extraction_ts = latest_ts
                    self.last_run = time.time()
                    return
            except Exception as e:
                logger.error(f"DB analysis check failed: {e}")

            # 2. Fallback: check CSV files
            required_prefixes = [
                "PR inverter", "Potenza AC", "Corrente DC",
                "Resistenza di isolamento", "Temperatura", "Irraggiamento"
            ]

            missing = []
            for prefix in required_prefixes:
                p1 = DATA_DIR / f"{prefix}_{today}.csv"
                p2 = DATA_DIR / f"{prefix.replace(' ', '_')}_{today}.csv"
                if not p1.exists() and not p2.exists():
                    missing.append(prefix)

            if not missing:
                logger.info(f"Complete CSV set for {today}. Analyzing...")
                analyze_site(today)
                self.last_run = time.time()
            else:
                # No data yet for today — update last_run so the fallback
                # timer doesn't fire every minute while data is absent.
                self.last_run = time.time()

        finally:
            self.is_running = False


def main():
    # Initialize databases on startup
    try:
        from db.db_manager import init_databases
        init_databases()
        logger.info("Databases initialized.")
    except Exception as e:
        logger.warning(f"Could not initialize databases: {e}")

    logger.info("Starting VCOM Watchdog (Final)...")
    logger.info(f"Monitoring: {DATA_DIR}")

    handler = MetricFileHandler()
    observer = Observer()
    observer.schedule(handler, str(DATA_DIR), recursive=False)

    # Also watch the DB directory — extraction writes vcom_data.db-wal on every commit
    db_dir = ROOT / "db"
    db_dir.mkdir(parents=True, exist_ok=True)
    observer.schedule(handler, str(db_dir), recursive=False)

    observer.start()

    try:
        while True:
            time.sleep(60) # Check every minute
            # Fallback: if no trigger received for 3 min, check for new extraction data
            if time.time() - handler.last_run > 180:
                logger.info("[TIMER] Fallback: Checking for new extraction data...")
                handler._check_and_analyze()
    except KeyboardInterrupt:
        logger.info("Shutting down...")
        observer.stop()
    observer.join()


if __name__ == "__main__":
    main()

# reload trigger
