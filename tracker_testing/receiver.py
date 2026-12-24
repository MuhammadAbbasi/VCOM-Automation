import sys
import json
import logging
from datetime import datetime
from pathlib import Path
import paho.mqtt.client as mqtt

# Add project root to sys.path
ROOT_DIR = Path(__file__).resolve().parent.parent
if str(ROOT_DIR) not in sys.path:
    sys.path.append(str(ROOT_DIR))

# --- Configuration ---
BROKER_IP = "localhost"  # Change to the broker's IP if not running locally
TOPIC_REQUEST = "telemetry/plant/sync/request"
TOPIC_ACK = "telemetry/plant/sync/ack"
TRACKER_TOTAL = 370          # trackers in the plant
TRACKER_MIN_SHARE = 0.9      # below this share connected, the batch is incomplete
TOPIC_HEARTBEAT = "telemetry/plant/heartbeat"
TOPIC_POWER_LIMIT = "telemetry/plant/power_limit"   # Logger4000 Active Power Limit (PPC), every 5 min
TOPIC_PLANT_LIVE = "telemetry/plant/live"           # Logger4000 AC power + string currents, every minute

# Ensure log directory exists
ROOT = Path(__file__).parent
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    handlers=[
        logging.FileHandler(ROOT / "receiver.log"),
        logging.StreamHandler()
    ]
)

# Corrections for known SCADA OCR misreads on specific NCU/TCU pairs.
# Key: (ncu, tcu) exactly as received. Value: correct tracker_no.
TRACKER_CORRECTIONS = {
    ("NCU_03", "TCU 04"): "Tracker 247",
    ("NCU_03", "TCU 92"): "Tracker 325",
}


def find_deviating_trackers(records: list, threshold: float) -> list:
    """Rule: a tracker only counts as faulted if BOTH actual_angle and
    target_angle are real (non-zero) readings that disagree by more than
    `threshold` degrees. A zero on either side is a legitimate resting/
    not-yet-initialized state, not a fault - don't alert on it.

    Evaluated per-record with its own try/except so one malformed OCR
    reading (non-numeric, missing) can't silently kill the deviation
    check - and therefore the Telegram alert - for the entire batch.
    """
    faulted = []
    for t in records:
        try:
            actual = float(t.get("actual_angle"))
            target = float(t.get("target_angle"))
        except (TypeError, ValueError):
            continue
        if actual == 0 or target == 0:
            continue
        deviation = abs(actual - target)
        if deviation > threshold:
            faulted.append({**t, "_deviation": deviation})
    return faulted


def on_connect(client, userdata, flags, reason_code, properties):
    if reason_code == 0:
        logging.info("Connected to MQTT Broker successfully.")
        client.subscribe(TOPIC_REQUEST, qos=1)
        client.subscribe(TOPIC_HEARTBEAT, qos=0)
        client.subscribe(TOPIC_POWER_LIMIT, qos=1)
        client.subscribe(TOPIC_PLANT_LIVE, qos=0)
        logging.info(f"Subscribed to: {TOPIC_REQUEST}, {TOPIC_HEARTBEAT}, {TOPIC_POWER_LIMIT} and {TOPIC_PLANT_LIVE}")
    else:
        logging.error(f"Connection failed with code {reason_code}")

def on_message(client, userdata, msg):
    try:
        payload = json.loads(msg.payload.decode())
        
        if msg.topic == TOPIC_HEARTBEAT:
            handle_heartbeat(payload)
        elif msg.topic == TOPIC_REQUEST:
            handle_sync_request(client, payload)
        elif msg.topic == TOPIC_POWER_LIMIT:
            handle_power_limit(payload)
        elif msg.topic == TOPIC_PLANT_LIVE:
            handle_plant_live(payload)
            
    except Exception as e:
        logging.error(f"Failed to process message on {msg.topic}: {e}")

def handle_heartbeat(payload):
    site_id = payload.get("site", "Unknown")
    status = payload.get("status", "unknown")
    logging.info(f"Heartbeat from {site_id}: {status}")
    
    # Update Link Status file for Dashboard
    status_file = ROOT_DIR / "db" / "link_status.json"
    try:
        status_data = {
            "last_heartbeat": datetime.now().isoformat(),
            "site": site_id,
            "status": status
        }
        with open(status_file, "w", encoding="utf-8") as f:
            json.dump(status_data, f)
    except Exception as e:
        logging.error(f"Failed to update link status: {e}")

def handle_sync_request(client, payload):
    site_id = payload.get("site", "Unknown")
    data = payload.get("data", [])
    
    logging.info(f"--- Incoming Sync Request ---")
    logging.info(f"Site ID: {site_id}")
    logging.info(f"Records: {len(data)}")

    # 2. DATA PROCESSING
    seen = set()
    unique_data = []
    duplicates = []
    
    for record in data:
        key = (record.get("ncu"), record.get("tcu"))
        if key in seen:
            duplicates.append(f"{key[0]} - {key[1]}")
        else:
            seen.add(key)
            unique_data.append(record)

    if duplicates:
        logging.warning(f"Detected {len(duplicates)} duplicates in batch.")

    # Apply tracker number corrections for known SCADA OCR misreads
    for record in unique_data:
        key = (record.get("ncu"), record.get("tcu"))
        if key in TRACKER_CORRECTIONS:
            original = record.get("tracker_no")
            record["tracker_no"] = TRACKER_CORRECTIONS[key]
            logging.info(f"Corrected {key}: {original} -> {record['tracker_no']}")

    # Send Telegram Summary
    try:
        import requests
        settings_path = ROOT_DIR / "user_settings.json"
        config = {}
        if settings_path.exists():
            with open(settings_path, "r", encoding="utf-8") as f:
                config = json.load(f)
        
        if config and config.get("telegram", {}).get("enabled"):
            token = config["telegram"]["bot_token"]
            # Use personal_id ONLY for tracker updates as requested
            chat_id = config["telegram"].get("personal_id")
            
            # compute some stats from unique_data
            total_trackers = len(unique_data)
            
            # Use dynamic deviation threshold from config (default to 5.0)
            dev_threshold = config.get("thresholds", {}).get("tracker_deviation", 5.0)
            deviating = find_deviating_trackers(unique_data, dev_threshold)
            critical_dev = len(deviating)

            # Check Telegram preference for tracker deviation (default to True)
            alert_pref_tg = config.get("alert_preferences", {}).get("tracker_deviation", {}).get("telegram", True)

            ncu_counts = {}
            for t in unique_data:
                ncu = t.get("ncu", "Unknown")
                ncu_counts[ncu] = ncu_counts.get(ncu, 0) + 1

            ncu_str = ", ".join([f"{str(k).replace('&', '&amp;').replace('<', '&lt;')}: {v}" for k, v in ncu_counts.items()])

            if critical_dev > 0 and alert_pref_tg:
                msg = f"🚨 <b>Tracker Deviation Alert</b>\n\n" \
                      f"• <b>Total Units:</b> {total_trackers}\n" \
                      f"• <b>NCUs:</b> {ncu_str}\n" \
                      f"• <b>Deviating (&gt;{dev_threshold}°):</b> {critical_dev}\n"

                for t in deviating[:10]:
                    ncu = str(t.get("ncu", "?")).replace("&", "&amp;").replace("<", "&lt;")
                    tcu = str(t.get("tcu", "?")).replace("&", "&amp;").replace("<", "&lt;")
                    tno = t.get("tracker_no")
                    label = f"{ncu}-{tcu}" + (f" ({tno})" if tno else "")
                    msg += f"  ⚠️ <code>{label}</code>: actual {t['actual_angle']}° vs target {t['target_angle']}° (Δ{t['_deviation']:.1f}°)\n"
                if critical_dev > 10:
                    msg += f"  … and {critical_dev - 10} more\n"

                if duplicates:
                    msg += f"\n⚠️ <b>Duplicates filtered:</b> {len(duplicates)}"

                resp = requests.post(f"https://api.telegram.org/bot{token}/sendMessage",
                             json={"chat_id": chat_id, "text": msg, "parse_mode": "HTML"}, timeout=15)
                resp.raise_for_status()
                logging.info(f"Telegram deviation alert sent: {[t.get('tracker_no') or t.get('tcu') for t in deviating]}")
            else:
                logging.info(f"No critical deviations ({critical_dev}) or Telegram alert disabled ({alert_pref_tg}). Skipping Telegram alert.")
    except Exception as te:
        logging.error(f"Failed to send Telegram summary: {te}")
        if hasattr(te, 'response') and te.response is not None:
            logging.error(f"Telegram response: {te.response.text}")

    # Save to database
    try:
        from db.db_manager import save_tracker_data
        save_tracker_data(unique_data)
        logging.info(f"Successfully saved {len(unique_data)} records to database.")
    except Exception as e:
        logging.error(f"Failed to save to database: {e}")

    # Save records for inspection as fallback
    filename = ROOT / f"sync_{site_id}_{datetime.now().strftime('%Y%m%d_%H%M%S')}.json"
    with open(filename, "w") as f:
         json.dump(data, f, indent=4)
    logging.info(f"Raw data saved to {filename.name}")

    # 3. Completeness: a tracker counts as connected when SCADA gave it a real state.
    #    Under 90 % of the plant, the ACK asks the publisher to verify the full data at its next run.
    connected = sum(1 for r in unique_data if r.get("mode") and r.get("mode") != "No State")
    complete = connected >= TRACKER_TOTAL * TRACKER_MIN_SHARE
    if not complete:
        logging.warning(f"Incomplete tracker data: {connected}/{TRACKER_TOTAL} connected "
                        f"(< {TRACKER_MIN_SHARE:.0%}) — publisher asked to verify at its next run")

    # 4. Send Handshake Acknowledgment (ACK)
    ack_payload = json.dumps({
        "status": "received",
        "site": site_id,
        "server_timestamp": datetime.now().isoformat(),
        "duplicates_ignored": len(duplicates),
        "connected": connected,
        "expected": TRACKER_TOTAL,
        "complete": complete,
        "verify_next_run": not complete,
    })
    client.publish(TOPIC_ACK, ack_payload, qos=1)
    logging.info(f"ACK sent to {site_id}")
    logging.info("-" * 30)


# --- Live plant data (Logger4000 TX1-TX3, every minute) ---
PLANT_LIVE_FILE = ROOT_DIR / "db" / "plant_live.json"     # latest reading only, read by /api/plant/live


def handle_plant_live(payload):
    """AC power, status and 24 string currents per inverter → db/plant_live.json (v2 map)."""
    payload["received_at"] = datetime.now().isoformat(timespec="seconds")
    tmp = PLANT_LIVE_FILE.with_suffix(".tmp")
    tmp.write_text(json.dumps(payload, separators=(",", ":")), encoding="utf-8")
    tmp.replace(PLANT_LIVE_FILE)
    try:
        _record_plant_power(payload)
    except Exception as e:
        logging.warning(f"[PLANT LIVE] power history not recorded: {e}")


def _record_plant_power(payload):
    """Logger4000 plant/TX active power every minute -> power_limit_history.db (Analisi overlay)."""
    import sqlite3
    ts = (payload.get("timestamp") or datetime.now().isoformat(timespec="seconds"))[:19]
    txs = {t.get("tx"): t for t in payload.get("transformers") or []}
    kw = lambda n: (txs.get(n) or {}).get("kw")
    ok = sum(1 for t in txs.values() if not t.get("error") and t.get("kw") is not None)
    con = sqlite3.connect(ROOT_DIR / "db" / "power_limit_history.db", timeout=10)
    try:
        con.execute("""CREATE TABLE IF NOT EXISTS plant_power (
            ts TEXT PRIMARY KEY, total_kw REAL, tx1_kw REAL, tx2_kw REAL, tx3_kw REAL, tx_ok INTEGER)""")
        con.execute("INSERT OR REPLACE INTO plant_power VALUES (?,?,?,?,?,?)",
                    (ts, payload.get("total_kw"), kw("TX1"), kw("TX2"), kw("TX3"), ok))
        con.commit()
    finally:
        con.close()


# --- Active Power Limit (Logger4000 TX1-TX3) ---
POWER_LIMIT_FILE = ROOT_DIR / "db" / "power_limit.json"   # single file: latest reading + recent events
POWER_LIMIT_MAX_EVENTS = 200

PL_STATUS_IT = {
    "not_following_ppc": "NON segue il limite PPC",
    "comm_error": "errore di comunicazione",
    "logger_unreachable": "Logger4000 non raggiungibile",
    "stopped": "inverter fermo",
    "low_power": "produzione bassa",
}


def _html(s):
    return str(s).replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")


def _send_group_telegram(msg: str):
    """Power-limit alerts go to the main group chat (telegram.chat_id)."""
    import requests
    settings_path = ROOT_DIR / "user_settings.json"
    config = json.loads(settings_path.read_text(encoding="utf-8")) if settings_path.exists() else {}
    tg = config.get("telegram", {})
    if not tg.get("enabled") or not tg.get("bot_token") or not tg.get("chat_id"):
        logging.info("[POWER LIMIT] Telegram disabled / not configured — alert not sent")
        return False
    resp = requests.post(f"https://api.telegram.org/bot{tg['bot_token']}/sendMessage",
                         json={"chat_id": tg["chat_id"], "text": msg, "parse_mode": "HTML"}, timeout=15)
    resp.raise_for_status()
    return True


POWER_LIMIT_HISTORY_DB = ROOT_DIR / "db" / "power_limit_history.db"   # per-inverter ratio every 15 min (Analisi)


def _record_power_limit_history(payload):
    """Append each inverter's Active Power Limit Ratio to db/power_limit_history.db."""
    import sqlite3
    ts = (payload.get("timestamp") or datetime.now().isoformat(timespec="seconds"))[:19]
    rows = []
    for i in payload.get("inverters") or []:
        if i.get("tx") and i.get("num"):
            rows.append((ts, f"{i['tx']}-{int(i['num']):02d}", i.get("limit_ratio_pct"),
                         None if i.get("limit_enabled") is None else int(bool(i.get("limit_enabled"))),
                         i.get("active_power_kw"),
                         None if i.get("running") is None else int(bool(i.get("running"))),
                         i.get("device_status")))
    if not rows:
        return
    con = sqlite3.connect(POWER_LIMIT_HISTORY_DB, timeout=10)
    try:
        con.execute("""CREATE TABLE IF NOT EXISTS power_limit_history (
            ts TEXT NOT NULL, inverter_id TEXT NOT NULL, ratio_pct REAL, enabled INTEGER, kw REAL,
            PRIMARY KEY (ts, inverter_id))""")
        have = {r[1] for r in con.execute("PRAGMA table_info(power_limit_history)")}
        for col, typ in (("running", "INTEGER"), ("device_status", "TEXT")):   # Standby ratio is not applied
            if col not in have:
                con.execute(f"ALTER TABLE power_limit_history ADD COLUMN {col} {typ}")
        con.executemany("INSERT OR REPLACE INTO power_limit_history "
                        "(ts, inverter_id, ratio_pct, enabled, kw, running, device_status) VALUES (?,?,?,?,?,?,?)", rows)
        con.commit()
    finally:
        con.close()


def _send_group_photo(caption: str, b64: str, filename: str | None):
    """Screenshot + caption to the main group. Telegram captions stop at 1024 characters."""
    import base64
    import requests
    settings_path = ROOT_DIR / "user_settings.json"
    config = json.loads(settings_path.read_text(encoding="utf-8")) if settings_path.exists() else {}
    tg = config.get("telegram", {})
    if not tg.get("enabled") or not tg.get("bot_token") or not tg.get("chat_id"):
        logging.info("[POWER LIMIT] Telegram disabled / not configured — alert not sent")
        return False
    long_text = len(caption) > 1000
    resp = requests.post(f"https://api.telegram.org/bot{tg['bot_token']}/sendPhoto",
                         data={"chat_id": tg["chat_id"], "parse_mode": "HTML",
                               "caption": (filename or "") if long_text else caption},
                         files={"photo": (filename or "screenshot.jpg", base64.b64decode(b64), "image/jpeg")},
                         timeout=60)
    resp.raise_for_status()
    if long_text:
        _send_group_telegram(caption)
    return True


def _plain(html: str) -> str:
    return html.replace("<b>", "").replace("</b>", "").replace("\n", " ").strip()


def handle_power_limit(payload):
    """Store the reading in db/power_limit.json and send the Telegram alerts it carries.
    The logger PC (power_limit_sync.py + alerts.py) decides every alert: states per inverter,
    3 wrong readings in a row to alert, 2 right ones to resolve, grouped texts (TX3-INV01 /
    "TX3: tutti i 12 inverter"), reminders, curtailment. Each alert may carry one screenshot."""
    now = datetime.now()
    try:
        _record_power_limit_history(payload)
    except Exception as e:
        logging.warning(f"[POWER LIMIT] history not recorded: {e}")
    try:
        from db import logger_fill            # VCOM gaps <- Logger4000 inverter AC power
        logger_fill.fill_recent_async()
    except Exception as e:
        logging.warning(f"[LOGGER FILL] not started: {e}")
    try:
        state = json.loads(POWER_LIMIT_FILE.read_text(encoding="utf-8")) if POWER_LIMIT_FILE.exists() else {}
    except Exception:
        state = {}
    alerts = payload.pop("alerts", None) or []
    shots = [a.pop("shot", None) for a in alerts]            # never stored in the json file
    ts = payload.get("timestamp") or now.isoformat(timespec="seconds")
    events = state.get("events", [])
    for a in alerts:
        events.insert(0, {"time": ts, "level": a.get("level"), "type": a.get("type"),
                          "text": _plain(a.get("text", ""))})
    payload["last_alerts"] = alerts
    state.update(latest=payload, received_at=now.isoformat(timespec="seconds"),
                 events=events[:POWER_LIMIT_MAX_EVENTS])
    try:
        tmp = POWER_LIMIT_FILE.with_suffix(".tmp")
        tmp.write_text(json.dumps(state, indent=1), encoding="utf-8")
        tmp.replace(POWER_LIMIT_FILE)
    except Exception as e:
        logging.error(f"[POWER LIMIT] Failed to save {POWER_LIMIT_FILE.name}: {e}")

    ref = payload.get("ppc_limit_pct")
    ref_txt = f"{ref:.1f}%" if ref is not None else "n/d"
    logging.info(f"[POWER LIMIT] ref {ref_txt} · {payload.get('total_active_power_kw')} kW · "
                 f"state {payload.get('state')} · open {len(payload.get('problems') or [])} · alerts {len(alerts)}")
    for a, shot in zip(alerts, shots):
        if a.get("kind") == "iso_mismatch":          # insulation check: the limit line does not apply
            footer = f"\n\nLogger4000 · {_html(ts.replace('T', ' ')[:16])}"
        else:
            footer = (f"\n\nLimite di riferimento <b>{ref_txt}</b> · Potenza impianto "
                      f"{payload.get('total_active_power_kw', 0):.0f} kW · {_html(ts.replace('T', ' ')[:16])}")
        if shot:
            footer += f"\n📷 {_html(a.get('shot_id'))}"
        msg = a.get("text", "") + footer
        try:
            sent = _send_group_photo(msg, shot, a.get("shot_name")) if shot else _send_group_telegram(msg)
            if sent:
                logging.info(f"[POWER LIMIT] Telegram {a.get('type')} sent ({', '.join(a.get('inverters') or []) or a.get('kind')})"
                             + (" with screenshot" if shot else ""))
        except Exception as e:
            logging.error(f"[POWER LIMIT] Telegram {a.get('type')} failed: {e}")


# --- Main Initialization ---
if __name__ == "__main__":
    client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id="DASHBOARD_HOST_RECEIVER")
    client.on_connect = on_connect
    client.on_message = on_message

    logging.info("Starting Dashboard Receiver Service...")
    try:
        client.connect(BROKER_IP, 1883, 60)
        client.loop_forever()
    except KeyboardInterrupt:
        logging.info("Receiver stopped by user.")
    except Exception as e:
        logging.error(f"Critical error: {e}")
