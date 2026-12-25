"""
plants/mammana/telegram_alerts.py — Telegram integration for @Mammana_bot.
"""

import html
import json
import logging
from typing import Optional

import requests

from plants.mammana.db import load_settings, save_settings

logger = logging.getLogger(__name__)

ALLOWED_UPDATES = ["message", "edited_message", "channel_post", "my_chat_member", "chat_member"]

BOT_COMMANDS = [
    {"command": "start",     "description": "Benvenuto e panoramica (collega il gruppo)"},
    {"command": "bind",      "description": "Collega questo gruppo agli allarmi Mammana"},
    {"command": "status",    "description": "Potenza, energia, POA e stato in tempo reale"},
    {"command": "plant",     "description": "Riepilogo sintetico impianto"},
    {"command": "alerts",    "description": "Guasti e anomalie attive"},
    {"command": "daily",     "description": "Report energia giornaliero"},
    {"command": "week",      "description": "Storico produzione ultimi 7 giorni"},
    {"command": "inverters", "description": "Matrice salute 20 inverter (T1–T4)"},
    {"command": "inverter",  "description": "Dettaglio singolo inverter (es. /inverter 1.1)"},
    {"command": "compare",   "description": "Confronto T1/T2/T3/T4 e linee MT L1/L2"},
    {"command": "peak",      "description": "Potenza di picco odierna e confronti"},
    {"command": "weather",   "description": "6 sensori irraggiamento e POA"},
    {"command": "uptime",    "description": "Disponibilità impianto oggi"},
    {"command": "help",      "description": "Lista completa comandi"},
]


def _esc(val: object) -> str:
    return html.escape(str(val or ""))


def get_bot_info(settings: Optional[dict] = None) -> dict:
    cfg = (settings or load_settings()).get("telegram", {})
    token = (cfg.get("bot_token") or "").strip()
    if not token:
        return {"ok": False, "error": "Bot token non configurato."}
    try:
        r = requests.get(f"https://api.telegram.org/bot{token}/getMe", timeout=10)
        data = r.json()
        if data.get("ok"):
            return {"ok": True, "bot": data["result"]}
        return {"ok": False, "error": data.get("description", "Errore getMe")}
    except Exception as exc:
        return {"ok": False, "error": str(exc)}


def set_bot_commands(settings: Optional[dict] = None) -> dict:
    """Register the slash-command menu directly on @Mammana_bot."""
    cfg = (settings or load_settings()).get("telegram", {})
    token = (cfg.get("bot_token") or "").strip()
    if not token:
        return {"ok": False, "error": "Bot token non configurato."}
    try:
        r = requests.post(
            f"https://api.telegram.org/bot{token}/setMyCommands",
            json={"commands": BOT_COMMANDS},
            timeout=10,
        )
        data = r.json()
        if data.get("ok"):
            logger.info("[MAMMANA TG] Registered %d bot commands on @Mammana_bot", len(BOT_COMMANDS))
            return {"ok": True, "count": len(BOT_COMMANDS)}
        return {"ok": False, "error": data.get("description", "Errore setMyCommands")}
    except Exception as exc:
        return {"ok": False, "error": str(exc)}


def discover_chats(settings: Optional[dict] = None, auto_save: bool = True) -> dict:
    """Query Telegram getUpdates for @Mammana_bot to discover linked group/private chats."""
    cfg_full = settings or load_settings()
    tg = cfg_full.get("telegram", {})
    token = (tg.get("bot_token") or "").strip()
    if not token:
        return {"ok": False, "chats": [], "error": "Bot token non configurato."}

    try:
        r = requests.get(
            f"https://api.telegram.org/bot{token}/getUpdates",
            params={"allowed_updates": json.dumps(ALLOWED_UPDATES)},
            timeout=12,
        )
        data = r.json()
        if not data.get("ok"):
            return {"ok": False, "chats": [], "error": data.get("description", "Errore Telegram API")}

        seen = {}
        for upd in data.get("result", []):
            chat = None
            for field in ("message", "edited_message", "channel_post", "my_chat_member", "chat_member"):
                obj = upd.get(field)
                if isinstance(obj, dict) and isinstance(obj.get("chat"), dict):
                    chat = obj["chat"]
                    break
            if not chat:
                continue
            cid = str(chat["id"])
            title = chat.get("title") or " ".join(
                x for x in [chat.get("first_name", ""), chat.get("last_name", "")] if x
            ).strip() or chat.get("username") or cid
            seen[cid] = {
                "chat_id": cid,
                "title": title,
                "type": chat.get("type", "unknown"),
                "username": chat.get("username", ""),
            }

        chats = list(seen.values())
        # Prefer group/supergroup over private when auto-saving
        chats.sort(key=lambda c: 0 if c["type"] in ("supergroup", "group") else 1)

        saved_chat_id = (tg.get("chat_id") or "").strip()
        if auto_save and not saved_chat_id and chats:
            saved_chat_id = chats[0]["chat_id"]
            save_settings({"telegram": {"chat_id": saved_chat_id}})
            logger.info(f"[MAMMANA TG] Auto-saved chat_id={saved_chat_id} ({chats[0]['title']})")

        return {
            "ok": True,
            "chats": chats,
            "chat_id": saved_chat_id,
            "message": (
                f"Trovate {len(chats)} chat per @Mammana_bot."
                if chats
                else "Nessuna chat trovata: scrivi /start@Mammana_bot o /bind@Mammana_bot nel gruppo e riprova."
            ),
        }
    except Exception as exc:
        logger.error(f"[MAMMANA TG] discover_chats error: {exc}")
        return {"ok": False, "chats": [], "error": str(exc)}


def send_telegram_message(
    text: str,
    settings: Optional[dict] = None,
    parse_mode: Optional[str] = "HTML",
    chat_id_override: Optional[str] = None,
) -> dict:
    """Send an alert or bot reply via @Mammana_bot, with plain-text fallback on format error."""
    cfg_full = settings or load_settings()
    tg = cfg_full.get("telegram", {})
    if not chat_id_override and not tg.get("enabled", True):
        return {"ok": False, "skipped": True, "error": "Telegram disabilitato nelle impostazioni."}

    token = (tg.get("bot_token") or "").strip()
    if not token:
        return {"ok": False, "error": "Bot token mancante."}

    chat_id = str(chat_id_override).strip() if chat_id_override else (tg.get("chat_id") or "").strip()
    if not chat_id:
        fallback_personal = (tg.get("personal_id") or "").strip()
        if fallback_personal:
            chat_id = fallback_personal
        else:
            return {
                "ok": False,
                "error": "Nessun chat_id configurato. Scrivi /bind@Mammana_bot nel gruppo Telegram per collegare la chat.",
            }

    payload = {
        "chat_id": chat_id,
        "text": text,
        "disable_web_page_preview": True,
    }
    if parse_mode:
        payload["parse_mode"] = parse_mode

    try:
        resp = requests.post(f"https://api.telegram.org/bot{token}/sendMessage", json=payload, timeout=15)
        data = resp.json()
        if data.get("ok"):
            logger.info(f"[MAMMANA TG] Sent message to chat_id={chat_id}")
            return {"ok": True, "chat_id": chat_id, "message_id": data.get("result", {}).get("message_id")}

        # Fallback to plain text if entity parsing failed
        desc = data.get("description", f"HTTP {resp.status_code}")
        if parse_mode and ("parse entities" in desc.lower() or "can't find end" in desc.lower()):
            payload.pop("parse_mode", None)
            resp2 = requests.post(f"https://api.telegram.org/bot{token}/sendMessage", json=payload, timeout=15)
            data2 = resp2.json()
            if data2.get("ok"):
                return {"ok": True, "chat_id": chat_id, "message_id": data2.get("result", {}).get("message_id")}
            desc = data2.get("description", desc)

        hint = ""
        if "chat not found" in desc.lower() or "bot can't initiate" in desc.lower():
            hint = " Scrivi /start@Mammana_bot o /bind@Mammana_bot nel gruppo oppure premi Avvia su https://t.me/Mammana_bot."
        logger.warning(f"[MAMMANA TG] Send failed ({chat_id}): {desc}")
        return {"ok": False, "chat_id": chat_id, "error": desc + hint}
    except Exception as exc:
        logger.error(f"[MAMMANA TG] Request exception: {exc}")
        return {"ok": False, "chat_id": chat_id, "error": str(exc)}


def send_test_message(settings: Optional[dict] = None, snapshot: Optional[dict] = None) -> dict:
    mh = (snapshot or {}).get("macro_health") or {}
    eval_date = (snapshot or {}).get("date", "—")
    eval_ora = (snapshot or {}).get("eval_ora", "—")
    kw = mh.get("total_ac_power_kw")
    kwh = mh.get("daily_energy_kwh")
    poa = mh.get("poa_wm2")
    online = mh.get("online")
    total = mh.get("total_inverters", 20)

    lines = [
        "<b>✅ Castellare Mammana SCADA — Test Telegram</b>",
        "Bot: <b>@Mammana_bot</b>",
        "Impianto: <b>7.296 MWp DC / 6.00 MW CEI 0-16</b> • 20 Inverter (T1 4 · T2 6 · T3 6 · T4 4)",
    ]
    if kw is not None:
        detail_lines = [
            f"\nUltimo snapshot (<b>{_esc(eval_date)} {_esc(eval_ora)}</b>):",
            f"• Potenza AC: <b>{kw:.1f} kW</b>",
            f"• Energia: <b>{(kwh or 0)/1000:.2f} MWh</b>",
        ]
        if poa is not None:
            detail_lines.append(f"• Irraggiamento POA: <b>{poa:.1f} W/m²</b>")
        detail_lines.append(f"• Inverter online: <b>{online}/{total}</b>")
        lines.append("\n".join(detail_lines))
    lines.append("\n🔗 https://mammana.monitoraggioget.it")
    return send_telegram_message("\n".join(lines), settings=settings)
