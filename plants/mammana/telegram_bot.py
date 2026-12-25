"""
plants/mammana/telegram_bot.py — Interactive Telegram Bot for Castellare Mammana (@Mammana_bot).

Mirrors Mazara's telegram_bot.py strictly for Mammana's available VCOM data
(Potenza AC, Potenza attiva, Irraggiamento) and exact 34-PCLM-EG11 topology
(T1–T4, MV feeder lines L1/L2, DDG1–DDG20, 18/19-string DC-kWp normalization).

Features:
  - Auto-binds group chat_id on my_chat_member (added to group) or /start / /bind
  - All 12 slash commands + /bind + /help
  - Automatic end-of-day /daily summary at 18:30 local time (once per day)

Run with:
    python -u plants/mammana/telegram_bot.py
"""

import html
import json
import logging
import sys
import time
from datetime import datetime
from logging.handlers import RotatingFileHandler
from pathlib import Path
from typing import Optional

ROOT = Path(__file__).resolve().parent.parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

if sys.platform == "win32" and hasattr(sys.stdout, "reconfigure"):
    try:
        sys.stdout.reconfigure(encoding="utf-8")
        sys.stderr.reconfigure(encoding="utf-8")
    except Exception:
        pass

import requests

from plants.mammana.db import get_available_dates, load_settings, load_snapshot, save_settings
from plants.mammana.telegram_alerts import ALLOWED_UPDATES, send_telegram_message, set_bot_commands

LOG_PATH = ROOT / "logs" / "mammana_telegram_bot.log"
LOG_PATH.parent.mkdir(parents=True, exist_ok=True)
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [MAMMANA_BOT] %(levelname)s %(message)s",
    handlers=[
        logging.StreamHandler(sys.stdout),
        RotatingFileHandler(LOG_PATH, maxBytes=100_000_000, backupCount=2, encoding="utf-8"),
    ],
)
logger = logging.getLogger("mammana_telegram_bot")

POLL_INTERVAL = 4
DASHBOARD_URL = "https://mammana.monitoraggioget.it"
DAILY_SUMMARY_HOUR = 18
DAILY_SUMMARY_MIN = 30
STATE_FILE = ROOT / "db" / "mammana_bot_state.json"


def _esc(val: object) -> str:
    return html.escape(str(val or ""))


def _load_bot_state() -> dict:
    if STATE_FILE.exists():
        try:
            return json.loads(STATE_FILE.read_text(encoding="utf-8"))
        except Exception:
            pass
    return {}


def _save_bot_state(state: dict) -> None:
    try:
        STATE_FILE.parent.mkdir(parents=True, exist_ok=True)
        STATE_FILE.write_text(json.dumps(state, indent=2), encoding="utf-8")
    except Exception:
        pass


def _get_latest_snapshot() -> Optional[dict]:
    return load_snapshot(None)


def _fmt_inv_label(a: dict) -> str:
    base = str(a.get("inverter", "?"))
    parts = [p for p in [a.get("ddg"), f"{a['tx']}/{a['mv_line']}" if a.get("tx") and a.get("mv_line") else a.get("tx")] if p]
    return f"{base} ({' • '.join(parts)})" if parts else base


def _eval_tag(snap: dict) -> str:
    mode = snap.get("eval_mode", "live")
    d = snap.get("date", "—")
    ora = snap.get("eval_ora", "--:--")
    return f"{d} {ora}" if mode == "live" else f"{d} {ora} (storico picco)"


# ---------------------------------------------------------------------------
# Command Response Builders (HTML parse mode — safe & clean)
# ---------------------------------------------------------------------------

HELP_TEXT = (
    "🌞 <b>Castellare Mammana — Guida Comandi</b>\n"
    "━━━━━━━━━━━━━━━━━━━━━━━━━━━\n"
    "<i>PCLM (VCOM 2171130) • 7.296 MWp DC / 6.00 MW CEI 0-16</i>\n\n"
    "<b>Stato Impianto</b>\n"
    "📊 /status — Potenza, energia, POA e stato\n"
    "🏭 /plant — Riepilogo sintetico impianto\n"
    "🚨 /alerts — Guasti e anomalie attive\n"
    "⏱ /uptime — Disponibilità impianto oggi\n"
    "🌤 /weather — 6 sensori irraggiamento e POA\n\n"
    "<b>Produzione</b>\n"
    "📅 /daily — Report energia giornaliero\n"
    "📆 /week — Storico produzione ultimi 7 giorni\n"
    "⚡ /peak — Potenza picco e confronti inverter\n\n"
    "<b>Analisi Inverter (T1–T4 / L1–L2)</b>\n"
    "🔌 /inverters — Matrice salute 20 inverter\n"
    "🔍 /inverter <code>1.1</code> — Dettaglio (ID, DDG o seriale)\n"
    "📊 /compare — Confronto T1/T2/T3/T4 e linee MT\n\n"
    "<b>Gruppo</b>\n"
    "🔗 /bind — Collega questo gruppo agli allarmi\n"
    f"🌐 <a href=\"{DASHBOARD_URL}\">Apri Dashboard Mammana</a>"
)


def build_status_message(snap: dict) -> str:
    mh = snap.get("macro_health", {})
    p_kw = mh.get("total_ac_power_kw", 0.0)
    p_str = f"{p_kw/1000:.2f} MW" if p_kw >= 1000 else f"{p_kw:.1f} kW"
    e_mwh = mh.get("daily_energy_mwh", 0.0)
    poa = mh.get("poa_wm2")
    glim = mh.get("grid_limit_pct", 100.0)

    lines = [
        "🌞 <b>Castellare Mammana — Stato Impianto</b>",
        f"🕐 Snapshot: <b>{_esc(_eval_tag(snap))}</b>",
        "━━━━━━━━━━━━━━━━━━━",
        "",
        f"⚡ <b>Potenza AC:</b>   {p_str} ({p_kw:.1f} kW)",
        f"🔋 <b>Energia:</b>      {e_mwh:.2f} MWh ({mh.get('daily_energy_kwh', 0):.0f} kWh)",
    ]
    if poa is not None:
        lines.append(f"☀️ <b>Irraggiamento:</b> {poa:.1f} W/m² (POA)")
    if glim < 99.5:
        lines.append(f"🔌 <b>Limite Rete:</b>  {glim:.1f}% (Limitazione attiva)")
    else:
        lines.append(f"🔌 <b>Limite Rete:</b>  {glim:.1f}% (Nominale)")

    lines += [
        "",
        f"🟢 Online: <b>{mh.get('online', 0)}/{mh.get('total_inverters', 20)}</b>"
        f"   🔴 Scattati: <b>{mh.get('tripped', 0)}</b>"
        f"   🔇 Com.: <b>{mh.get('comms_lost', 0)}</b>",
    ]

    alerts = snap.get("active_anomalies", [])
    if alerts:
        lines += ["", f"🚨 <b>Allarmi Attivi ({len(alerts)}):</b>"]
        for a in alerts[:6]:
            icon = "🔴" if str(a.get("severity", "")).lower() == "red" else "🟡"
            lines.append(f" • {icon} <code>{_esc(_fmt_inv_label(a))}</code> — {_esc(a.get('type', 'Anomalia'))}")
        if len(alerts) > 6:
            lines.append(f" <i>...e altri {len(alerts) - 6}</i>")
    else:
        lines += ["", "✅ Nessun allarme attivo"]

    lines.append(f"\n🔗 {DASHBOARD_URL}")
    return "\n".join(lines)


def build_plant_message(snap: dict) -> str:
    mh = snap.get("macro_health", {})
    poa = mh.get("poa_wm2")
    glim = mh.get("grid_limit_pct", 100.0)
    lines = [
        "🏭 <b>Castellare Mammana — Riepilogo</b>",
        f"🕐 {_esc(_eval_tag(snap))}",
        "━━━━━━━━━━━━━━━━━━━",
        "",
        f"🔋 <b>Energia:</b>         {mh.get('daily_energy_mwh', 0):.2f} MWh",
        f"⚡ <b>Picco:</b>           {mh.get('peak_ac_kw', 0):.1f} kW ({_esc(mh.get('peak_time') or '--:--')})",
        f"🟢 <b>Inverter Online:</b> {mh.get('online', 0)}/{mh.get('total_inverters', 20)}",
        f"☀️ <b>POA:</b>             {f'{poa:.1f} W/m²' if poa is not None else '—'}",
        f"🔌 <b>Limite Rete:</b>     {glim:.1f}%" + (" (Limitazione)" if glim < 99.5 else " (Nominale)"),
    ]
    alerts = snap.get("active_anomalies", [])
    if alerts:
        lines += ["", f"🚨 <b>Allarmi Attivi ({len(alerts)}):</b>"]
        for a in alerts[:3]:
            lines.append(f" • <b>{_esc(_fmt_inv_label(a))}</b>: {_esc(a.get('type', 'Anomalia'))}")
        if len(alerts) > 3:
            lines.append(f" <i>...e altri {len(alerts) - 3} allarmi</i>")
    else:
        lines += ["", "✅ <b>Nessun allarme attivo</b>"]
    return "\n".join(lines)


def build_alerts_message(snap: dict) -> str:
    alerts = snap.get("active_anomalies", [])
    if not alerts:
        return (
            "✅ <b>Castellare Mammana — Nessun allarme attivo</b>\n"
            f"Tutti i 20 inverter risultano regolari ({_esc(_eval_tag(snap))})."
        )
    crits = [a for a in alerts if str(a.get("severity", "")).lower() == "red"]
    warns = [a for a in alerts if str(a.get("severity", "")).lower() != "red"]
    lines = [
        f"🚨 <b>Castellare Mammana — Allarmi Attivi ({len(alerts)})</b>",
        f"🕐 {_esc(_eval_tag(snap))}",
        "━━━━━━━━━━━━━━━━━━━",
    ]
    if crits:
        lines.append("\n🔴 <b>Critici:</b>")
        for a in crits[:15]:
            lines.append(
                f"• <code>{_esc(_fmt_inv_label(a))}</code> — <b>{_esc(a.get('type', 'CRITICO'))}</b>\n"
                f"  {_esc(a.get('message', ''))}"
            )
    if warns:
        lines.append("\n🟡 <b>Avvisi:</b>")
        for a in warns[:15]:
            lines.append(
                f"• <code>{_esc(_fmt_inv_label(a))}</code> — {_esc(a.get('type', 'AVVISO'))}\n"
                f"  {_esc(a.get('message', ''))}"
            )
    lines.append(f"\n🔗 {DASHBOARD_URL}")
    return "\n".join(lines)


def build_daily_message(snap: dict) -> str:
    mh = snap.get("macro_health", {})
    poa = mh.get("poa_wm2")
    glim = mh.get("grid_limit_pct", 100.0)
    lines = [
        f"📅 <b>Report Giornaliero — Castellare Mammana ({_esc(snap.get('date', '—'))})</b>",
        "━━━━━━━━━━━━━━━━━━━",
        "",
        f"⚡ <b>Potenza Snapshot:</b> {mh.get('total_ac_power_kw', 0):.1f} kW",
        f"📈 <b>Picco Giorno:</b>     {mh.get('peak_ac_kw', 0):.1f} kW alle <b>{_esc(mh.get('peak_time') or '--:--')}</b>",
        f"🔋 <b>Energia Prodotta:</b> {mh.get('daily_energy_mwh', 0):.2f} MWh ({mh.get('daily_energy_kwh', 0):.0f} kWh)",
    ]
    if poa is not None:
        lines.append(f"☀️ <b>Irraggiamento POA:</b> {poa:.1f} W/m² (picco {mh.get('poa_peak_wm2', 0):.1f} W/m²)")
    lines.append(f"🔌 <b>Limite Rete:</b>      {glim:.1f}%")
    lines.append(f"🟢 <b>Online:</b>           {mh.get('online', 0)}/{mh.get('total_inverters', 20)}")
    if mh.get("tripped"):
        lines.append(f"🔴 <b>Scattati:</b>         {mh.get('tripped')}")
    if mh.get("comms_lost"):
        lines.append(f"🔇 <b>Com. Persa:</b>       {mh.get('comms_lost')}")
    lines.append(f"⏰ <b>Avvio / Ultimo:</b>   {_esc(mh.get('daylight_start') or '--:--')} / {_esc(mh.get('latest_time') or '--:--')}")
    return "\n".join(lines)


def build_weekly_message() -> str:
    dates = get_available_dates()[:7]
    if not dates:
        return "⚠️ Nessun dato storico disponibile per Castellare Mammana."
    lines = [
        "📆 <b>Castellare Mammana — Produzione Ultimi Giorni</b>",
        "━━━━━━━━━━━━━━━━━━━",
        "",
    ]
    total_mwh = 0.0
    count = 0
    for d in reversed(dates):
        snap = load_snapshot(d)
        if not snap:
            continue
        mh = snap.get("macro_health", {})
        mwh = float(mh.get("daily_energy_mwh") or 0.0)
        peak = float(mh.get("peak_ac_kw") or 0.0)
        try:
            d_lbl = datetime.strptime(d, "%Y-%m-%d").strftime("%a %d/%m")
        except Exception:
            d_lbl = d
        lines.append(f"<code>{d_lbl}</code>  <b>{mwh:.2f} MWh</b>  (picco {peak:.0f} kW)")
        total_mwh += mwh
        count += 1
    if count == 0:
        return "⚠️ Nessuno snapshot disponibile."
    lines += [
        "",
        f"📊 <b>Totale ({count} gg):</b> {total_mwh:.2f} MWh",
        f"📉 <b>Media giornaliera:</b> {total_mwh / count:.2f} MWh",
    ]
    return "\n".join(lines)


def build_inverters_message(snap: dict) -> str:
    trafos = snap.get("transformers", [])
    invs = snap.get("inverters", {})
    if not invs:
        return "⚠️ Nessun dato inverter disponibile."
    lines = [
        "🔌 <b>Castellare Mammana — 20 Inverter (T1–T4)</b>",
        f"🕐 {_esc(_eval_tag(snap))} • Resa med.: {((snap.get('macro_health') or {}).get('peer_median_spec', 0) * 1000):.1f} W/kWp",
        "━━━━━━━━━━━━━━━━━━━",
    ]
    for tx in trafos:
        lines.append(f"\n<b>{tx['id']} — {_esc(tx['name'])} (Linea MT {_esc(tx.get('mv_line', ''))}, {tx['active_kw']:.0f} kW)</b>")
        for iid in tx.get("inverter_ids", []):
            d = invs.get(iid, {})
            st = d.get("status", "grey")
            icon = "🟢" if st == "green" else ("🟡" if st == "yellow" else ("🔴" if st == "red" else "⚫"))
            kw_s = f"{d['ac_v']:.1f} kW" if d.get("ac_v") is not None else "OFF"
            rat_s = f"{d['ac_ratio_pct']:.0f}%" if d.get("ac_ratio_pct") is not None else "—"
            lines.append(f"{icon} <code>{iid} ({d.get('ddg', '')})</code>  {kw_s}  ({rat_s} att.)")
    return "\n".join(lines)


def build_inverter_detail(snap: dict, query: str) -> str:
    invs = snap.get("inverters", {})
    q = query.strip().upper().replace("INV ", "")
    match = None
    for iid, d in invs.items():
        if q in (iid.upper(), str(d.get("ddg", "")).upper(), str(d.get("serial", "")).upper()):
            match = d
            break
    if not match:
        return (
            f"⚠️ Inverter <code>{_esc(query)}</code> non trovato.\n"
            "Esempi: <code>/inverter 1.1</code>, <code>/inverter DDG1</code>, <code>/inverter ES2580008346</code>"
        )
    st = match.get("status", "grey")
    st_lbl = {
        "green": "🟢 NORMALE (OK)",
        "yellow": "🟡 AVVISO (Potenza sotto atteso)",
        "red": "🔴 CRITICO / SCATTATO",
        "offline": "⚫ COMUNICAZIONE PERSA",
        "grey": "⚪ NESSUN DATO",
    }.get(st, st.upper())

    ac_str = f"{match['ac_v']:.1f} kW" if match.get("ac_v") is not None else "OFF"
    lines = [
        f"🔍 <b>Inverter {_esc(match['id'])} ({_esc(match.get('ddg', ''))})</b>",
        "━━━━━━━━━━━━━━━━━━━",
        f"<b>Stato:</b>        {st_lbl}",
        f"<b>Trafo / MT:</b>   {_esc(match.get('tx_name', match.get('tx')))} • Linea MT {_esc(match.get('mv_line', ''))}",
        f"<b>Seriale:</b>      <code>{_esc(match.get('serial', ''))}</code>",
        f"<b>Stringhe DC:</b>  {match.get('strings', 18)} str • {match.get('dc_kwp', 0):.2f} kWp",
        f"<b>Potenza AC:</b>   {ac_str}",
        f"<b>Atteso DC-norm:</b> {match.get('expected_ac_kw', 0):.1f} kW ({match.get('ac_ratio_pct', 0):.1f}%)" if match.get("ac_ratio_pct") is not None else "<b>Atteso DC-norm:</b> —",
        f"<b>Picco:</b>        {match.get('peak_kw', 0):.1f} kW ({_esc(match.get('peak_ora') or '--:--')})",
        f"<b>Energia:</b>      {match.get('daily_kwh', 0):.0f} kWh",
        f"<b>Limite CEI:</b>   {match.get('cei_ac_kw', 300):.0f} kW",
    ]
    reasons = match.get("reasons", [])
    if reasons:
        lines.append("\n<b>Anomalie:</b>")
        for r in reasons:
            lines.append(f"• <b>{_esc(r.get('title'))}</b>: {_esc(r.get('desc'))}")
    return "\n".join(lines)


def build_compare_message(snap: dict) -> str:
    trafos = snap.get("transformers", [])
    if not trafos:
        return "⚠️ Nessun dato trasformatori disponibile."
    lines = [
        "📊 <b>Confronto Trasformatori (T1–T4) &amp; Linee MT</b>",
        f"🕐 {_esc(_eval_tag(snap))}",
        "━━━━━━━━━━━━━━━━━━━",
        "",
    ]
    line_totals = {"L1": [0.0, 0.0, 0.0], "L2": [0.0, 0.0, 0.0]}
    for tx in trafos:
        dc = float(tx.get("dc_kwp") or 1.0)
        kw = float(tx.get("active_kw") or 0.0)
        kwh = float(tx.get("daily_kwh") or 0.0)
        spec_w = (kw / dc) * 1000.0
        mv = tx.get("mv_line", "")
        if mv in line_totals:
            line_totals[mv][0] += kw
            line_totals[mv][1] += kwh
            line_totals[mv][2] += dc
        lines.append(
            f"<b>{tx['id']} ({_esc(tx['name'])} • {mv}, {tx['count']} inv)</b>\n"
            f"  ⚡ {kw:.1f} kW ({spec_w:.0f} W/kWp) · 🔋 {kwh:.0f} kWh · 🟢 {tx['online']}/{tx['count']}"
        )
    lines.append("\n<b>Totale per Linea MT 20 kV:</b>")
    for lid in ("L1", "L2"):
        kw, kwh, dc = line_totals[lid]
        if dc > 0:
            desc = "T1+T3" if lid == "L1" else "T2+T4"
            lines.append(f"• <b>{lid} ({desc}):</b> {kw:.1f} kW ({(kw/dc)*1000:.0f} W/kWp) · {kwh:.0f} kWh")
    return "\n".join(lines)


def build_peak_message(snap: dict) -> str:
    mh = snap.get("macro_health", {})
    invs = list((snap.get("inverters") or {}).values())
    with_ratio = [d for d in invs if d.get("ac_ratio_pct") is not None]
    best = max(with_ratio, key=lambda d: d["ac_ratio_pct"]) if with_ratio else None
    worst = min(with_ratio, key=lambda d: d["ac_ratio_pct"]) if with_ratio else None
    lines = [
        f"⚡ <b>Potenza di Picco — {_esc(snap.get('date', '—'))}</b>",
        "━━━━━━━━━━━━━━━━━━━",
        "",
        f"🏆 <b>Picco Impianto:</b> {mh.get('peak_ac_kw', 0):.1f} kW alle <b>{_esc(mh.get('peak_time') or '--:--')}</b>",
        f"☀️ <b>Picco POA:</b>      {mh.get('poa_peak_wm2', 0):.1f} W/m²",
        f"📏 <b>Limite CEI 0-16:</b> 6.000 kW ({(mh.get('peak_ac_kw', 0)/6000.0)*100:.1f}%)",
    ]
    if best:
        lines.append(f"\n🔼 <b>Migliore resa:</b> <code>{best['id']} ({best.get('ddg','')})</code> — {best['ac_v']:.1f} kW ({best['ac_ratio_pct']:.1f}% att.)")
    if worst:
        lines.append(f"🔽 <b>Minore resa:</b>   <code>{worst['id']} ({worst.get('ddg','')})</code> — {worst['ac_v']:.1f} kW ({worst['ac_ratio_pct']:.1f}% att.)")
    return "\n".join(lines)


def build_weather_message(snap: dict) -> str:
    mh = snap.get("macro_health", {})
    sensors = snap.get("sensors", [])
    poa = mh.get("poa_wm2")
    lines = [
        "🌤 <b>Castellare Mammana — Sensori Irraggiamento</b>",
        f"🕐 {_esc(_eval_tag(snap))}",
        "━━━━━━━━━━━━━━━━━━━",
        "",
        f"☀️ <b>POA Impianto:</b> {f'{poa:.1f} W/m²' if poa is not None else '—'} (picco {mh.get('poa_peak_wm2', 0):.1f} W/m²)",
    ]
    if sensors:
        lines.append("")
        for sc in sensors:
            cur = f"{sc['current_wm2']:.1f}" if sc.get("current_wm2") is not None else "—"
            avg = f"{sc['avg_day_wm2']:.1f}" if sc.get("avg_day_wm2") is not None else "—"
            lines.append(f"• <b>{_esc(sc['name'])}:</b> {cur} W/m² (picco {sc.get('peak_wm2', 0):.1f} · media {avg})")
    if poa is not None:
        if poa >= 800:
            lines.append("\n☀️ <i>Irraggiamento elevato — produzione al picco</i>")
        elif poa >= 400:
            lines.append("\n⛅ <i>Irraggiamento moderato</i>")
        elif poa > 0:
            lines.append("\n🌥 <i>Irraggiamento basso</i>")
        else:
            lines.append("\n🌙 <i>Nessun irraggiamento — notte</i>")
    return "\n".join(lines)


def build_uptime_message(snap: dict) -> str:
    mh = snap.get("macro_health", {})
    total = mh.get("total_inverters", 20) or 20
    online = mh.get("online", 0)
    pct = (online / total) * 100.0
    icon = "🟢" if pct >= 95 else ("🟡" if pct >= 80 else "🔴")
    lines = [
        "⏱ <b>Disponibilità Impianto — Castellare Mammana</b>",
        f"🕐 {_esc(_eval_tag(snap))}",
        "━━━━━━━━━━━━━━━━━━━",
        f"{icon} <b>Disponibilità:</b> {pct:.1f}%",
        f"🟢 Online: <b>{online}/{total}</b>",
    ]
    if mh.get("tripped"):
        lines.append(f"🔴 Scattati: <b>{mh['tripped']}</b>")
    if mh.get("comms_lost"):
        lines.append(f"🔇 Com. persa: <b>{mh['comms_lost']}</b>")
    return "\n".join(lines)


# ---------------------------------------------------------------------------
# Polling Loop & Auto-Bind
# ---------------------------------------------------------------------------

def _bind_group_if_needed(chat: dict, settings: dict, force: bool = False) -> bool:
    ctype = chat.get("type", "")
    if ctype not in ("group", "supergroup"):
        return False
    cid = str(chat.get("id"))
    title = chat.get("title") or cid
    current_cid = (settings.get("telegram", {}).get("chat_id") or "").strip()
    if current_cid == cid:
        return False
    if force or not current_cid:
        save_settings({"telegram": {"chat_id": cid}})
        logger.info(f"[AUTO-BIND] Linked group '{title}' (chat_id={cid}) to @Mammana_bot")
        snap = _get_latest_snapshot()
        welcome = (
            f"✅ <b>Gruppo collegato a Castellare Mammana SCADA</b>\n"
            f"Gruppo: <b>{_esc(title)}</b> (<code>{cid}</code>)\n"
            "Gli allarmi automatici (Blackout, Linea MT L1/L2, Cabine T1–T4, Inverter scattati/derating, Limitazione rete e Ripristini) saranno inviati qui.\n"
            "Usa /help per vedere tutti i comandi."
        )
        send_telegram_message(welcome, settings=settings, chat_id_override=cid)
        if snap:
            send_telegram_message(build_status_message(snap), settings=settings, chat_id_override=cid)
        return True
    return False


def main() -> None:
    logger.info("Starting Castellare Mammana Telegram Bot (@Mammana_bot)...")
    settings = load_settings()
    token = (settings.get("telegram", {}).get("bot_token") or "").strip()
    if not token:
        logger.error("No bot_token configured in plants/mammana/settings.json — exiting.")
        return

    base = f"https://api.telegram.org/bot{token}"
    set_bot_commands(settings)

    bot_state = _load_bot_state()
    offset = int(bot_state.get("offset", 0))
    consecutive_errors = 0

    while True:
        try:
            settings = load_settings()
            tg = settings.get("telegram", {})
            if not tg.get("enabled", True):
                time.sleep(30)
                continue

            # Automatic daily summary once per day at 18:30
            now = datetime.now()
            today_str = now.strftime("%Y-%m-%d")
            if (
                now.hour == DAILY_SUMMARY_HOUR
                and now.minute >= DAILY_SUMMARY_MIN
                and bot_state.get("last_daily_summary") != today_str
                and (tg.get("chat_id") or "").strip()
            ):
                snap_today = load_snapshot(today_str)
                if snap_today and ((snap_today.get("macro_health") or {}).get("daily_energy_kwh") or 0) > 0:
                    res = send_telegram_message(build_daily_message(snap_today), settings=settings)
                    if res.get("ok"):
                        bot_state["last_daily_summary"] = today_str
                        _save_bot_state(bot_state)
                        logger.info(f"Sent daily summary for {today_str}")

            r = requests.get(
                f"{base}/getUpdates",
                params={"offset": offset, "timeout": 5, "allowed_updates": json.dumps(ALLOWED_UPDATES)},
                timeout=15,
            )
            if not r.ok:
                consecutive_errors += 1
                logger.error(f"getUpdates HTTP {r.status_code}: {r.text[:200]}")
                if r.status_code == 409 and consecutive_errors >= 5:
                    logger.critical("5 consecutive 409 conflicts — exiting.")
                    sys.exit(409)
                time.sleep(min(120, 5 * (2 ** min(consecutive_errors, 4))))
                continue

            consecutive_errors = 0
            updates = r.json().get("result", [])

            allowed_ids = {
                str(tg.get("chat_id") or "").strip(),
                str(tg.get("personal_id") or "").strip(),
            }
            for tid in tg.get("trusted_ids", []):
                allowed_ids.add(str(tid).strip())
            allowed_ids.discard("")

            for upd in updates:
                offset = upd["update_id"] + 1
                bot_state["offset"] = offset
                _save_bot_state(bot_state)

                # 1. Auto-bind when bot is added to a group
                mcm = upd.get("my_chat_member")
                if isinstance(mcm, dict) and isinstance(mcm.get("chat"), dict):
                    new_st = (mcm.get("new_chat_member") or {}).get("status", "")
                    if new_st in ("member", "administrator"):
                        _bind_group_if_needed(mcm["chat"], settings, force=False)
                    continue

                msg = upd.get("message") or upd.get("channel_post")
                if not isinstance(msg, dict):
                    continue
                chat = msg.get("chat") or {}
                chat_id = str(chat.get("id", "")).strip()
                user_id = str((msg.get("from") or {}).get("id", "")).strip()
                text = (msg.get("text") or "").strip()
                if not chat_id or not text:
                    continue

                cmd = text.lower().split()[0] if text.startswith("/") else ""
                if cmd and "@" in cmd:
                    cmd = cmd.split("@")[0]

                # Allow /bind or /start in a group to bind it even before chat_id is saved
                if cmd in ("/bind", "/start") and chat.get("type") in ("group", "supergroup"):
                    is_owner = (user_id and user_id == str(tg.get("personal_id") or "").strip())
                    if _bind_group_if_needed(chat, settings, force=(cmd == "/bind" and is_owner)):
                        continue

                if chat_id not in allowed_ids:
                    logger.warning(f"Ignoring unauthorized chat_id={chat_id} user_id={user_id}")
                    continue

                if not cmd:
                    continue

                try:
                    if cmd in ("/start", "/help"):
                        send_telegram_message(HELP_TEXT, settings=settings, chat_id_override=chat_id)
                    elif cmd == "/bind":
                        send_telegram_message(
                            f"ℹ️ Chat corrente già collegata: <code>{chat_id}</code>",
                            settings=settings,
                            chat_id_override=chat_id,
                        )
                    elif cmd == "/week":
                        send_telegram_message(build_weekly_message(), settings=settings, chat_id_override=chat_id)
                    else:
                        snap = _get_latest_snapshot()
                        if not snap:
                            send_telegram_message(
                                "⚠️ Nessuno snapshot disponibile per Castellare Mammana.",
                                settings=settings,
                                chat_id_override=chat_id,
                            )
                        elif cmd == "/status":
                            send_telegram_message(build_status_message(snap), settings=settings, chat_id_override=chat_id)
                        elif cmd == "/plant":
                            send_telegram_message(build_plant_message(snap), settings=settings, chat_id_override=chat_id)
                        elif cmd == "/alerts":
                            send_telegram_message(build_alerts_message(snap), settings=settings, chat_id_override=chat_id)
                        elif cmd == "/daily":
                            send_telegram_message(build_daily_message(snap), settings=settings, chat_id_override=chat_id)
                        elif cmd == "/inverters":
                            send_telegram_message(build_inverters_message(snap), settings=settings, chat_id_override=chat_id)
                        elif cmd == "/inverter":
                            parts = text.split(maxsplit=1)
                            reply = (
                                "Utilizzo: <code>/inverter 1.1</code> (oppure DDG1 o seriale)"
                                if len(parts) < 2
                                else build_inverter_detail(snap, parts[1])
                            )
                            send_telegram_message(reply, settings=settings, chat_id_override=chat_id)
                        elif cmd == "/compare":
                            send_telegram_message(build_compare_message(snap), settings=settings, chat_id_override=chat_id)
                        elif cmd == "/peak":
                            send_telegram_message(build_peak_message(snap), settings=settings, chat_id_override=chat_id)
                        elif cmd == "/weather":
                            send_telegram_message(build_weather_message(snap), settings=settings, chat_id_override=chat_id)
                        elif cmd == "/uptime":
                            send_telegram_message(build_uptime_message(snap), settings=settings, chat_id_override=chat_id)
                except Exception as cmd_err:
                    logger.error(f"Command error [{cmd}]: {cmd_err}", exc_info=True)
                    send_telegram_message(
                        f"⚠️ Errore nell'elaborare {cmd}.",
                        settings=settings,
                        parse_mode=None,
                        chat_id_override=chat_id,
                    )

        except KeyboardInterrupt:
            logger.info("Mammana Telegram Bot stopped.")
            break
        except Exception as exc:
            logger.error(f"Loop error: {exc}")
            time.sleep(5)

        time.sleep(POLL_INTERVAL)


if __name__ == "__main__":
    main()
