"""
plants/mammana/analyzer.py — Correlated alarm evaluation and snapshot builder
for Castellare Mammana (20 x Huawei SUN2000-330KTL-H1, As-Built 34-PCLM-EG11).

Exact schematic topology:
  - 7,295.96 kWp DC (367 strings x 28 EGING EG-710NT66 = 10,276 modules)
  - 6,000 kW CEI 0-16 AC limit (300 kW per inverter)
  - 20 kV Feeder Line L1 -> T1 (1.1..1.4, DDG1..4) + T3 (3.1..3.6, DDG11..16)
  - 20 kV Feeder Line L2 -> T2 (2.1..2.6, DDG5..10) + T4 (4.1..4.4, DDG17..20)
  - DC-kWp-normalized peer comparison (18-str = 357.84 kWp vs 19-str = 377.72 kWp)
"""

import html
import logging
import statistics
from datetime import datetime
from typing import Optional

from plants.mammana.db import (
    append_alarm_history,
    get_alarm_history,
    get_extraction_status,
    get_metric_table,
    load_alarm_state,
    load_config,
    load_settings,
    save_alarm_state,
    save_snapshot,
)
from plants.mammana.telegram_alerts import send_telegram_message

logger = logging.getLogger(__name__)


def _find_col(row: dict, *keywords: str) -> Optional[float]:
    if not row:
        return None
    for k, v in row.items():
        kl = k.lower()
        if all(kw.lower() in kl for kw in keywords) and v is not None:
            return float(v)
    return None


def _parse_iso_dt(ts: Optional[str]) -> Optional[datetime]:
    if not ts:
        return None
    try:
        return datetime.fromisoformat(str(ts))
    except Exception:
        return None


def _esc(val: object) -> str:
    return html.escape(str(val or ""))


def _extract_plant_row_metrics(attiva_row: dict, irr_row: dict, inv_sum_kw: float) -> tuple[float, Optional[float], float]:
    """Return (plant_kw, poa_wm2, grid_limit_pct)."""
    plant_kw = _find_col(attiva_row, "potenza", "[kw]")
    if plant_kw is None:
        plant_kw = inv_sum_kw

    poa = _find_col(attiva_row, "poa")
    if poa is None and irr_row:
        vals = [float(v) for v in irr_row.values() if v is not None and v >= 0]
        if vals:
            poa = sum(vals) / len(vals)

    grid_lim = _find_col(attiva_row, "gestore di rete")
    if grid_lim is None:
        grid_lim = _find_col(attiva_row, "potenza attiva", "[%]")
    if grid_lim is None:
        grid_lim = 100.0

    return round(float(plant_kw), 2), (round(float(poa), 1) if poa is not None else None), round(float(grid_lim), 1)


def _should_send_tg(alarm: dict, now: datetime, cooldown_minutes: int) -> bool:
    last_sent = _parse_iso_dt(alarm.get("last_tg_sent"))
    if last_sent is None:
        return True
    if alarm.get("severity") == "red" and alarm.get("last_tg_severity") != "red":
        return True
    return (now - last_sent).total_seconds() >= cooldown_minutes * 60


def analyze_date(date_str: str, send_alerts: bool = True) -> dict:
    """Analyze extracted VCOM metrics for date_str, persist snapshot, and route alerts."""
    cfg = load_config()
    settings = load_settings()
    th = settings.get("thresholds", {})
    prefs = settings.get("alert_preferences", {})

    ac_drop_pct = float(th.get("ac_drop_below_pct", 45.0))
    ac_warn_pct = float(th.get("ac_warn_below_pct", 20.0))
    req_passes = max(1, int(round(float(th.get("ac_crit_passes", 2)))))
    min_poa = float(th.get("min_poa", 50.0))
    std_limit = float(th.get("standard_grid_limit_pct", 100.0))
    cooldown_min = int(round(float(th.get("cooldown_minutes", 120))))

    ac_tbl = get_metric_table(date_str, "Potenza AC")
    attiva_tbl = get_metric_table(date_str, "Potenza attiva")
    irr_tbl = get_metric_table(date_str, "Irraggiamento")

    all_oras = sorted(set(ac_tbl.keys()) | set(attiva_tbl.keys()) | set(irr_tbl.keys()))
    transformers_cfg = cfg.get("transformers", [])
    mv_lines_cfg = cfg.get("mv_lines", {"L1": ["T1", "T3"], "L2": ["T2", "T4"]})
    all_invs = [inv for tx in transformers_cfg for inv in tx.get("inverters", [])]
    inv_ids = [inv["id"] for inv in all_invs]
    inv_dc_kwp = {inv["id"]: float(inv.get("dc_kwp", 357.84)) for inv in all_invs}
    tx_of_inv = {inv["id"]: tx["id"] for tx in transformers_cfg for inv in tx.get("inverters", [])}

    # Build aligned intraday series & energy integrals (5-minute slots -> * 5/60 h)
    ora_series = []
    plant_kw_series = []
    inv_sum_series = []
    tx_series: dict[str, list[Optional[float]]] = {tx["id"]: [] for tx in transformers_cfg}
    poa_series = []
    grid_limit_series = []

    inv_daily_kwh = {iid: 0.0 for iid in inv_ids}
    inv_peak_kw = {iid: 0.0 for iid in inv_ids}
    inv_peak_ora = {iid: None for iid in inv_ids}

    plant_energy_kwh = 0.0
    peak_ac_kw = 0.0
    peak_ora = None
    poa_peak_wm2 = 0.0
    daylight_start = None
    latest_data_ora = None

    sensor_cols = sorted({c for row in irr_tbl.values() for c in row.keys()})
    sensor_peak = {c: 0.0 for c in sensor_cols}
    sensor_sum = {c: 0.0 for c in sensor_cols}
    sensor_cnt = {c: 0 for c in sensor_cols}

    for ora in all_oras:
        ac_row = ac_tbl.get(ora, {})
        att_row = attiva_tbl.get(ora, {})
        irr_row = irr_tbl.get(ora, {})

        inv_vals = [ac_row.get(iid) for iid in inv_ids if ac_row.get(iid) is not None]
        inv_sum = round(sum(inv_vals), 2) if inv_vals else 0.0
        has_any = bool(inv_vals or att_row or irr_row)
        if has_any:
            latest_data_ora = ora

        p_kw, poa, g_lim = _extract_plant_row_metrics(att_row, irr_row, inv_sum)

        if p_kw > 0.5 and daylight_start is None:
            daylight_start = ora
        if p_kw > peak_ac_kw:
            peak_ac_kw = p_kw
            peak_ora = ora
        if poa is not None and poa > poa_peak_wm2:
            poa_peak_wm2 = poa

        plant_energy_kwh += max(0.0, p_kw) * (5.0 / 60.0)
        for iid in inv_ids:
            v = ac_row.get(iid)
            if v is not None:
                inv_daily_kwh[iid] += max(0.0, v) * (5.0 / 60.0)
                if v > inv_peak_kw[iid]:
                    inv_peak_kw[iid] = v
                    inv_peak_ora[iid] = ora

        for sc in sensor_cols:
            sv = irr_row.get(sc)
            if sv is not None:
                if sv > sensor_peak[sc]:
                    sensor_peak[sc] = sv
                if sv >= 5.0:
                    sensor_sum[sc] += sv
                    sensor_cnt[sc] += 1

        ora_series.append(ora)
        plant_kw_series.append(p_kw if has_any else None)
        inv_sum_series.append(inv_sum if inv_vals else None)
        poa_series.append(poa)
        grid_limit_series.append(g_lim)

        for tx in transformers_cfg:
            tid = tx["id"]
            tvs = [ac_row.get(i["id"]) for i in tx["inverters"] if ac_row.get(i["id"]) is not None]
            tx_series[tid].append(round(sum(tvs), 2) if tvs else None)

    today_str = datetime.now().strftime("%Y-%m-%d")
    is_live_date = (date_str == today_str)
    if is_live_date:
        eval_ora = latest_data_ora
        eval_mode = "live"
    else:
        eval_ora = peak_ora or latest_data_ora
        eval_mode = "historical_peak"

    eval_ac_row = ac_tbl.get(eval_ora, {}) if eval_ora else {}
    eval_att_row = attiva_tbl.get(eval_ora, {}) if eval_ora else {}
    eval_irr_row = irr_tbl.get(eval_ora, {}) if eval_ora else {}
    eval_inv_sum = round(sum(v for v in eval_ac_row.values() if v is not None), 2)
    eval_plant_kw, eval_poa, eval_grid_limit = _extract_plant_row_metrics(eval_att_row, eval_irr_row, eval_inv_sum)

    is_daylight = (eval_poa is not None and eval_poa >= min_poa) or eval_plant_kw >= 20.0
    is_curtailed_to_zero = eval_grid_limit <= 5.0
    is_curtailed = eval_grid_limit < (std_limit - 0.5)

    # DC-kWp-normalized peer median (fairly compares 18-string 357.84 kWp vs 19-string 377.72 kWp)
    reporting_vals = [float(eval_ac_row[iid]) for iid in inv_ids if eval_ac_row.get(iid) is not None]
    producing_vals = [v for v in reporting_vals if v >= 1.0]
    producing_specs = [
        float(eval_ac_row[iid]) / inv_dc_kwp[iid]
        for iid in inv_ids
        if eval_ac_row.get(iid) is not None and float(eval_ac_row[iid]) >= 1.0 and inv_dc_kwp[iid] > 0
    ]
    peer_median_kw = round(statistics.median(producing_vals), 2) if producing_vals else 0.0
    peer_median_spec = statistics.median(producing_specs) if producing_specs else 0.0

    # Helper: check trailing 5-min slots for sustained critical AC drop (normalized by DC kWp)
    eval_idx = all_oras.index(eval_ora) if (eval_ora and eval_ora in all_oras) else -1
    recent_oras = all_oras[max(0, eval_idx - req_passes + 1): eval_idx + 1] if eval_idx >= 0 else []

    def _has_sustained_zero(target_inv_ids: list[str], min_slots: int) -> bool:
        """True only if EVERY target inverter has explicit numeric <= 1.0 kW (never None)
        across the trailing min_slots intervals ending at eval_ora."""
        if not target_inv_ids or eval_idx < 0:
            return False
        slots = all_oras[max(0, eval_idx - min_slots + 1): eval_idx + 1]
        if len(slots) < min_slots:
            return False
        for o in slots:
            row_o = ac_tbl.get(o, {})
            for iid in target_inv_ids:
                v = row_o.get(iid)
                if v is None or float(v) > 1.0:
                    return False
        return True

    def _is_sustained_drop(inv_id: str, pct_threshold: float) -> bool:
        if len(recent_oras) < req_passes:
            return False
        dc_i = inv_dc_kwp.get(inv_id, 357.84)
        for o in recent_oras:
            row_o = ac_tbl.get(o, {})
            val_o = row_o.get(inv_id)
            specs_o = [
                float(row_o[i]) / inv_dc_kwp[i]
                for i in inv_ids
                if row_o.get(i) is not None and float(row_o[i]) >= 1.0 and inv_dc_kwp[i] > 0
            ]
            if val_o is None or not specs_o:
                return False
            exp_o = statistics.median(specs_o) * dc_i
            if exp_o < 10.0:
                return False
            if (val_o / exp_o) >= (1.0 - pct_threshold / 100.0):
                return False
        return True

    now = datetime.now()
    now_iso = now.isoformat(timespec="seconds")
    prev_alarms = load_alarm_state() if is_live_date else {}
    new_alarms_state: dict[str, dict] = {}
    active_anomalies: list[dict] = []
    tg_queue: list[tuple[dict, str]] = []
    tg_recoveries: list[str] = []

    def _pref(cat: str, target: str) -> bool:
        default = False if (cat == "comm_lost" and target == "telegram") else True
        return bool(prefs.get(cat, {}).get(target, default))

    def _register_alarm(alarm_id: str, inv_label: str, atype: str, severity: str, message: str,
                        cat: str, force_tg: bool = True, pass_count: int = 1, meta: Optional[dict] = None) -> dict:
        prev = prev_alarms.get(alarm_id)
        if prev:
            alarm = dict(prev)
            alarm.update(type=atype, severity=severity, message=message, inverter=inv_label, pref_category=cat)
            if severity == "red":
                alarm["crit_passes"] = max(int(prev.get("crit_passes", 0)) + 1, pass_count)
                if prev.get("severity") != "red":
                    alarm.pop("last_tg_sent", None)
            else:
                alarm["crit_passes"] = 0
        else:
            alarm = {
                "id": alarm_id,
                "inverter": inv_label,
                "type": atype,
                "severity": severity,
                "trip_time": f"{date_str} {eval_ora or now.strftime('%H:%M')}",
                "message": message,
                "pref_category": cat,
                "crit_passes": pass_count if severity == "red" else 0,
            }
        if meta:
            for mk, mv in meta.items():
                if mv:
                    alarm[mk] = mv
        new_alarms_state[alarm_id] = alarm
        if _pref(cat, "dashboard"):
            active_anomalies.append(alarm)
        if is_live_date and send_alerts and force_tg and _pref(cat, "telegram") and _should_send_tg(alarm, now, cooldown_min):
            tg_queue.append((alarm, cat))
        return alarm

    # ── 1. Grid Curtailment Check ─────────────────────────────────────────
    if is_daylight and is_curtailed:
        curt_sev = "red" if eval_grid_limit < 50.0 else "yellow"
        _register_alarm(
            "GRID_LIMIT_CHANGE",
            "GRID",
            "LIMITAZIONE DA RETE",
            curt_sev,
            f"Limite produzione rete al {eval_grid_limit:.1f}% (standard {std_limit:.1f}%).",
            "grid_limit_change",
            force_tg=True,
        )

    # ── 2. Plant Outage Check (suppresses MV lines, trafos & inverters) ───
    explicit_plant_kw = _find_col(eval_att_row, "potenza", "[kw]")
    is_plant_outage = (
        eval_ora is not None
        and (eval_poa is not None and eval_poa >= min_poa)
        and not is_curtailed_to_zero
        and eval_plant_kw <= 5.0
        and (
            (explicit_plant_kw is not None and explicit_plant_kw <= 5.0)
            or (len(inv_ids) > 0 and len(reporting_vals) == len(inv_ids))
        )
    )
    if is_plant_outage:
        po_confirmed = _has_sustained_zero(inv_ids, max(3, req_passes))
        alarm = _register_alarm(
            "PLANT_OUTAGE",
            "IMPIANTO",
            "BLACKOUT IMPIANTO",
            "red",
            f"Produzione totale a zero ({eval_plant_kw:.1f} kW) alle {eval_ora} con POA {eval_poa:.0f} W/m².",
            "plant_outage",
            force_tg=False,
            pass_count=req_passes if po_confirmed else 1,
        )
        if is_live_date and send_alerts and (alarm.get("crit_passes", 0) >= req_passes or po_confirmed):
            if _pref("plant_outage", "telegram") and _should_send_tg(alarm, now, cooldown_min):
                tg_queue.append((alarm, "plant_outage"))

    # ── 3. MV Feeder Line Offline / Datalogger Lagging (L1: T1+T3, L2: T2+T4) ─
    offline_mv_lines: set[str] = set()
    offline_cabins: set[str] = set()
    lagging_mv_lines: set[str] = set()
    lagging_cabins: set[str] = set()
    if not is_plant_outage and is_daylight and not is_curtailed_to_zero:
        tx_by_id = {tx["id"]: tx for tx in transformers_cfg}
        for line_id, tx_ids in mv_lines_cfg.items():
            line_inv_ids = [i["id"] for tid in tx_ids for i in tx_by_id.get(tid, {}).get("inverters", [])]
            other_inv_ids = [iid for iid in inv_ids if iid not in line_inv_ids]
            missing_cnt = sum(1 for iid in line_inv_ids if eval_ac_row.get(iid) is None)
            zero_cnt = sum(1 for iid in line_inv_ids if eval_ac_row.get(iid) is not None and float(eval_ac_row[iid]) <= 1.0)
            other_prod = sum(1 for iid in other_inv_ids if eval_ac_row.get(iid) is not None and float(eval_ac_row[iid]) >= 5.0)
            if not line_inv_ids or other_prod < 6:
                continue
            if missing_cnt == len(line_inv_ids):
                lagging_mv_lines.add(line_id)
                for tid in tx_ids:
                    lagging_cabins.add(tid)
                aid = f"DATALOGGER_LAGGING_{line_id}"
                lag_passes = int((prev_alarms.get(aid) or {}).get("lag_passes", 0)) + 1
                lag_sev = "red" if lag_passes >= req_passes else "yellow"
                _register_alarm(
                    aid,
                    f"LINEA MT {line_id}",
                    "COM. DATALOGGER IN RITARDO",
                    lag_sev,
                    f"Dati AC assenti su {missing_cnt}/{len(line_inv_ids)} inverter della Linea MT {line_id} alle {eval_ora} (possibile ritardo datalogger VCOM).",
                    "comm_lost",
                    force_tg=(lag_sev == "red"),
                    pass_count=lag_passes if lag_sev == "red" else 0,
                    meta={"mv_line": line_id, "lag_passes": lag_passes},
                )
            elif zero_cnt > 0 and (zero_cnt + missing_cnt) == len(line_inv_ids):
                offline_mv_lines.add(line_id)
                for tid in tx_ids:
                    offline_cabins.add(tid)
                confirmed = _has_sustained_zero(line_inv_ids, max(3, req_passes))
                alarm = _register_alarm(
                    f"MV_LINE_OFFLINE_{line_id}",
                    f"LINEA MT {line_id}",
                    f"SGANCIO LINEA MT {line_id}",
                    "red",
                    f"Linea MT {line_id} ({' + '.join(tx_by_id[t]['name'] for t in tx_ids if t in tx_by_id)}) ferma: 0 kW su {zero_cnt}/{len(line_inv_ids)} inverter (assenti: {missing_cnt}) — verificare cella Prot linea {line_id}.",
                    "cabin_offline",
                    force_tg=False,
                    pass_count=req_passes if confirmed else 1,
                    meta={"mv_line": line_id},
                )
                if is_live_date and send_alerts and (alarm.get("crit_passes", 0) >= req_passes or confirmed):
                    if _pref("cabin_offline", "telegram") and _should_send_tg(alarm, now, cooldown_min):
                        tg_queue.append((alarm, "cabin_offline"))

    # ── 4. Individual Transformer Cabin Offline / Lagging (T1..T4) ────────
    if not is_plant_outage and is_daylight and not is_curtailed_to_zero:
        for tx in transformers_cfg:
            tid = tx["id"]
            if tid in offline_cabins or tid in lagging_cabins:
                continue
            tx_inv_ids = [i["id"] for i in tx["inverters"]]
            missing_cnt = sum(1 for iid in tx_inv_ids if eval_ac_row.get(iid) is None)
            zero_cnt = sum(1 for iid in tx_inv_ids if eval_ac_row.get(iid) is not None and float(eval_ac_row[iid]) <= 1.0)
            other_prod = sum(
                1 for iid in inv_ids
                if tx_of_inv[iid] != tid and eval_ac_row.get(iid) is not None and float(eval_ac_row[iid]) >= 5.0
            )
            if other_prod < 8:
                continue
            if missing_cnt == len(tx_inv_ids):
                lagging_cabins.add(tid)
                aid = f"DATALOGGER_LAGGING_{tid}"
                lag_passes = int((prev_alarms.get(aid) or {}).get("lag_passes", 0)) + 1
                lag_sev = "red" if lag_passes >= req_passes else "yellow"
                _register_alarm(
                    aid,
                    tid,
                    "COM. DATALOGGER IN RITARDO",
                    lag_sev,
                    f"Dati AC assenti su {missing_cnt}/{len(tx_inv_ids)} inverter di {tx['name']} ({tid}, Linea MT {tx.get('mv_line', '?')}) alle {eval_ora} (possibile ritardo datalogger VCOM).",
                    "comm_lost",
                    force_tg=(lag_sev == "red"),
                    pass_count=lag_passes if lag_sev == "red" else 0,
                    meta={"tx": tid, "mv_line": tx.get("mv_line", ""), "lag_passes": lag_passes},
                )
            elif zero_cnt > 0 and (zero_cnt + missing_cnt) == len(tx_inv_ids):
                offline_cabins.add(tid)
                confirmed = _has_sustained_zero(tx_inv_ids, max(3, req_passes))
                alarm = _register_alarm(
                    f"CABIN_OFFLINE_{tid}",
                    tid,
                    "CABINA OFFLINE",
                    "red",
                    f"{tx['name']} ({tid}, Linea MT {tx.get('mv_line', '?')}) ferma/offline: 0 kW su {zero_cnt}/{len(tx_inv_ids)} inverter (assenti: {missing_cnt}).",
                    "cabin_offline",
                    force_tg=False,
                    pass_count=req_passes if confirmed else 1,
                    meta={"tx": tid, "mv_line": tx.get("mv_line", "")},
                )
                if is_live_date and send_alerts and (alarm.get("crit_passes", 0) >= req_passes or confirmed):
                    if _pref("cabin_offline", "telegram") and _should_send_tg(alarm, now, cooldown_min):
                        tg_queue.append((alarm, "cabin_offline"))

    # ── 5. Per-Inverter Health (1.1 .. 4.4, DC-kWp normalized) ────────────
    inverters_out: dict[str, dict] = {}
    online_cnt = 0
    tripped_cnt = 0
    comms_lost_cnt = 0

    for tx in transformers_cfg:
        tid = tx["id"]
        mv_line = tx.get("mv_line", "")
        for inv in tx["inverters"]:
            iid = inv["id"]
            dc_kwp = float(inv.get("dc_kwp", 357.84))
            cei_ac_kw = float(inv.get("cei_ac_kw", 300.0))
            expected_kw = round(peer_median_spec * dc_kwp, 2) if peer_median_spec > 0 else peer_median_kw

            ac_kw = eval_ac_row.get(iid)
            has_val = ac_kw is not None
            comms_lost = (not has_val) and (len(reporting_vals) >= 10)
            ratio_pct = (
                round((ac_kw / expected_kw) * 100.0, 1)
                if (has_val and expected_kw >= 5.0)
                else None
            )
            spec_kw_kwp = round(ac_kw / dc_kwp, 4) if (has_val and dc_kwp > 0) else None

            reasons: list[dict] = []
            ac_status = "green"
            comms_status = "green"

            inv_meta = {"ddg": inv.get("ddg", ""), "tx": tid, "mv_line": mv_line}
            if is_plant_outage:
                ac_status = "red"
                tripped_cnt += 1
                reasons.append({
                    "type": "plant",
                    "severity": "red",
                    "icon": "power-off",
                    "title": "Blackout Impianto Attivo",
                    "desc": f"Produzione impianto a 0 kW con POA {eval_poa:.0f} W/m².",
                })
            elif mv_line in offline_mv_lines:
                ac_status = "red"
                comms_status = "grey" if comms_lost else "red"
                tripped_cnt += 1
                reasons.append({
                    "type": "mv_line",
                    "severity": "red",
                    "icon": "zap-off",
                    "title": f"Sgancio Linea MT {mv_line}",
                    "desc": f"Inverter {iid} ({inv.get('ddg', '')}) spento per apertura feeder MT {mv_line}.",
                })
            elif tid in offline_cabins:
                ac_status = "red"
                comms_status = "grey" if comms_lost else "red"
                tripped_cnt += 1
                reasons.append({
                    "type": "cabin",
                    "severity": "red",
                    "icon": "zap-off",
                    "title": f"{tx['name']} ({tid}) Offline",
                    "desc": "Allarme aggregato sull'intera cabina di trasformazione.",
                })
            elif comms_lost and (mv_line in lagging_mv_lines or tid in lagging_cabins):
                comms_lost_cnt += 1
                comms_status = "yellow" if is_daylight else "grey"
                ac_status = "grey"
                reasons.append({
                    "type": "comms",
                    "severity": "yellow",
                    "icon": "wifi-off",
                    "title": "Datalogger in Ritardo",
                    "desc": f"Dati AC temporaneamente assenti su {iid} ({inv.get('ddg', '')}) — allarme aggregato datalogger attivo.",
                })
            elif comms_lost:
                comms_lost_cnt += 1
                comms_status = "red" if is_daylight else "grey"
                ac_status = "grey"
                reasons.append({
                    "type": "comms",
                    "severity": "red" if is_daylight else "yellow",
                    "icon": "wifi-off",
                    "title": "Comunicazione VCOM Persa",
                    "desc": f"Nessun dato AC ricevuto per {iid} ({inv.get('ddg', '')} • {inv['serial']}) alle {eval_ora}.",
                })
                if is_daylight:
                    _register_alarm(
                        f"{iid}_COMMS_LOST",
                        iid,
                        "COMUNICAZIONE PERSA",
                        "red",
                        f"Dati AC assenti su {iid} ({inv.get('ddg', '')} • {inv['serial']}) alle {eval_ora}.",
                        "comm_lost",
                        force_tg=True,
                        meta=inv_meta,
                    )
            elif not has_val:
                comms_status = "grey"
                ac_status = "grey"
            else:
                online_cnt += 1
                if is_daylight and not is_curtailed_to_zero and expected_kw >= 10.0:
                    drop_ratio = ac_kw / expected_kw
                    if drop_ratio < 0.05:
                        ac_status = "red"
                        tripped_cnt += 1
                        online_cnt -= 1
                        msg = (
                            f"Produzione <5% dell'atteso ({ac_kw:.1f} kW vs {expected_kw:.1f} kW, "
                            f"{(ratio_pct or 0):.1f}%) — inverter probabilmente scattato."
                        )
                        reasons.append({
                            "type": "ac",
                            "severity": "red",
                            "icon": "power-off",
                            "title": f"Inverter Scattato: {ac_kw:.1f} kW",
                            "desc": msg,
                        })
                        _register_alarm(f"{iid}_LOW_AC", iid, "INVERTER SCATTATO", "red", msg, "inverter_trip", force_tg=True, meta=inv_meta)
                    elif drop_ratio < (1.0 - ac_drop_pct / 100.0):
                        ac_status = "red"
                        sustained = _is_sustained_drop(iid, ac_drop_pct)
                        msg = (
                            f"Potenza AC criticamente ridotta: {ac_kw:.1f} kW vs {expected_kw:.1f} kW attesi "
                            f"({(ratio_pct or 0):.1f}%, soglia -{ac_drop_pct:.0f}%)."
                        )
                        reasons.append({
                            "type": "ac",
                            "severity": "red",
                            "icon": "alert-octagon",
                            "title": f"Potenza AC CRITICA: {ac_kw:.1f} kW",
                            "desc": msg,
                        })
                        alarm = _register_alarm(
                            f"{iid}_LOW_AC",
                            iid,
                            "POTENZA AC CRITICA",
                            "red",
                            msg,
                            "ac_drop",
                            force_tg=False,
                            pass_count=req_passes if sustained else 1,
                            meta=inv_meta,
                        )
                        if is_live_date and send_alerts and alarm.get("crit_passes", 0) >= req_passes:
                            if _pref("ac_drop", "telegram") and _should_send_tg(alarm, now, cooldown_min):
                                tg_queue.append((alarm, "ac_drop"))
                    elif drop_ratio < (1.0 - ac_warn_pct / 100.0):
                        ac_status = "yellow"
                        msg = (
                            f"Potenza AC sotto atteso: {ac_kw:.1f} kW vs {expected_kw:.1f} kW "
                            f"({(ratio_pct or 0):.1f}%, soglia -{ac_warn_pct:.0f}%)."
                        )
                        reasons.append({
                            "type": "ac",
                            "severity": "yellow",
                            "icon": "trending-down",
                            "title": f"Potenza AC Bassa: {ac_kw:.1f} kW",
                            "desc": msg,
                        })
                        _register_alarm(f"{iid}_LOW_AC", iid, "POTENZA AC BASSA", "yellow", msg, "ac_drop", force_tg=False, meta=inv_meta)

            if comms_lost:
                overall = "offline"
            elif ac_status == "red":
                overall = "red"
            elif ac_status == "yellow":
                overall = "yellow"
            elif ac_status == "grey":
                overall = "grey"
            else:
                overall = "green"

            inverters_out[iid] = {
                "id": iid,
                "ddg": inv.get("ddg", ""),
                "tx": tid,
                "tx_name": tx["name"],
                "mv_line": mv_line,
                "vcom_id": inv["vcom_id"],
                "serial": inv["serial"],
                "strings": inv.get("strings", 18),
                "modules": inv.get("modules", 504),
                "dc_kwp": dc_kwp,
                "cei_ac_kw": cei_ac_kw,
                "rated_kw": cei_ac_kw,
                "ac": ac_status,
                "ac_v": round(ac_kw, 2) if ac_kw is not None else None,
                "expected_ac_kw": expected_kw,
                "specific_yield": spec_kw_kwp,
                "comms": comms_status,
                "comms_lost": comms_lost,
                "peer_ac_kw": peer_median_kw,
                "ac_ratio_pct": ratio_pct,
                "peak_kw": round(inv_peak_kw[iid], 2),
                "peak_ora": inv_peak_ora[iid],
                "daily_kwh": round(inv_daily_kwh[iid], 1),
                "status": overall,
                "reasons": reasons,
            }

    # ── 6. Transformer summaries (T1:4, T2:6, T3:6, T4:4) ─────────────────
    transformers_out = []
    for tx in transformers_cfg:
        tid = tx["id"]
        invs_tx = [inverters_out[i["id"]] for i in tx["inverters"]]
        kw_sum = sum(i["ac_v"] or 0.0 for i in invs_tx)
        kwh_sum = sum(i["daily_kwh"] or 0.0 for i in invs_tx)
        on_tx = sum(1 for i in invs_tx if i["status"] in ("green", "yellow"))
        off_tx = sum(1 for i in invs_tx if i["status"] == "offline")
        trip_tx = sum(1 for i in invs_tx if i["status"] == "red")
        warn_tx = sum(1 for i in invs_tx if i["status"] == "yellow")
        if tid in offline_cabins or trip_tx > 0:
            tx_status = "red"
        elif warn_tx > 0 or off_tx > 0:
            tx_status = "yellow"
        else:
            tx_status = "green"
        transformers_out.append({
            "id": tid,
            "name": tx["name"],
            "mv_line": tx.get("mv_line", ""),
            "count": tx["count"],
            "strings_total": tx.get("strings_total"),
            "dc_kwp": tx.get("dc_kwp"),
            "cei_ac_kw": tx.get("cei_ac_kw", tx.get("rated_kw")),
            "rated_kw": tx.get("cei_ac_kw", tx.get("rated_kw")),
            "active_kw": round(kw_sum, 1),
            "daily_kwh": round(kwh_sum, 1),
            "online": on_tx,
            "offline": off_tx,
            "tripped": trip_tx,
            "alarms": trip_tx + warn_tx,
            "status": tx_status,
            "inverter_ids": [i["id"] for i in tx["inverters"]],
        })

    # ── 7. Irradiance Sensors summary ─────────────────────────────────────
    sensors_out = []
    for sc in sensor_cols:
        avg_val = (sensor_sum[sc] / sensor_cnt[sc]) if sensor_cnt[sc] else None
        sensors_out.append({
            "name": sc,
            "current_wm2": round(eval_irr_row[sc], 1) if eval_irr_row.get(sc) is not None else None,
            "peak_wm2": round(sensor_peak[sc], 1),
            "avg_day_wm2": round(avg_val, 1) if avg_val is not None else None,
        })

    # ── 8. Recoveries & Telegram dispatch (live date only) ────────────────
    if is_live_date:
        # At night / too little light nothing can be judged, so an alarm that was not
        # re-raised is NOT a recovery: carry it over until daylight can confirm.
        can_evaluate = is_daylight and not is_curtailed_to_zero and peer_median_spec * 357.84 >= 10.0
        for aid, prev in prev_alarms.items():
            if aid not in new_alarms_state:
                if not can_evaluate and not (aid == "GRID_LIMIT_CHANGE" and not is_curtailed):
                    new_alarms_state[aid] = prev
                    if _pref(prev.get("pref_category", ""), "dashboard"):
                        active_anomalies.append(prev)
                    continue
                rec = dict(prev)
                rec["recovery_time"] = f"{date_str} {eval_ora or now.strftime('%H:%M')}"
                append_alarm_history(date_str, rec)
                if send_alerts and prev.get("severity") == "red" and _pref("recovery", "telegram"):
                    tg_recoveries.append(f"✅ <b>{_esc(prev.get('type'))}</b> — <code>{_esc(prev.get('inverter'))}</code> ripristinato")

        if send_alerts and (tg_queue or tg_recoveries):
            def _fmt_label(a: dict) -> str:
                base = a.get("inverter", "?")
                parts = [p for p in [a.get("ddg"), f"{a['tx']}/{a['mv_line']}" if a.get("tx") and a.get("mv_line") else a.get("tx")] if p]
                return f"{base} ({' • '.join(parts)})" if parts else base

            lines = []
            crits = [a for a, _ in tg_queue if a.get("severity") == "red"]
            warns = [a for a, _ in tg_queue if a.get("severity") != "red"]
            if crits:
                lines.append("🚨 <b>CASTELLARE MAMMANA — ALLARME CRITICO</b>")
                for a in crits:
                    lines.append(f"• <code>{_esc(_fmt_label(a))}</code> <b>{_esc(a['type'])}</b>\n  {_esc(a['message'])}")
            if warns:
                if lines:
                    lines.append("")
                lines.append("⚠️ <b>Avvisi</b>")
                for a in warns:
                    lines.append(f"• <code>{_esc(_fmt_label(a))}</code> {_esc(a['type'])}: {_esc(a['message'])}")
            if tg_recoveries:
                if lines:
                    lines.append("")
                lines.append("<b>Ripristini</b>")
                lines.extend(tg_recoveries)

            lines.append(
                f"\nPotenza: <b>{eval_plant_kw:.1f} kW</b>"
                + (f" · POA: <b>{eval_poa:.0f} W/m²</b>" if eval_poa is not None else "")
                + f" · Limite: <b>{eval_grid_limit:.1f}%</b> · {_esc(date_str)} {_esc(eval_ora or '')}"
                + "\n🔗 https://mammana.monitoraggioget.it"
            )
            res = send_telegram_message("\n".join(lines), settings=settings)
            if res.get("ok"):
                for a, _ in tg_queue:
                    a["last_tg_sent"] = now_iso
                    a["last_tg_severity"] = a.get("severity")
                    new_alarms_state[a["id"]] = a
            else:
                logger.warning(f"[MAMMANA] Telegram dispatch deferred: {res.get('error')}")

        save_alarm_state(new_alarms_state)

    active_anomalies.sort(key=lambda a: (0 if a.get("severity") == "red" else 1, a.get("inverter", "")))

    snapshot = {
        "date": date_str,
        "updated_at": now_iso,
        "eval_ora": eval_ora,
        "eval_mode": eval_mode,
        "plant_meta": {
            "plant_id": cfg["plant_id"],
            "name": cfg["name"],
            "vcom_name": cfg["vcom_name"],
            "vcom_system_id": cfg["vcom_system_id"],
            "vcom_code": cfg["vcom_code"],
            "schema_doc": cfg.get("schema_doc"),
            "location": cfg["location"],
            "capacity_kwp": cfg["capacity_kwp"],
            "cei_ac_limit_kw": cfg.get("cei_ac_limit_kw", 6000.0),
            "inverter_model": cfg["inverter_model"],
            "inverter_rated_kw": cfg["inverter_rated_kw"],
            "total_inverters": cfg["total_inverters"],
            "total_strings": cfg.get("total_strings", 367),
            "layout_label": "4-6-6-4",
            "mv_lines": mv_lines_cfg,
            "modules": cfg["modules"],
            "commissioning_date": cfg["commissioning_date"],
            "subdomain": cfg["subdomain"],
        },
        "macro_health": {
            "total_ac_power_kw": round(eval_plant_kw, 1),
            "total_ac_power_mw": round(eval_plant_kw / 1000.0, 3),
            "inv_sum_kw": round(eval_inv_sum, 1),
            "peer_median_kw": peer_median_kw,
            "peer_median_spec": round(peer_median_spec, 4),
            "peak_ac_kw": round(peak_ac_kw, 1),
            "peak_time": peak_ora,
            "daily_energy_kwh": round(plant_energy_kwh, 1),
            "daily_energy_mwh": round(plant_energy_kwh / 1000.0, 3),
            "poa_wm2": eval_poa,
            "poa_peak_wm2": round(poa_peak_wm2, 1),
            "grid_limit_pct": eval_grid_limit,
            "online": online_cnt,
            "tripped": tripped_cnt,
            "comms_lost": comms_lost_cnt,
            "total_inverters": len(inv_ids),
            "daylight_start": daylight_start,
            "latest_time": latest_data_ora,
        },
        "transformers": transformers_out,
        "inverters": inverters_out,
        "sensors": sensors_out,
        "intraday": {
            "ora": ora_series,
            "plant_kw": plant_kw_series,
            "inv_sum_kw": inv_sum_series,
            "t1_kw": tx_series.get("T1", []),
            "t2_kw": tx_series.get("T2", []),
            "t3_kw": tx_series.get("T3", []),
            "t4_kw": tx_series.get("T4", []),
            "poa_wm2": poa_series,
            "grid_limit_pct": grid_limit_series,
        },
        "active_anomalies": active_anomalies,
        "historical_trail": get_alarm_history(date_str),
        "extraction_status": get_extraction_status(date_str),
        "thresholds": th,
    }

    save_snapshot(date_str, snapshot)
    logger.info(
        f"[MAMMANA] Analyzed {date_str} ({eval_mode} @ {eval_ora}): "
        f"{eval_plant_kw:.1f} kW, {plant_energy_kwh:.0f} kWh, POA {eval_poa}, "
        f"{online_cnt}/{len(inv_ids)} online, {len(active_anomalies)} alerts"
    )
    return snapshot
