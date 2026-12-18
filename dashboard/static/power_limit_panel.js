/*
 * power_limit_panel.js — Limitazione Potenza Attiva (Logger4000 TX1-TX3)
 * ---------------------------------------------------------------------------
 * Self-contained: <script src="/static/power_limit_panel.js" defer></script>
 *   /dashboard (v1) → section under "Stato Generale Impianto":
 *                     status banner, limit meter vs standard, 3×12 inverter matrix,
 *                     problems + recent events
 *   /v2 (NOC)       → status chip in the inverter-matrix header, summary pill per
 *                     cabin, limit badge on every inverter tower
 * Data: GET /api/power_limit (tracker_testing/receiver.py ← MQTT
 *       telemetry/plant/power_limit, new reading every 15 min).
 *
 * Standard limit 87.6 %  → normal
 * All inverters on another value → LIMITAZIONE ESTERNA (PPC / gestore rete)
 * One inverter off the common value / offline / stopped → PROBLEMA (intervento immediato)
 */
(function () {
  "use strict";
  const POLL_MS = 60000;
  const STATUS_IT = {
    not_following_ppc: "Non segue il PPC",
    comm_error: "Errore comunicazione",
    logger_unreachable: "Logger non raggiungibile",
    stopped: "Inverter fermo",
    low_power: "Produzione bassa",
  };
  const CRIT = new Set(["not_following_ppc", "comm_error", "logger_unreachable", "stopped"]);

  const css = `
  .pl2{--pl-ok:var(--green,#10b981);--pl-warn:var(--yellow,#f59e0b);--pl-ext:#fb923c;--pl-bad:var(--red,#ef4444);
       --pl-idle:#64748b;--pl-card:var(--surface,rgba(255,255,255,.04));--pl-line:var(--border,rgba(255,255,255,.09));
       --pl-muted:var(--muted,#94a3b8)}
  .pl2 h2 .pl-sub{font-size:.65rem;font-weight:400;color:var(--pl-muted);margin-left:.75rem;letter-spacing:.02em}
  .pl2-banner{display:grid;grid-template-columns:auto 1fr auto;gap:1.25rem;align-items:center;padding:1rem 1.25rem;
       border-radius:16px;border:1px solid var(--pl-line);background:var(--pl-card);position:relative;overflow:hidden}
  .pl2-banner::before{content:"";position:absolute;inset:0 auto 0 0;width:5px;background:var(--pl-tone)}
  .pl2-banner::after{content:"";position:absolute;inset:0;background:radial-gradient(600px 120px at 0 50%,var(--pl-glow),transparent 70%);pointer-events:none}
  .pl2-icon{width:46px;height:46px;border-radius:12px;display:grid;place-items:center;font-size:1.4rem;background:var(--pl-glow);color:var(--pl-tone)}
  .pl2-title{font-size:1.05rem;font-weight:800;letter-spacing:.02em;color:var(--pl-tone)}
  .pl2-text{font-size:.8rem;color:var(--pl-muted);margin-top:.15rem}
  .pl2-kpis{display:flex;gap:1.6rem;flex-wrap:wrap;justify-content:flex-end;position:relative;z-index:1}
  .pl2-kpi{text-align:right}
  .pl2-kpi b{display:block;font-size:1.35rem;font-weight:800;font-variant-numeric:tabular-nums;line-height:1.1}
  .pl2-kpi span{font-size:.66rem;text-transform:uppercase;letter-spacing:.05em;color:var(--pl-muted)}
  .pl2-meter{grid-column:1/-1;position:relative;height:8px;border-radius:99px;background:rgba(255,255,255,.07);margin-top:.15rem}
  .pl2-meter i{position:absolute;inset:0 auto 0 0;border-radius:99px;background:var(--pl-tone);transition:width .6s}
  .pl2-meter u{position:absolute;top:-5px;bottom:-5px;width:2px;background:#e2e8f0;opacity:.85}
  .pl2-meter u::after{content:attr(data-l);position:absolute;top:-16px;left:50%;transform:translateX(-50%);font-size:.6rem;color:var(--pl-muted);white-space:nowrap;text-decoration:none}
  .pl2-matrix{margin-top:1rem;display:grid;gap:.55rem}
  .pl2-txrow{display:grid;grid-template-columns:110px repeat(12,minmax(0,1fr));gap:.4rem;align-items:stretch}
  .pl2-txlabel{display:flex;flex-direction:column;justify-content:center;padding:.3rem .6rem;border-radius:10px;background:var(--pl-card);border:1px solid var(--pl-line)}
  .pl2-txlabel b{font-size:.95rem}
  .pl2-txlabel small{font-size:.62rem;color:var(--pl-muted);font-variant-numeric:tabular-nums}
  .pl2-txlabel.bad{border-color:var(--pl-bad);color:var(--pl-bad)}
  .pl2-cell{border-radius:10px;padding:.35rem .25rem .3rem;text-align:center;background:var(--pl-card);border:1px solid var(--pl-line);
       border-top:3px solid var(--pl-c,var(--pl-ok));cursor:default;transition:transform .15s}
  .pl2-cell:hover{transform:translateY(-2px)}
  .pl2-cell .n{font-size:.6rem;color:var(--pl-muted);font-weight:700}
  .pl2-cell .v{font-size:.92rem;font-weight:800;font-variant-numeric:tabular-nums;color:var(--pl-c,var(--pl-ok));line-height:1.2}
  .pl2-cell .k{font-size:.6rem;color:var(--pl-muted);font-variant-numeric:tabular-nums}
  .pl2-cell.idle{--pl-c:var(--pl-idle)} .pl2-cell.warn{--pl-c:var(--pl-warn)} .pl2-cell.ext{--pl-c:var(--pl-ext)}
  .pl2-cell.bad{--pl-c:var(--pl-bad);background:rgba(239,68,68,.12);border-color:rgba(239,68,68,.5);border-top-color:var(--pl-bad)}
  .pl2-legend{display:flex;gap:1rem;flex-wrap:wrap;font-size:.68rem;color:var(--pl-muted);margin-top:.55rem}
  .pl2-legend i{display:inline-block;width:9px;height:9px;border-radius:3px;margin-right:.3rem;vertical-align:-1px}
  .pl2-bottom{display:grid;grid-template-columns:1.3fr 1fr;gap:1rem;margin-top:1rem}
  @media (max-width:1100px){.pl2-bottom{grid-template-columns:1fr}.pl2-txrow{grid-template-columns:repeat(6,minmax(0,1fr))}.pl2-txlabel{grid-column:1/-1}}
  @media (max-width:700px){.pl2-banner{grid-template-columns:auto 1fr}.pl2-kpis{grid-column:1/-1;justify-content:flex-start}.pl2-kpi{text-align:left}}
  .pl2-box{border-radius:14px;border:1px solid var(--pl-line);background:var(--pl-card);padding:.8rem 1rem}
  .pl2-box h3{font-size:.72rem;text-transform:uppercase;letter-spacing:.06em;color:var(--pl-muted);margin:0 0 .55rem;font-weight:700}
  .pl2-prob{display:flex;gap:.6rem;font-size:.8rem;padding:.5rem .65rem;border-radius:9px;margin-top:.35rem;background:rgba(239,68,68,.09);border:1px solid rgba(239,68,68,.32)}
  .pl2-prob.warn{background:rgba(245,158,11,.08);border-color:rgba(245,158,11,.3)}
  .pl2-prob b{white-space:nowrap}
  .pl2-prob span{color:var(--pl-muted)}
  .pl2-empty{font-size:.8rem;color:var(--pl-ok)}
  .pl2-ev{font-size:.75rem;color:var(--pl-muted);padding:.28rem 0;border-bottom:1px dashed var(--pl-line)}
  .pl2-ev:last-child{border-bottom:0}
  .pl2-ev time{font-family:var(--font-mono,monospace);color:var(--text,#e2e8f0);margin-right:.5rem}
  .pl2-foot{font-size:.68rem;color:var(--pl-muted);margin-top:.6rem;display:flex;justify-content:space-between;flex-wrap:wrap;gap:.5rem}
  .pl-pulse{animation:plPulse 1.3s ease-in-out infinite}
  @keyframes plPulse{50%{opacity:.45}}
  /* ── v2 NOC ── */
  .pl-v2-pill{display:inline-flex;align-items:center;gap:.35rem;font-size:.66rem;font-weight:700;letter-spacing:.04em;
     padding:.16rem .55rem;border-radius:999px;margin-left:.5rem;border:1px solid rgba(16,185,129,.35);
     background:rgba(16,185,129,.12);color:var(--green,#10b981);font-family:var(--font-mono,monospace);cursor:default;white-space:nowrap}
  .pl-v2-pill.ext{background:rgba(251,146,60,.14);color:#fb923c;border-color:rgba(251,146,60,.45)}
  .pl-v2-pill.warn{background:rgba(245,158,11,.12);color:var(--amber,#f59e0b);border-color:rgba(245,158,11,.4)}
  .pl-v2-pill.bad{background:rgba(239,68,68,.16);color:var(--red,#ef4444);border-color:rgba(239,68,68,.55)}
  .pl-v2-pill.stale{background:rgba(100,116,139,.15);color:var(--text-muted,#64748b);border-color:rgba(100,116,139,.3)}
  .pl-v2-head{margin-left:auto;margin-right:1rem}
  .pl-tower-limit{display:block;margin:.2rem auto 0;width:calc(100% - 6px);text-align:center;font-family:var(--font-mono,monospace);
     font-size:.6rem;font-weight:700;line-height:1.5;border-radius:5px;background:rgba(16,185,129,.12);color:var(--green,#10b981);
     border:1px solid rgba(16,185,129,.3);font-variant-numeric:tabular-nums}
  .pl-tower-limit.idle{background:rgba(100,116,139,.12);color:#94a3b8;border-color:rgba(100,116,139,.25)}
  .pl-tower-limit.ext{background:rgba(251,146,60,.14);color:#fb923c;border-color:rgba(251,146,60,.4)}
  .pl-tower-limit.warn{background:rgba(245,158,11,.12);color:#f59e0b;border-color:rgba(245,158,11,.35)}
  .pl-tower-limit.bad{background:rgba(239,68,68,.85);color:#fff;border-color:#ef4444}
  .pl-tower-limit.stale{opacity:.5}`;

  const esc = (s) => String(s ?? "").replace(/[&<>"]/g, (c) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;" }[c]));
  const pct = (v, d = 1) => (v === null || v === undefined ? "--" : `${Number(v).toFixed(d)}%`);
  const kw = (v) => (v === null || v === undefined ? "--" : `${Math.round(v).toLocaleString("it-IT")} kW`);
  const two = (n) => String(n).padStart(2, "0");
  const when = (iso) => (iso ? iso.replace("T", " ").slice(5, 16) : "--");

  // Inverter → visual class
  function invClass(i, L) {
    if (CRIT.has(i.status)) return "bad";
    if (i.status === "low_power") return "warn";
    if (!i.running) return "idle";
    if (L.curtailment_active) return "ext";
    return "";
  }
  function invTip(i, L) {
    return `${i.tx}-${two(i.num)} · ${i.inverter} (${i.serial || "-"})\n` +
      `Limite: ${pct(i.limit_ratio_pct)} · PPC ${pct(L.ppc_limit_pct)} · standard ${pct(L.standard_limit_pct)}\n` +
      `Stato: ${i.device_status || "?"} · ${kw(i.active_power_kw)}` +
      (i.status && i.status !== "ok" ? `\n⚠ ${STATUS_IT[i.status] || i.status}: ${i.detail}` : "");
  }
  // Overall state → tone
  function tone(L, stale) {
    if (stale) return { k: "stale", c: "#64748b", g: "rgba(100,116,139,.12)", icon: "⏸", title: "DATI NON AGGIORNATI",
      text: "Nessuna lettura recente dal gateway Logger4000" };
    if (L.state === "problem") return { k: "bad", c: "#ef4444", g: "rgba(239,68,68,.16)", icon: "🚨",
      title: `PROBLEMA · ${L.critical} INVERTER`, text: "Inverter che non segue il limite, senza comunicazione o fermo — intervento immediato" };
    if (L.curtailment_active) return { k: "ext", c: "#fb923c", g: "rgba(251,146,60,.15)", icon: "⚠",
      title: `LIMITAZIONE ESTERNA · ${pct(L.ppc_limit_pct)}`, text: `Tutti gli inverter seguono un limite diverso dallo standard ${pct(L.standard_limit_pct)} (PPC / gestore di rete)` };
    if (L.state === "warning") return { k: "warn", c: "#f59e0b", g: "rgba(245,158,11,.14)", icon: "◐",
      title: `LIMITE STANDARD · ${L.warning} AVVISI`, text: "Limite regolare; alcuni inverter producono meno dei vicini" };
    return { k: "ok", c: "#10b981", g: "rgba(16,185,129,.14)", icon: "✓", title: `LIMITE STANDARD · ${pct(L.ppc_limit_pct)}`,
      text: L.plant_running === false ? "Impianto a riposo (notte) — ultimo limite diurno" : "Tutti gli inverter seguono il limite PPC standard" };
  }

  function addStyle() {
    if (document.getElementById("pl-style")) return;
    const st = document.createElement("style");
    st.id = "pl-style";
    st.textContent = css;
    document.head.appendChild(st);
  }

  // ── v1 /dashboard ───────────────────────────────────────────────────────────
  function mountV1() {
    const metrics = document.getElementById("metrics-grid");
    if (!metrics) return null;
    const host = metrics.closest("section");
    const sec = document.createElement("section");
    sec.className = "pl2";
    sec.id = "power-limit-section";
    sec.innerHTML = `<h2>Limitazione Potenza Attiva <span class="pl-sub">Logger4000 TX1-TX3 &bull; standard 87.6% &bull; lettura ogni 15 min</span></h2>
      <div id="pl-body"><div class="pl2-box">Caricamento…</div></div>`;
    host.parentNode.insertBefore(sec, host.nextSibling);
    return sec.querySelector("#pl-body");
  }

  function renderV1(body, d) {
    const L = d.latest;
    if (!L) { body.innerHTML = `<div class="pl2-box">Nessun dato ricevuto dal gateway Logger4000.</div>`; return; }
    const t = tone(L, d.stale);
    const inv = L.inverters || [];
    const following = (L.transformers || []).reduce((a, x) => a + (x.following_ppc || 0), 0);
    const w = Math.min(100, ((L.ppc_limit_pct || 0) / 110) * 100);
    const stdPos = ((L.standard_limit_pct || 87.6) / 110) * 100;
    let h = `<div class="pl2-banner" style="--pl-tone:${t.c};--pl-glow:${t.g}">
      <div class="pl2-icon ${t.k === "bad" ? "pl-pulse" : ""}">${t.icon}</div>
      <div><div class="pl2-title">${esc(t.title)}</div><div class="pl2-text">${esc(t.text)}</div></div>
      <div class="pl2-kpis">
        <div class="pl2-kpi"><b style="color:${t.c}">${pct(L.ppc_limit_pct)}</b><span>Limite attuale</span></div>
        <div class="pl2-kpi"><b>${pct(L.standard_limit_pct)}</b><span>Standard</span></div>
        <div class="pl2-kpi"><b>${following}/${L.inverters_total}</b><span>Seguono</span></div>
        <div class="pl2-kpi"><b>${kw(L.total_active_power_kw)}</b><span>Potenza logger</span></div>
      </div>
      <div class="pl2-meter" title="Limite attuale ${pct(L.ppc_limit_pct)} (scala 0-110%)"><i style="width:${w}%"></i><u style="left:${stdPos}%" data-l="std ${pct(L.standard_limit_pct)}"></u></div>
    </div><div class="pl2-matrix">`;
    for (const tx of L.transformers || []) {
      const row = inv.filter((i) => i.tx === tx.tx).sort((a, b) => a.num - b.num);
      h += `<div class="pl2-txrow"><div class="pl2-txlabel ${!tx.reachable || tx.critical ? "bad" : ""}">
          <b>${esc(tx.tx)}</b><small>${tx.reachable ? `${tx.following_ppc}/${tx.inverters} · ${kw(tx.active_power_kw)}` : "LOGGER OFFLINE"}</small></div>`;
      if (!tx.reachable) {
        h += `<div class="pl2-cell bad pl-pulse" style="grid-column:span 12"><div class="v">Logger ${esc(tx.logger_ip)} non raggiungibile</div><div class="k">${esc(tx.error)}</div></div>`;
      } else {
        for (const i of row) {
          h += `<div class="pl2-cell ${invClass(i, L)}" title="${esc(invTip(i, L))}">
            <div class="n">${two(i.num)}</div><div class="v">${i.limit_ratio_pct == null ? "--" : Number(i.limit_ratio_pct).toFixed(1)}</div>
            <div class="k">${i.running ? kw(i.active_power_kw) : esc((i.device_status || "—").split(" ")[0])}</div></div>`;
        }
      }
      h += `</div>`;
    }
    h += `</div><div class="pl2-legend">
      <span><i style="background:var(--pl-ok)"></i>Segue il limite standard</span>
      <span><i style="background:var(--pl-ext)"></i>Limitazione esterna</span>
      <span><i style="background:var(--pl-warn)"></i>Produzione bassa</span>
      <span><i style="background:var(--pl-bad)"></i>Problema (intervento immediato)</span>
      <span><i style="background:var(--pl-idle)"></i>A riposo / standby</span></div>`;
    const probs = L.problems || [];
    h += `<div class="pl2-bottom"><div class="pl2-box"><h3>Problemi attivi (${probs.length})</h3>` +
      (probs.length ? probs.map((p) => `<div class="pl2-prob ${p.level === "critical" ? "" : "warn"}">
          <b>${p.level === "critical" ? "🚨" : "⚠️"} ${esc(p.tx)} ${esc(p.inverter)}</b>
          <div><b>${esc(STATUS_IT[p.status] || p.status)}</b> <span>— ${esc(p.detail)}</span></div></div>`).join("")
        : `<div class="pl2-empty">✓ Nessun problema: tutti gli inverter seguono il limite.</div>`) +
      `</div><div class="pl2-box"><h3>Eventi recenti</h3>` +
      ((d.events || []).slice(0, 6).map((e) => `<div class="pl2-ev"><time>${esc(when(e.time))}</time>${e.level === "critical" ? "🚨" : e.level === "ok" ? "✅" : e.level === "warning" ? "⚠️" : "ℹ️"} ${esc(e.text)}</div>`).join("")
        || `<div class="pl2-ev">Nessun evento.</div>`) + `</div></div>
      <div class="pl2-foot"><span>Ultima lettura: <b>${esc((L.timestamp || "").replace("T", " "))}</b>${d.age_s != null ? ` · ${Math.round(d.age_s / 60)} min fa` : ""}</span>
      <span>Fonte: Logger4000 (Parametri Regolazione Potenza → Active Power Limit Ratio)</span></div>`;
    body.innerHTML = h;
  }

  // ── v2 /v2 NOC ──────────────────────────────────────────────────────────────
  function renderV2(d) {
    const L = d.latest;
    const t = L ? tone(L, d.stale) : null;
    // header chip in the inverter-matrix section
    const head = document.querySelector(".inverters-section .noc-section-header");
    if (head) {
      let chip = head.querySelector(".pl-v2-head");
      if (!chip) { chip = document.createElement("span"); chip.className = "pl-v2-pill pl-v2-head"; head.insertBefore(chip, head.querySelector(".noc-led-legend")); }
      chip.className = `pl-v2-pill pl-v2-head ${t ? (t.k === "ok" ? "" : t.k) : "stale"}${t && t.k === "bad" ? " pl-pulse" : ""}`;
      chip.textContent = !L ? "LIMITE POTENZA: --" : `LIMITE ${pct(L.ppc_limit_pct)} · ${t.k === "ext" ? "ESTERNO" : t.k === "bad" ? `${L.critical} PROBLEMI` : "STANDARD"}`;
      chip.title = L ? `${t.title}\n${t.text}\nStandard ${pct(L.standard_limit_pct)} · ultima lettura ${when(L.timestamp)}` : "Nessun dato Logger4000";
    }
    for (const n of [1, 2, 3]) {
      const txId = `TX${n}`;
      const header = document.querySelector(`#substation-tx${n} .substation-header .sub-name`);
      const tx = L && (L.transformers || []).find((x) => x.tx === txId);
      if (header) {
        let pill = header.querySelector(".pl-v2-pill");
        if (!pill) { pill = document.createElement("span"); header.appendChild(pill); }
        let cls = "", text = "LIMITE --";
        if (!L || !tx) cls = "stale";
        else {
          text = `${pct(L.ppc_limit_pct)} · ${tx.following_ppc}/${tx.inverters}`;
          if (d.stale) cls = "stale";
          else if (!tx.reachable) { cls = "bad pl-pulse"; text = "LOGGER OFFLINE"; }
          else if (tx.critical) { cls = "bad pl-pulse"; text += ` · ⚠ ${tx.critical}`; }
          else if (L.curtailment_active) cls = "ext";
          else if (tx.warning) cls = "warn";
        }
        pill.className = `pl-v2-pill ${cls}`;
        pill.textContent = text;
        pill.title = tx ? `Limite ${pct(L.ppc_limit_pct)} (standard ${pct(L.standard_limit_pct)}) · ${tx.following_ppc}/${tx.inverters} seguono · ${kw(tx.active_power_kw)}` : "Nessun dato";
      }
      // badge on every tower
      const invs = L ? (L.inverters || []).filter((i) => i.tx === txId) : [];
      for (let k = 1; k <= 12; k++) {
        const tower = document.getElementById(`tower-${txId}-${two(k)}`);
        if (!tower) continue;
        let b = tower.querySelector(".pl-tower-limit");
        if (!b) { b = document.createElement("span"); tower.appendChild(b); }
        const i = invs.find((x) => x.num === k);
        if (!i || (tx && !tx.reachable)) {
          b.className = `pl-tower-limit ${tx && !tx.reachable ? "bad" : "idle"}`;
          b.textContent = tx && !tx.reachable ? "OFF" : "--";
          b.title = tx && !tx.reachable ? `Logger ${txId} non raggiungibile` : "Nessun dato limite";
          continue;
        }
        b.className = `pl-tower-limit ${invClass(i, L)}${d.stale ? " stale" : ""}${CRIT.has(i.status) ? " pl-pulse" : ""}`;
        b.textContent = i.limit_ratio_pct == null ? "--" : `${Number(i.limit_ratio_pct).toFixed(1)}%`;
        b.title = invTip(i, L);
      }
    }
  }

  // ── main ────────────────────────────────────────────────────────────────────
  function start() {
    addStyle();
    const body = mountV1();
    const isV2 = !!document.getElementById("substation-tx1");
    if (!body && !isV2) return;
    let last = null;
    async function tick() {
      try {
        const res = await fetch("/api/power_limit", { credentials: "same-origin", cache: "no-store" });
        if (!res.ok) throw new Error("HTTP " + res.status);
        last = await res.json();
        if (body) renderV1(body, last);
        if (isV2) renderV2(last);
      } catch (e) {
        if (body) body.innerHTML = `<div class="pl2-box">Limitazione potenza: dati non disponibili (${esc(e.message)})</div>`;
      }
    }
    // v2 may rebuild the towers → re-apply badges
    if (isV2) {
      ["towers-tx1", "towers-tx2", "towers-tx3"].forEach((id) => {
        const el = document.getElementById(id);
        if (el) new MutationObserver((muts) => {
          if (last && muts.some((m) => m.type === "childList" && [...m.addedNodes].some((n) => n.classList && n.classList.contains("inverter-tower"))))
            renderV2(last);
        }).observe(el, { childList: true });
      });
    }
    tick();
    setInterval(tick, POLL_MS);
  }
  if (document.readyState === "loading") document.addEventListener("DOMContentLoaded", start);
  else start();
})();
