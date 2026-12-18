/*
 * power_limit_panel.js — Limitazione Potenza Attiva (PPC) da Logger4000 TX1-TX3
 * ---------------------------------------------------------------------------
 * Self-contained: include with <script src="/static/power_limit_panel.js" defer></script>
 *   /dashboard (index.html) → full-width section under "Stato Generale Impianto"
 *   /v2        (v2.html)    → PPC pill in each substation header (TX1/TX2/TX3)
 * Data: GET /api/power_limit (written by tracker_testing/receiver.py from MQTT
 * topic telemetry/plant/power_limit, new reading every 15 min).
 *
 * PPC limit  = value all inverters follow → external limitation (normal)
 * Problem    = inverter not following it / no communication / stopped → act now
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

  const css = `
  .pl-section h2 .pl-sub{font-size:.65rem;font-weight:400;color:var(--muted,#94a3b8);margin-left:.75rem}
  .pl-grid{display:grid;grid-template-columns:minmax(220px,1.1fr) repeat(3,minmax(180px,1fr));gap:1rem}
  @media (max-width:1100px){.pl-grid{grid-template-columns:repeat(2,minmax(0,1fr))}}
  @media (max-width:600px){.pl-grid{grid-template-columns:1fr}}
  .pl-card{background:var(--surface,rgba(255,255,255,.05));border:1px solid var(--border,rgba(255,255,255,.1));
    border-radius:14px;padding:1rem 1.1rem;position:relative;overflow:hidden}
  .pl-card.pl-ok{border-left:4px solid var(--green,#10b981)}
  .pl-card.pl-warning{border-left:4px solid var(--yellow,#f59e0b)}
  .pl-card.pl-problem{border-left:4px solid var(--red,#ef4444);box-shadow:0 0 0 1px rgba(239,68,68,.35),0 0 18px rgba(239,68,68,.18)}
  .pl-card.pl-stale{opacity:.65}
  .pl-big{font-size:2.1rem;font-weight:800;line-height:1.1;font-variant-numeric:tabular-nums}
  .pl-label{font-size:.72rem;color:var(--muted,#94a3b8);text-transform:uppercase;letter-spacing:.04em;margin-top:.2rem}
  .pl-chips{display:flex;flex-wrap:wrap;gap:.35rem;margin-top:.6rem}
  .pl-chip{font-size:.68rem;font-weight:700;padding:.18rem .55rem;border-radius:999px;background:rgba(255,255,255,.07);white-space:nowrap}
  .pl-chip.ok{background:rgba(16,185,129,.15);color:var(--green,#10b981)}
  .pl-chip.warn{background:rgba(245,158,11,.15);color:var(--yellow,#f59e0b)}
  .pl-chip.bad{background:rgba(239,68,68,.17);color:var(--red,#ef4444)}
  .pl-chip.info{background:rgba(59,130,246,.15);color:var(--accent,#3b82f6)}
  .pl-tx-head{display:flex;justify-content:space-between;align-items:baseline;gap:.5rem}
  .pl-tx-name{font-weight:800;font-size:1rem}
  .pl-tx-ip{font-size:.65rem;color:var(--muted,#94a3b8);font-family:var(--font-mono,monospace)}
  .pl-row{display:flex;justify-content:space-between;font-size:.8rem;margin-top:.35rem;color:var(--text,#e2e8f0)}
  .pl-row b{font-variant-numeric:tabular-nums}
  .pl-problems{margin-top:1rem;display:grid;gap:.4rem}
  .pl-problem{display:flex;gap:.6rem;align-items:flex-start;font-size:.8rem;padding:.55rem .75rem;border-radius:10px;
    background:rgba(239,68,68,.09);border:1px solid rgba(239,68,68,.3)}
  .pl-problem.warning{background:rgba(245,158,11,.08);border-color:rgba(245,158,11,.3)}
  .pl-problem .pl-what{font-weight:700;white-space:nowrap}
  .pl-problem .pl-detail{color:var(--muted,#94a3b8)}
  .pl-foot{display:flex;flex-wrap:wrap;justify-content:space-between;gap:.5rem;margin-top:.8rem;font-size:.7rem;color:var(--muted,#94a3b8)}
  .pl-events{margin-top:.5rem;font-size:.74rem;color:var(--muted,#94a3b8);display:grid;gap:.2rem}
  .pl-events span.t{font-family:var(--font-mono,monospace);margin-right:.5rem}
  .pl-pulse{animation:plPulse 1.4s ease-in-out infinite}
  @keyframes plPulse{50%{opacity:.45}}
  /* v2 NOC pills */
  .pl-v2-pill{display:inline-flex;align-items:center;gap:.35rem;font-size:.68rem;font-weight:700;letter-spacing:.03em;
    padding:.15rem .55rem;border-radius:999px;margin-left:.5rem;border:1px solid var(--border-subtle,rgba(255,255,255,.1));
    background:rgba(16,185,129,.12);color:var(--green,#10b981);font-family:var(--font-mono,monospace);cursor:default}
  .pl-v2-pill.warn{background:rgba(245,158,11,.12);color:var(--amber,#f59e0b)}
  .pl-v2-pill.bad{background:rgba(239,68,68,.16);color:var(--red,#ef4444);border-color:rgba(239,68,68,.45)}
  .pl-v2-pill.stale{background:rgba(100,116,139,.15);color:var(--text-muted,#64748b)}`;

  const esc = (s) => String(s ?? "").replace(/[&<>"]/g, (c) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;" }[c]));
  const pct = (v) => (v === null || v === undefined ? "--" : `${Number(v).toFixed(1)}%`);
  const kw = (v) => (v === null || v === undefined ? "--" : `${Math.round(v).toLocaleString("it-IT")} kW`);
  const hhmm = (iso) => (iso ? iso.replace("T", " ").slice(11, 16) : "--:--");

  function addStyle() {
    if (document.getElementById("pl-style")) return;
    const st = document.createElement("style");
    st.id = "pl-style";
    st.textContent = css;
    document.head.appendChild(st);
  }

  // ── /dashboard ──────────────────────────────────────────────────────────────
  function mountDashboard() {
    const metrics = document.getElementById("metrics-grid");
    if (!metrics) return null;
    const host = metrics.closest("section");
    const sec = document.createElement("section");
    sec.className = "pl-section";
    sec.id = "power-limit-section";
    sec.innerHTML = `<h2>Limitazione Potenza Attiva <span class="pl-sub">PPC &bull; Logger4000 TX1-TX3 &bull; aggiornamento ogni 15 min</span></h2>
      <div id="pl-body"><div class="pl-card">Caricamento…</div></div>`;
    host.parentNode.insertBefore(sec, host.nextSibling);
    return sec.querySelector("#pl-body");
  }

  function renderDashboard(body, d) {
    const L = d.latest;
    if (!L) {
      body.innerHTML = `<div class="pl-card pl-stale">Nessun dato ricevuto dal gateway Logger4000 (topic telemetry/plant/power_limit).</div>`;
      return;
    }
    const stale = d.stale;
    const stateCls = stale ? "pl-stale" : `pl-${L.state}`;
    const stateChip = L.state === "problem"
      ? `<span class="pl-chip bad pl-pulse">PROBLEMA &bull; ${L.critical} critici</span>`
      : L.state === "warning" ? `<span class="pl-chip warn">${L.warning} avvisi</span>` : `<span class="pl-chip ok">Tutti seguono il PPC</span>`;
    const srcChip = L.limitation_active
      ? `<span class="pl-chip info">Limitazione esterna (PPC)</span>`
      : `<span class="pl-chip ok">Nessuna limitazione</span>`;
    let html = `<div class="pl-grid">
      <div class="pl-card ${stateCls}">
        <div class="pl-big">${pct(L.ppc_limit_pct)}</div>
        <div class="pl-label">Limite PPC impianto</div>
        <div class="pl-chips">${srcChip}${stateChip}${stale ? `<span class="pl-chip warn">Dati non aggiornati</span>` : ""}</div>
        <div class="pl-row" style="margin-top:.7rem"><span>Potenza attiva (Logger)</span><b>${kw(L.total_active_power_kw)}</b></div>
      </div>`;
    for (const t of L.transformers || []) {
      const cls = !t.reachable || t.critical ? "pl-problem" : t.warning ? "pl-warning" : "pl-ok";
      html += `<div class="pl-card ${stale ? "pl-stale" : cls}">
        <div class="pl-tx-head"><span class="pl-tx-name">${esc(t.tx)}</span><span class="pl-tx-ip">${esc(t.logger_ip)}</span></div>
        ${t.reachable ? `
        <div class="pl-row"><span>Seguono il PPC</span><b>${t.following_ppc}/${t.inverters}</b></div>
        <div class="pl-row"><span>In marcia</span><b>${t.running}/${t.inverters}</b></div>
        <div class="pl-row"><span>Potenza</span><b>${kw(t.active_power_kw)}</b></div>
        <div class="pl-chips">${t.critical ? `<span class="pl-chip bad">${t.critical} critici</span>` : ""}${t.warning ? `<span class="pl-chip warn">${t.warning} avvisi</span>` : ""}${!t.critical && !t.warning ? `<span class="pl-chip ok">OK</span>` : ""}</div>`
        : `<div class="pl-row"><span class="pl-chip bad pl-pulse">Logger non raggiungibile</span></div><div class="pl-row" style="color:var(--muted,#94a3b8)">${esc(t.error)}</div>`}
      </div>`;
    }
    html += `</div>`;
    const probs = L.problems || [];
    if (probs.length) {
      html += `<div class="pl-problems">` + probs.map((p) => `
        <div class="pl-problem ${p.level === "critical" ? "" : "warning"}">
          <span class="pl-what">${p.level === "critical" ? "🚨" : "⚠️"} ${esc(p.tx)} ${esc(p.inverter)}</span>
          <span><b>${esc(STATUS_IT[p.status] || p.status)}</b> <span class="pl-detail">— ${esc(p.detail)}${p.level === "critical" ? " &bull; intervento immediato" : ""}</span></span>
        </div>`).join("") + `</div>`;
    }
    const ev = (d.events || []).slice(0, 5);
    html += `<div class="pl-foot"><span>Ultima lettura: <b>${esc((L.timestamp || "").replace("T", " "))}</b>${d.age_s != null ? ` (${Math.round(d.age_s / 60)} min fa)` : ""}</span>
      <span>Problema = inverter che non segue il PPC, senza comunicazione o fermo</span></div>`;
    if (ev.length) {
      html += `<div class="pl-events">` + ev.map((e) => `<div><span class="t">${esc((e.time || "").replace("T", " ").slice(5, 16))}</span>${e.level === "critical" ? "🚨" : e.level === "ok" ? "✅" : e.level === "info" ? "ℹ️" : "⚠️"} ${esc(e.text)}</div>`).join("") + `</div>`;
    }
    body.innerHTML = html;
  }

  // ── /v2 NOC ─────────────────────────────────────────────────────────────────
  function renderV2(d) {
    const L = d.latest;
    for (const n of [1, 2, 3]) {
      const header = document.querySelector(`#substation-tx${n} .substation-header .sub-name`);
      if (!header) continue;
      let pill = header.querySelector(".pl-v2-pill");
      if (!pill) {
        pill = document.createElement("span");
        pill.className = "pl-v2-pill";
        header.appendChild(pill);
      }
      const t = L && (L.transformers || []).find((x) => x.tx === `TX${n}`);
      if (!L || !t) {
        pill.className = "pl-v2-pill stale";
        pill.textContent = "PPC --";
        pill.title = "Nessun dato Logger4000";
        continue;
      }
      const probs = (L.problems || []).filter((p) => p.tx === t.tx);
      let cls = "", text = `PPC ${pct(L.ppc_limit_pct)} · ${t.following_ppc}/${t.inverters}`;
      if (d.stale) cls = "stale";
      else if (!t.reachable) { cls = "bad pl-pulse"; text = "LOGGER OFFLINE"; }
      else if (t.critical) { cls = "bad pl-pulse"; text += ` · ⚠ ${t.critical}`; }
      else if (t.warning) cls = "warn";
      pill.className = `pl-v2-pill ${cls}`;
      pill.textContent = text;
      pill.title = `Limite PPC (esterno): ${pct(L.ppc_limit_pct)}\n${t.following_ppc}/${t.inverters} inverter seguono il PPC · ${kw(t.active_power_kw)}\n` +
        (probs.length ? probs.map((p) => `${p.level === "critical" ? "🚨" : "⚠️"} ${p.inverter}: ${STATUS_IT[p.status] || p.status} — ${p.detail}`).join("\n") : "Nessun problema") +
        `\nUltima lettura: ${hhmm(L.timestamp)}${d.stale ? " (non aggiornato)" : ""}`;
    }
  }

  // ── main ────────────────────────────────────────────────────────────────────
  function start() {
    addStyle();
    const body = mountDashboard();
    const isV2 = !!document.getElementById("substation-tx1");
    if (!body && !isV2) return;
    async function tick() {
      try {
        const res = await fetch("/api/power_limit", { credentials: "same-origin", cache: "no-store" });
        if (!res.ok) throw new Error(res.status);
        const d = await res.json();
        if (body) renderDashboard(body, d);
        if (isV2) renderV2(d);
      } catch (e) {
        if (body) body.innerHTML = `<div class="pl-card pl-stale">Limitazione potenza: dati non disponibili (${esc(e.message)})</div>`;
      }
    }
    tick();
    setInterval(tick, POLL_MS);
  }
  if (document.readyState === "loading") document.addEventListener("DOMContentLoaded", start);
  else start();
})();
