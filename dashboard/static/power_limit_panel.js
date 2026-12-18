/*
 * power_limit_panel.js — Active Power Limit (Logger4000 TX1-TX3) as a "LIM" LED
 * ---------------------------------------------------------------------------
 * <script src="/static/power_limit_panel.js" defer></script>
 *   /dashboard (v1) → LIM LED in every card of "Matrice Salute Inverter"
 *                     (app.js calls window.plLimitLed(name)) + compact chip in the
 *                     matrix header
 *   /v2 (NOC)       → LIM segment in every tower's LED ladder, chip in the matrix
 *                     header, compact pill per cabin
 * Data: GET /api/power_limit  (receiver.py ← MQTT telemetry/plant/power_limit, every 15 min)
 *
 * LED colours: green  = follows the standard limit (87.6 %)
 *              orange = external curtailment (all inverters on another value)
 *              yellow = low production vs TX peers
 *              red    = PROBLEM: not following the limit / no communication / stopped
 *              grey   = standby (night) or no data
 */
(function () {
  "use strict";
  const POLL_MS = 60000;
  const STATUS_IT = {
    not_following_ppc: "Non segue il limite",
    comm_error: "Errore comunicazione",
    logger_unreachable: "Logger non raggiungibile",
    stopped: "Inverter fermo",
    low_power: "Produzione bassa",
  };
  const CRIT = new Set(["not_following_ppc", "comm_error", "logger_unreachable", "stopped"]);

  const css = `
  .led.orange{background:#fb923c;box-shadow:0 0 6px rgba(251,146,60,.6)}
  .led-bar-segment.orange{background:rgba(251,146,60,.18);border-color:#fb923c;color:#fb923c}
  .led-dot.lim{background:#10b981}
  .pl-chip{display:inline-flex;align-items:center;gap:.3rem;font-size:.64rem;font-weight:700;letter-spacing:.04em;
    padding:.14rem .5rem;border-radius:999px;border:1px solid rgba(16,185,129,.35);background:rgba(16,185,129,.12);
    color:#10b981;font-family:var(--font-mono,monospace);white-space:nowrap;cursor:default;vertical-align:middle}
  .pl-chip.ext{background:rgba(251,146,60,.14);color:#fb923c;border-color:rgba(251,146,60,.45)}
  .pl-chip.warn{background:rgba(245,158,11,.12);color:#f59e0b;border-color:rgba(245,158,11,.4)}
  .pl-chip.bad{background:rgba(239,68,68,.16);color:#ef4444;border-color:rgba(239,68,68,.55)}
  .pl-chip.stale{background:rgba(100,116,139,.15);color:#94a3b8;border-color:rgba(100,116,139,.3)}
  .pl-v1-chip{margin-left:.6rem}
  .pl-v2-head{margin-left:auto;margin-right:1rem}
  .pl-v2-cabin{margin-left:.5rem}
  .pl-pulse{animation:plPulse 1.3s ease-in-out infinite}
  @keyframes plPulse{50%{opacity:.45}}`;

  const pct = (v) => (v === null || v === undefined ? "--" : `${Number(v).toFixed(1)}%`);
  const kw = (v) => (v === null || v === undefined ? "--" : `${Math.round(v).toLocaleString("it-IT")} kW`);
  const two = (n) => String(n).padStart(2, "0");
  const when = (iso) => (iso ? iso.replace("T", " ").slice(5, 16) : "--");

  let DATA = null;           // last /api/power_limit response

  // ── classification → LED colour + tooltip ──────────────────────────────────
  function ledFor(i, L, stale) {
    if (!i) return { color: "grey", title: "LIM: nessun dato" };
    let color = "green";
    if (CRIT.has(i.status)) color = "red";
    else if (i.status === "low_power") color = "yellow";
    else if (!i.running) color = "grey";
    else if (L.curtailment_active) color = "orange";
    if (stale && color !== "red") color = "grey";
    const state = CRIT.has(i.status) || i.status === "low_power" ? `${STATUS_IT[i.status]} — ${i.detail}`
      : !i.running ? `A riposo (${i.device_status || "standby"})`
      : L.curtailment_active ? `Limitazione esterna (standard ${pct(L.standard_limit_pct)})` : "Segue il limite standard";
    return {
      color,
      title: `LIM: ${pct(i.limit_ratio_pct)} · PPC ${pct(L.ppc_limit_pct)} · ${kw(i.active_power_kw)}\n${state}` +
        `\nLogger4000 ${i.tx} · ${i.inverter} · ${when(L.timestamp)}${stale ? " (non aggiornato)" : ""}`,
    };
  }
  function findInv(tx, num) {
    const L = DATA && DATA.latest;
    return L ? (L.inverters || []).find((x) => x.tx === tx && x.num === num) : null;
  }
  // Called by app.js for every card of the v1 matrix: name like "INV TX1-01"
  window.plLimitLed = function (name) {
    const L = DATA && DATA.latest;
    if (!L) return null;
    const m = /TX(\d)\D+(\d+)/.exec(String(name));
    if (!m) return null;
    const tx = (L.transformers || []).find((t) => t.tx === `TX${m[1]}`);
    if (tx && !tx.reachable) return { color: "red", title: `LIM: Logger4000 TX${m[1]} non raggiungibile` };
    return ledFor(findInv(`TX${m[1]}`, Number(m[2])), L, DATA.stale);
  };

  function summary(L, stale) {
    if (!L) return { cls: "stale", text: "LIM --", title: "Nessun dato Logger4000" };
    const following = (L.transformers || []).reduce((a, t) => a + (t.following_ppc || 0), 0);
    let cls = "", text = `LIM ${pct(L.ppc_limit_pct)} · ${following}/${L.inverters_total}`;
    if (stale) cls = "stale";
    else if (L.state === "problem") { cls = "bad pl-pulse"; text += ` · ⚠ ${L.critical}`; }
    else if (L.curtailment_active) { cls = "ext"; text = `LIM ESTERNO ${pct(L.ppc_limit_pct)}`; }
    else if (L.state === "warning") cls = "warn";
    const probs = (L.problems || []).map((p) => `${p.level === "critical" ? "🚨" : "⚠️"} ${p.tx} ${p.inverter}: ${STATUS_IT[p.status] || p.status}`);
    return { cls, text, title: `Limite attuale ${pct(L.ppc_limit_pct)} · standard ${pct(L.standard_limit_pct)}` +
      (L.curtailment_active ? " · LIMITAZIONE ESTERNA" : "") + `\n${probs.length ? probs.join("\n") : "Nessun problema"}` +
      `\nUltima lettura ${when(L.timestamp)}${stale ? " (non aggiornato)" : ""}` };
  }
  function chip(parent, cls, before) {
    let c = parent.querySelector("." + cls);
    if (!c) { c = document.createElement("span"); c.className = cls; parent.insertBefore(c, before || null); }
    return c;
  }
  function setChip(c, base, s) { c.className = `pl-chip ${base} ${s.cls}`; c.textContent = s.text; c.title = s.title; }

  // ── v1 ──────────────────────────────────────────────────────────────────────
  function renderV1() {
    const row = document.querySelector(".matrix-col .section-row");
    if (row) setChip(chip(row, "pl-v1-chip", document.getElementById("inverter-ns-summary")), "pl-v1-chip",
      summary(DATA && DATA.latest, DATA && DATA.stale));
    // patch the LEDs already on screen (app.js re-renders with the hook anyway)
    document.querySelectorAll("#inverter-grid .inverter-card").forEach((card) => {
      const leds = card.querySelectorAll(".led-row .led");
      const r = window.plLimitLed(card.title);
      if (leds.length >= 6 && r) { leds[5].className = `led ${r.color}`; leds[5].title = r.title; }
    });
  }

  // ── v2 ──────────────────────────────────────────────────────────────────────
  function renderV2() {
    const L = DATA && DATA.latest, stale = DATA && DATA.stale;
    const head = document.querySelector(".inverters-section .noc-section-header");
    if (head) {
      setChip(chip(head, "pl-v2-head", head.querySelector(".noc-led-legend")), "pl-v2-head", summary(L, stale));
      const legend = head.querySelector(".noc-led-legend");
      if (legend && !legend.querySelector(".pl-legend-lim")) {
        const sp = document.createElement("span");
        sp.className = "legend-chip pl-legend-lim";
        sp.innerHTML = '<span class="led-dot lim"></span> LIM';
        const div = legend.querySelector(".legend-divider");
        legend.insertBefore(sp, div);
      }
    }
    for (const n of [1, 2, 3]) {
      const txId = `TX${n}`;
      const tx = L && (L.transformers || []).find((x) => x.tx === txId);
      const header = document.querySelector(`#substation-tx${n} .substation-header .sub-name`);
      if (header) {
        let s = { cls: "stale", text: "LIM --", title: "Nessun dato" };
        if (L && tx) {
          s = { cls: "", text: `LIM ${pct(L.ppc_limit_pct)} · ${tx.following_ppc}/${tx.inverters}`,
                title: `${tx.following_ppc}/${tx.inverters} seguono il limite · ${kw(tx.active_power_kw)}` };
          if (stale) s.cls = "stale";
          else if (!tx.reachable) { s.cls = "bad pl-pulse"; s.text = "LOGGER OFFLINE"; }
          else if (tx.critical) { s.cls = "bad pl-pulse"; s.text += ` · ⚠ ${tx.critical}`; }
          else if (L.curtailment_active) s.cls = "ext";
          else if (tx.warning) s.cls = "warn";
        }
        setChip(chip(header, "pl-v2-cabin"), "pl-v2-cabin", s);
      }
      for (let k = 1; k <= 12; k++) {
        const id = `${txId}-${two(k)}`;
        const ladder = document.querySelector(`#tower-${id} .vertical-led-ladder`);
        if (!ladder) continue;
        let seg = document.getElementById(`led-lim-${id}`);
        if (!seg) {
          seg = document.createElement("div");
          seg.id = `led-lim-${id}`;
          seg.innerHTML = '<span class="led-seg-label">LIM</span>';
          ladder.appendChild(seg);
        }
        const r = window.plLimitLed(`INV ${id}`) || { color: "grey", title: "LIM: nessun dato" };
        seg.className = `led-bar-segment ${r.color}${r.color === "red" ? " pl-pulse" : ""}`;
        seg.title = r.title;
      }
    }
  }

  // ── main ────────────────────────────────────────────────────────────────────
  function start() {
    if (!document.getElementById("pl-style")) {
      const st = document.createElement("style"); st.id = "pl-style"; st.textContent = css; document.head.appendChild(st);
    }
    const isV1 = !!document.getElementById("inverter-grid");
    const isV2 = !!document.getElementById("substation-tx1");
    if (!isV1 && !isV2) return;
    const render = () => { if (isV1) renderV1(); if (isV2) renderV2(); };
    async function tick() {
      try {
        const res = await fetch("/api/power_limit", { credentials: "same-origin", cache: "no-store" });
        if (!res.ok) throw new Error("HTTP " + res.status);
        DATA = await res.json();
      } catch (e) { DATA = null; }
      render();
    }
    if (isV2) ["towers-tx1", "towers-tx2", "towers-tx3"].forEach((id) => {   // towers rebuilt → re-add LIM
      const el = document.getElementById(id);
      if (el) new MutationObserver(() => DATA && renderV2()).observe(el, { childList: true });
    });
    tick();
    setInterval(tick, POLL_MS);
  }
  if (document.readyState === "loading") document.addEventListener("DOMContentLoaded", start);
  else start();
})();
