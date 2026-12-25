/* Castellare Mammana V1 Dashboard — only real available VCOM metrics */
(function () {
  "use strict";

  const state = {
    selectedDate: null,
    pinnedDate: null, // set only when the user picks a date; null = follow the server's latest day
    availableDates: [],
    snapshot: null,
    alertFilter: "ALL",
    analyticsMode: "plant",
    acSort: { key: "id", asc: true },
    charts: {},
  };

  function el(id) { return document.getElementById(id); }
  function esc(s) {
    if (s == null) return "";
    return String(s).replace(/&/g, "&amp;").replace(/</g, "&lt;").replace(/>/g, "&gt;").replace(/"/g, "&quot;").replace(/'/g, "&#39;");
  }

  function destroyChart(key) {
    if (state.charts[key]) {
      try { state.charts[key].destroy(); } catch (e) {}
      state.charts[key] = null;
    }
  }

  async function apiFetch(url, opts = {}) {
    const resp = await fetch(url, { credentials: "same-origin", ...opts });
    if (resp.status === 401 || (resp.redirected && String(resp.url || "").includes("/login"))) {
      window.location.href = "/login";
      throw new Error("Sessione scaduta");
    }
    return resp;
  }

  function updateSystemStatus({ stale = false, ageSeconds = null, evalMode = null, evalOra = "", error = false } = {}) {
    const dot = el("m-sys-dot");
    const txt = el("m-sys-text");
    const badge = el("m-eval-badge");
    if (badge) {
      badge.removeAttribute("style");
    }

    if (error) {
      if (dot) dot.className = "dot red";
      if (txt) txt.textContent = "DISCONNESSO";
      if (badge) {
        badge.textContent = "ERRORE CONN.";
        badge.className = "link-status-pill";
        badge.style.background = "rgba(239,68,68,0.2)";
        badge.style.color = "#fca5a5";
        badge.style.borderColor = "rgba(239,68,68,0.45)";
      }
      return;
    }

    if (stale) {
      const mins = ageSeconds != null ? Math.floor(ageSeconds / 60) : null;
      if (dot) dot.className = ageSeconds == null ? "dot red" : "dot yellow";
      if (txt) txt.textContent = mins != null ? `STALE (${mins}m)` : "NO SYNC";
      if (badge) {
        badge.textContent = "DATI DATATI";
        badge.className = "link-status-pill";
        badge.style.background = "rgba(245,158,11,0.2)";
        badge.style.color = "#fcd34d";
        badge.style.borderColor = "rgba(245,158,11,0.45)";
      }
      return;
    }

    if (dot) dot.className = "dot green";
    if (txt) txt.textContent = "ONLINE";
    if (badge) {
      if (evalMode === "live") {
        badge.textContent = "LIVE VCOM";
        badge.className = "link-status-pill online";
      } else if (evalMode) {
        badge.textContent = `PICCO STORICO ${evalOra || ""}`.trim();
        badge.className = "link-status-pill";
        badge.style.background = "rgba(59,130,246,0.2)";
        badge.style.color = "#93c5fd";
        badge.style.borderColor = "rgba(59,130,246,0.45)";
      } else {
        badge.textContent = "IN ATTESA";
        badge.className = "link-status-pill";
      }
    }
  }

  async function fetchState(dateStr) {
    const url = dateStr ? `/api/mammana/state?date=${encodeURIComponent(dateStr)}` : "/api/mammana/state";
    let resp;
    try {
      resp = await apiFetch(url);
    } catch (err) {
      updateSystemStatus({ error: true });
      throw err;
    }
    if (!resp.ok) {
      updateSystemStatus({ error: true });
      throw new Error(`HTTP ${resp.status}`);
    }
    const data = await resp.json();
    state.selectedDate = data.selected_date;
    state.availableDates = data.available_dates || [];
    state.snapshot = data.snapshot || null;
    state.stale = !!data.stale;
    state.ageSeconds = data.age_seconds ?? null;
    state.lastSyncAt = data.last_sync_at || null;

    updateSystemStatus({
      stale: state.stale,
      ageSeconds: state.ageSeconds,
      evalMode: state.snapshot ? state.snapshot.eval_mode : null,
      evalOra: state.snapshot ? state.snapshot.eval_ora : "",
    });

    const extLabel = el("m-extraction-status");
    const syncBtn = el("m-sync-btn");
    const trigBtn = el("m-btn-trigger-extraction");
    if (data.is_extracting) {
      if (extLabel) extLabel.textContent = "IN CORSO...";
      if (syncBtn) syncBtn.disabled = true;
      if (trigBtn) trigBtn.disabled = true;
    } else {
      if (extLabel) extLabel.textContent = "PRONTO";
      if (syncBtn) syncBtn.disabled = false;
      if (trigBtn) trigBtn.disabled = false;
    }

    renderDateSelector();
    if (state.snapshot) {
      renderAll();
      fetchHeatmap(state.selectedDate);
    } else {
      renderEmpty();
    }
  }

  function renderDateSelector() {
    const sel = el("m-date-select");
    if (!sel) return;
    const prev = sel.value;
    sel.innerHTML = state.availableDates.map(d =>
      `<option value="${esc(d)}" ${d === state.selectedDate ? "selected" : ""}>${esc(d)}</option>`
    ).join("");
    if (!state.availableDates.length && state.selectedDate) {
      sel.innerHTML = `<option value="${esc(state.selectedDate)}">${esc(state.selectedDate)}</option>`;
    }
    if (prev !== sel.value && state.selectedDate) sel.value = state.selectedDate;
  }

  function renderEmpty() {
    const grid = el("m-inverter-grid");
    if (grid) grid.innerHTML = `<div style="padding:1.5rem;color:var(--muted);">Nessun dato estratto per questa data. Premi "Aggiorna VCOM" per avviare l'estrazione.</div>`;
  }

  function renderAll() {
    const s = state.snapshot;
    if (!s) return;
    const mh = s.macro_health || {};

    el("m-plant-id").textContent = (s.plant_meta && s.plant_meta.vcom_system_id) || "2171130";
    el("m-last-update").textContent = `${s.date} ${s.eval_ora || "--:--"}`;
    el("m-start-time").textContent = mh.daylight_start || "--:--";
    el("m-peak-time").textContent = mh.peak_time ? `${mh.peak_time} (${(mh.peak_ac_kw || 0).toFixed(0)} kW)` : "--:--";

    // KPI Cards
    el("m-val-online").textContent = `${mh.online ?? 0}/${mh.total_inverters ?? 20}`;
    el("m-val-tripped").textContent = mh.tripped ?? 0;
    el("m-val-comms").textContent = mh.comms_lost ?? 0;
    el("m-val-total").textContent = mh.total_inverters ?? 20;

    const pKw = mh.total_ac_power_kw ?? 0;
    el("m-val-total-power").textContent = pKw >= 1000 ? `${(pKw / 1000).toFixed(2)} MW` : `${pKw.toFixed(1)} kW`;
    el("m-val-peak-power").textContent = `Picco: ${(mh.peak_ac_kw ?? 0).toFixed(1)} kW alle ${mh.peak_time || "--:--"}`;

    const dKwh = mh.daily_energy_kwh ?? 0;
    el("m-val-daily-energy").textContent = dKwh >= 1000 ? `${(dKwh / 1000).toFixed(2)} MWh` : `${dKwh.toFixed(0)} kWh`;
    el("m-val-daily-kwh").textContent = `${Math.round(dKwh).toLocaleString("it-IT")} kWh cumulati`;

    el("m-val-poa").textContent = mh.poa_wm2 != null ? `${mh.poa_wm2.toFixed(1)} W/m²` : "--";
    el("m-val-poa-peak").textContent = `Picco: ${(mh.poa_peak_wm2 ?? 0).toFixed(1)} W/m²`;

    const glim = mh.grid_limit_pct ?? 100;
    el("m-val-grid-limit").textContent = `${glim.toFixed(1)}%`;
    el("m-val-grid-sub").textContent = glim < 99.5 ? "Limitazione attiva" : "Nessuna limitazione";

    el("m-peer-summary").textContent = `Resa specifica mediana: ${((mh.peer_median_spec ?? 0) * 1000).toFixed(1)} W/kWp (${(mh.peer_median_kw ?? 0).toFixed(1)} kW med.)`;

    renderIngestionStatus(s.extraction_status || {});
    renderInverterMatrix(s.transformers || [], s.inverters || {});
    renderAlerts(s.active_anomalies || [], s.historical_trail || []);
    renderAcTab(s);
    renderSensorsTab(s);
    renderAnalyticsChart();

    if (window.lucide) window.lucide.createIcons();
  }

  function renderIngestionStatus(ext) {
    const grid = el("m-ingestion-grid");
    if (!grid) return;
    const metrics = [
      { key: "Potenza AC", desc: "20 inverter Huawei SUN2000-330KTL-H1 (kW)" },
      { key: "Potenza attiva", desc: "Potenza totale impianto, POA e Limite rete" },
      { key: "Irraggiamento", desc: "6 sensori (Piranometri & Solarimetri Cab 1/3)" },
    ];
    grid.innerHTML = metrics.map(m => {
      const info = ext[m.key] || { status: "pending", rows: 0, updated_at: "" };
      const st = info.status === "success" ? "success" : (info.status === "error" ? "error" : "pending");
      const timeStr = info.updated_at ? info.updated_at.slice(11, 16) : "--:--";
      return `<div class="m-ing-card">
        <div>
          <div class="name">${esc(m.key)}</div>
          <div class="meta">${esc(m.desc)} &bull; ${info.rows || 0} righe &bull; ${esc(timeStr)}</div>
        </div>
        <span class="m-ing-badge ${st}">${esc(st === "success" ? "OK" : st)}</span>
      </div>`;
    }).join("");
  }

  function renderTxBlockHtml(tx, inverters) {
    const cards = (tx.inverter_ids || []).map(iid => {
      const d = inverters[iid] || {};
      const st = d.status || "grey";
      const acKw = d.ac_v != null ? d.ac_v : null;
      const pctBar = acKw != null ? Math.min(100, Math.round((acKw / (d.cei_ac_kw || 300)) * 100)) : 0;
      const ratioCls = d.ac_ratio_pct == null ? "" : (d.ac_ratio_pct < 55 ? "crit" : (d.ac_ratio_pct < 80 ? "warn" : "ok"));
      const ratioTxt = d.ac_ratio_pct != null ? `${d.ac_ratio_pct.toFixed(0)}% att.` : "—";
      return `<div class="m-inv-card status-${esc(st)}" data-inv-id="${esc(iid)}">
        <div class="m-inv-id">${esc(iid)}</div>
        <div class="m-inv-sub">${esc(d.ddg || "")} &bull; ${d.strings || 18}s</div>
        <div class="m-inv-leds">
          <div class="m-inv-led-wrap"><span class="led ${esc(d.ac || "grey")}"></span><span class="m-inv-led-lbl">AC</span></div>
          <div class="m-inv-led-wrap"><span class="led ${esc(d.comms || "grey")}"></span><span class="m-inv-led-lbl">COM</span></div>
        </div>
        <div class="m-inv-kw">${acKw != null ? acKw.toFixed(1) + " kW" : "OFF"}</div>
        <div class="m-inv-ratio ${ratioCls}">${esc(ratioTxt)}</div>
        <div class="m-inv-bar"><div class="m-inv-bar-fill" style="width:${pctBar}%"></div></div>
      </div>`;
    }).join("");

    const mvCls = (tx.mv_line || "").toLowerCase();
    return `<div class="m-tx-block status-${esc(tx.status || "green")}">
      <div class="m-tx-head">
        <div class="m-tx-title"><span class="m-tx-pill">${esc(tx.id)}</span><span>${esc(tx.name)} (${tx.count})</span><span class="m-mv-pill ${mvCls}">${esc(tx.mv_line || "")}</span></div>
        <div class="m-tx-meta"><b>${(tx.active_kw || 0).toFixed(1)} kW</b> &bull; ${(tx.daily_kwh || 0).toFixed(0)} kWh &bull; ${tx.online || 0}/${tx.count} OK</div>
      </div>
      <div class="m-tx-cards count-${tx.count}">${cards}</div>
    </div>`;
  }

  function renderInverterMatrix(transformers, inverters) {
    const grid = el("m-inverter-grid");
    if (!grid) return;
    const byId = {};
    transformers.forEach(t => { byId[t.id] = t; });
    const row1 = [byId.T1, byId.T2].filter(Boolean).map(t => renderTxBlockHtml(t, inverters)).join("");
    const row2 = [byId.T3, byId.T4].filter(Boolean).map(t => renderTxBlockHtml(t, inverters)).join("");
    grid.innerHTML = `<div class="m-tx-row r-4-6">${row1}</div><div class="m-tx-row r-6-4">${row2}</div>`;

    grid.querySelectorAll(".m-inv-card").forEach(card => {
      const iid = card.dataset.invId;
      card.addEventListener("mouseenter", (e) => showTooltip(e, iid));
      card.addEventListener("mousemove", (e) => positionTooltip(e));
      card.addEventListener("mouseleave", hideTooltip);
      card.addEventListener("click", () => openInverterModal(iid));
    });
  }

  function showTooltip(e, iid) {
    const tip = el("m-hover-tooltip");
    const d = (state.snapshot && state.snapshot.inverters && state.snapshot.inverters[iid]) || null;
    if (!tip || !d) return;

    const reasons = d.reasons || [];
    const hasCrit = d.status === "red" || d.status === "offline";
    const hasWarn = !hasCrit && d.status === "yellow";
    tip.classList.remove("has-crit", "has-warn");
    if (hasCrit) tip.classList.add("has-crit");
    else if (hasWarn) tip.classList.add("has-warn");

    const chipCls = d.status === "red" ? "crit" : (d.status === "yellow" ? "warn" : (d.status === "offline" || d.status === "grey" ? "grey" : "ok"));
    const chipLbl = d.status === "red" ? "CRITICO" : (d.status === "yellow" ? "AVVISO" : (d.status === "offline" ? "OFFLINE" : "OK"));

    const alertsHtml = reasons.length
      ? reasons.map(r => `<div class="m-tt-alert ${r.severity === "yellow" ? "warn" : ""}"><b>${esc(r.title)}</b><br>${esc(r.desc)}</div>`).join("")
      : `<div class="m-tt-alert ok">Produzione nella norma rispetto alla mediana impianto.</div>`;

    tip.innerHTML = `
      <div class="m-tt-head">
        <span class="m-tt-title">${esc(d.id)} (${esc(d.ddg || "")}) &bull; ${esc(d.tx_name)} &bull; ${esc(d.mv_line || "")}</span>
        <span class="m-tt-chip ${chipCls}">${chipLbl}</span>
      </div>
      ${alertsHtml}
      <div class="m-tt-grid">
        <span>Seriale:</span><b>${esc(d.serial)}</b>
        <span>Stringhe:</span><b>${d.strings || 18} (${(d.dc_kwp || 0).toFixed(2)} kWp)</b>
        <span>Potenza AC:</span><b>${d.ac_v != null ? d.ac_v.toFixed(1) + " kW" : "—"}</b>
        <span>Atteso (DC-norm):</span><b>${d.expected_ac_kw != null ? d.expected_ac_kw.toFixed(1) + " kW" : "—"}</b>
        <span>Rapporto:</span><b>${d.ac_ratio_pct != null ? d.ac_ratio_pct.toFixed(1) + "%" : "—"}</b>
        <span>Picco:</span><b>${(d.peak_kw || 0).toFixed(1)} kW (${esc(d.peak_ora || "--:--")})</b>
        <span>Energia:</span><b>${(d.daily_kwh || 0).toFixed(0)} kWh</b>
        <span>Limite CEI 0-16:</span><b>${(d.cei_ac_kw || 300).toFixed(0)} kW</b>
      </div>
    `;
    tip.style.display = "flex";
    positionTooltip(e);
  }

  function positionTooltip(e) {
    const tip = el("m-hover-tooltip");
    if (!tip || tip.style.display === "none") return;
    const w = tip.offsetWidth || 280;
    const h = tip.offsetHeight || 180;
    let x = e.clientX + 16;
    let y = e.clientY - h / 2;
    if (x + w > window.innerWidth - 12) x = e.clientX - w - 16;
    if (y < 12) y = 12;
    if (y + h > window.innerHeight - 12) y = window.innerHeight - h - 12;
    tip.style.left = `${Math.round(x)}px`;
    tip.style.top = `${Math.round(y)}px`;
  }

  function hideTooltip() {
    const tip = el("m-hover-tooltip");
    if (tip) tip.style.display = "none";
  }

  function renderAlerts(anomalies, history) {
    const critBox = el("m-alerts-critical");
    const otherBox = el("m-alerts-others");
    const histBox = el("m-historical-container");

    const filtered = state.alertFilter === "ALL"
      ? anomalies
      : anomalies.filter(a => a.severity === state.alertFilter);

    const crits = filtered.filter(a => a.severity === "red");
    const others = filtered.filter(a => a.severity !== "red");

    const isInvId = (s) => /^\d+\.\d+$/.test(String(s || ""));
    const makeCard = (a, isHist = false) => {
      const cls = a.severity === "red" ? "critical" : "warning";
      const clickable = isInvId(a.inverter);
      return `<div class="alert-item ${cls}" style="cursor:${clickable ? "pointer" : "default"};" ${clickable ? `data-open-inv="${esc(a.inverter)}"` : ""}>
        <div class="alert-header">
          <span class="alert-type">${esc(a.type)}</span>
          <span class="alert-inv">${esc(a.inverter)}</span>
        </div>
        <div class="alert-msg">${esc(a.message)}</div>
        <div class="alert-time">${esc(a.trip_time || "")}${isHist && a.recovery_time ? ` &rarr; ${esc(a.recovery_time)}` : ""}</div>
      </div>`;
    };

    if (critBox) {
      critBox.innerHTML = crits.length
        ? crits.map(a => makeCard(a)).join("")
        : `<div class="alert-item info" style="opacity:0.75;"><div class="alert-msg">Nessun allarme critico attivo.</div></div>`;
      critBox.querySelectorAll("[data-open-inv]").forEach(node => {
        node.addEventListener("click", () => openInverterModal(node.dataset.openInv));
      });
    }

    if (otherBox) {
      otherBox.innerHTML = others.length
        ? others.map(a => makeCard(a)).join("")
        : `<div class="alert-item info" style="opacity:0.7;"><div class="alert-msg">Nessun avviso attivo.</div></div>`;
      otherBox.querySelectorAll("[data-open-inv]").forEach(node => {
        node.addEventListener("click", () => openInverterModal(node.dataset.openInv));
      });
    }

    if (histBox) {
      histBox.innerHTML = history.length
        ? history.map(h => makeCard(h, true)).join("")
        : `<div class="alert-item info" style="opacity:0.65;"><div class="alert-msg">Nessun allarme chiuso registrato in questa data.</div></div>`;
    }
  }

  async function fetchHeatmap(dateStr) {
    const grid = el("m-heatmap-grid");
    const leg = el("m-heatmap-legend");
    if (!grid) return;
    try {
      const resp = await apiFetch(`/api/mammana/heatmap?date=${encodeURIComponent(dateStr || "")}`);
      if (!resp.ok) return;
      const data = await resp.json();
      const maxKw = data.max_kw || 330;
      el("m-heatmap-subtitle").textContent = `Data: ${data.date} • Slot 15 min • Max ${maxKw.toFixed(0)} kW`;

      let html = `<div></div>`;
      for (let h = 0; h < 24; h++) {
        html += `<div class="m-hm-hour" style="grid-column: span 4;">${h}</div>`;
      }
      (data.rows || []).forEach(r => {
        html += `<div class="m-hm-lbl">${esc(r.id)}</div>`;
        r.values.forEach(v => {
          let bg = "rgba(255,255,255,0.035)";
          if (v != null && v > 0.2) {
            const ratio = Math.min(1, v / maxKw);
            const alpha = (0.18 + ratio * 0.82).toFixed(2);
            bg = ratio > 0.65 ? `rgba(16,185,129,${alpha})` : `rgba(14,165,233,${alpha})`;
          }
          html += `<div class="m-hm-cell" style="background:${bg}"></div>`;
        });
      });
      grid.innerHTML = html;
      if (leg) {
        leg.innerHTML = `<span>0 kW</span>
          <span style="width:14px;height:10px;border-radius:2px;background:rgba(14,165,233,0.4);"></span><span>Bassa</span>
          <span style="width:14px;height:10px;border-radius:2px;background:rgba(14,165,233,0.8);"></span><span>Media</span>
          <span style="width:14px;height:10px;border-radius:2px;background:rgba(16,185,129,0.95);"></span><span>Alta (${maxKw.toFixed(0)} kW)</span>`;
      }
    } catch (e) {}
  }

  function renderAcTab(s) {
    if (!window.ApexCharts) return;
    const intra = s.intraday || {};
    const cats = intra.ora || [];

    destroyChart("txAc");
    const txEl = el("m-chart-tx-ac");
    if (txEl && cats.length) {
      state.charts.txAc = new ApexCharts(txEl, {
        chart: { type: "line", height: 320, background: "transparent", toolbar: { show: true } },
        theme: { mode: "dark" },
        stroke: { width: 2, curve: "smooth" },
        colors: ["#38bdf8", "#10b981", "#f59e0b", "#a78bfa"],
        series: [
          { name: "T1 (4 Inv • L1)", data: intra.t1_kw || [] },
          { name: "T2 (6 Inv • L2)", data: intra.t2_kw || [] },
          { name: "T3 (6 Inv • L1)", data: intra.t3_kw || [] },
          { name: "T4 (4 Inv • L2)", data: intra.t4_kw || [] },
        ],
        xaxis: { categories: cats, tickAmount: 12, labels: { style: { colors: "#94a3b8" } } },
        yaxis: { title: { text: "kW" }, labels: { formatter: v => v != null ? v.toFixed(0) : "" } },
        grid: { borderColor: "rgba(255,255,255,0.06)" },
        tooltip: { shared: true, theme: "dark" },
      });
      state.charts.txAc.render();
    }

    const invList = Object.values(s.inverters || {});
    destroyChart("invBar");
    const barEl = el("m-chart-inv-bar");
    if (barEl && invList.length) {
      state.charts.invBar = new ApexCharts(barEl, {
        chart: { type: "bar", height: 300, background: "transparent", toolbar: { show: false } },
        theme: { mode: "dark" },
        plotOptions: { bar: { borderRadius: 4, distributed: true } },
        legend: { show: false },
        colors: invList.map(i => i.status === "red" ? "#ef4444" : (i.status === "yellow" ? "#f59e0b" : "#10b981")),
        series: [{ name: "Potenza AC (kW)", data: invList.map(i => i.ac_v != null ? i.ac_v : 0) }],
        xaxis: { categories: invList.map(i => i.id), labels: { rotate: -45, style: { colors: "#94a3b8", fontSize: "10px" } } },
        yaxis: { title: { text: "kW" } },
        grid: { borderColor: "rgba(255,255,255,0.06)" },
      });
      state.charts.invBar.render();
    }

    renderAcTable(invList);
  }

  function renderAcTable(invList) {
    const tbody = el("m-ac-tbody");
    if (!tbody) return;
    const { key, asc } = state.acSort;
    const sorted = invList.slice().sort((a, b) => {
      const av = a[key] ?? -1;
      const bv = b[key] ?? -1;
      if (av < bv) return asc ? -1 : 1;
      if (av > bv) return asc ? 1 : -1;
      return 0;
    });
    tbody.innerHTML = sorted.map(d => `<tr data-open-inv="${esc(d.id)}">
      <td><b>${esc(d.id)}</b></td>
      <td>${esc(d.ddg || "")}</td>
      <td>${esc(d.tx)} (${esc(d.mv_line || "")})</td>
      <td>${esc(d.serial)}</td>
      <td>${d.strings || 18} / ${(d.dc_kwp || 0).toFixed(1)}</td>
      <td>${d.ac_v != null ? d.ac_v.toFixed(1) : "—"}</td>
      <td>${d.ac_ratio_pct != null ? d.ac_ratio_pct.toFixed(1) + "%" : "—"}</td>
      <td>${(d.peak_kw || 0).toFixed(1)}</td>
      <td>${(d.daily_kwh || 0).toFixed(0)}</td>
      <td><span class="m-pill-st ${esc(d.status)}">${esc(d.status)}</span></td>
    </tr>`).join("");
    tbody.querySelectorAll("tr[data-open-inv]").forEach(tr => {
      tr.addEventListener("click", () => openInverterModal(tr.dataset.openInv));
    });
  }

  function renderSensorsTab(s) {
    const grid = el("m-sensors-grid");
    if (grid) {
      const mh = s.macro_health || {};
      const poaCard = `<div class="m-sensor-card" style="border-color:rgba(251,191,36,0.45);">
        <div class="s-name">POA Impianto (Riferimento)</div>
        <div class="s-val">${mh.poa_wm2 != null ? mh.poa_wm2.toFixed(1) + " W/m²" : "—"}</div>
        <div class="s-meta">Picco: ${(mh.poa_peak_wm2 ?? 0).toFixed(1)} W/m²</div>
      </div>`;
      const cards = (s.sensors || []).map(sc => `<div class="m-sensor-card">
        <div class="s-name">${esc(sc.name)}</div>
        <div class="s-val">${sc.current_wm2 != null ? sc.current_wm2.toFixed(1) + " W/m²" : "—"}</div>
        <div class="s-meta">Picco: ${(sc.peak_wm2 ?? 0).toFixed(1)} W/m² &bull; Media giorno: ${sc.avg_day_wm2 != null ? sc.avg_day_wm2.toFixed(1) : "—"} W/m²</div>
      </div>`).join("");
      grid.innerHTML = poaCard + cards;
    }

    if (!window.ApexCharts) return;
    const intra = s.intraday || {};
    destroyChart("poaPower");
    const box = el("m-chart-poa-power");
    if (box && (intra.ora || []).length) {
      state.charts.poaPower = new ApexCharts(box, {
        chart: { type: "line", height: 350, background: "transparent" },
        theme: { mode: "dark" },
        stroke: { width: [2.5, 2], curve: "smooth" },
        colors: ["#38bdf8", "#fbbf24"],
        series: [
          { name: "Potenza Totale (kW)", data: intra.plant_kw || [] },
          { name: "POA (W/m²)", data: intra.poa_wm2 || [] },
        ],
        xaxis: { categories: intra.ora, tickAmount: 12, labels: { style: { colors: "#94a3b8" } } },
        yaxis: [
          { title: { text: "Potenza (kW)" }, labels: { formatter: v => v != null ? v.toFixed(0) : "" } },
          { opposite: true, title: { text: "Irraggiamento (W/m²)" }, labels: { formatter: v => v != null ? v.toFixed(0) : "" } },
        ],
        grid: { borderColor: "rgba(255,255,255,0.06)" },
        tooltip: { shared: true, theme: "dark" },
      });
      state.charts.poaPower.render();
    }
  }

  function renderAnalyticsChart() {
    if (!window.ApexCharts || !state.snapshot) return;
    const intra = state.snapshot.intraday || {};
    const cats = intra.ora || [];
    const box = el("m-chart-analytics");
    if (!box || !cats.length) return;
    destroyChart("analytics");

    let cfg;
    if (state.analyticsMode === "cabins") {
      cfg = {
        colors: ["#38bdf8", "#10b981", "#f59e0b", "#a78bfa"],
        series: [
          { name: "T1 (4 Inv • L1)", data: intra.t1_kw || [] },
          { name: "T2 (6 Inv • L2)", data: intra.t2_kw || [] },
          { name: "T3 (6 Inv • L1)", data: intra.t3_kw || [] },
          { name: "T4 (4 Inv • L2)", data: intra.t4_kw || [] },
        ],
        yaxis: { title: { text: "Potenza (kW)" } },
      };
    } else if (state.analyticsMode === "limit") {
      cfg = {
        colors: ["#f87171", "#38bdf8"],
        series: [
          { name: "Limite Potenza Attiva (%)", data: intra.grid_limit_pct || [] },
          { name: "Potenza Totale (kW)", data: intra.plant_kw || [] },
        ],
        yaxis: [
          { title: { text: "Limite (%)" }, min: 0, max: 105 },
          { opposite: true, title: { text: "kW" } },
        ],
      };
    } else {
      cfg = {
        colors: ["#10b981", "#fbbf24"],
        series: [
          { name: "Potenza Totale Impianto (kW)", data: intra.plant_kw || [] },
          { name: "POA (W/m²)", data: intra.poa_wm2 || [] },
        ],
        yaxis: [
          { title: { text: "Potenza (kW)" } },
          { opposite: true, title: { text: "W/m²" } },
        ],
      };
    }

    state.charts.analytics = new ApexCharts(box, {
      chart: { type: "line", height: 400, background: "transparent" },
      theme: { mode: "dark" },
      stroke: { width: 2, curve: "smooth" },
      colors: cfg.colors,
      series: cfg.series,
      xaxis: { categories: cats, tickAmount: 14, labels: { style: { colors: "#94a3b8" } } },
      yaxis: cfg.yaxis,
      grid: { borderColor: "rgba(255,255,255,0.06)" },
      tooltip: { shared: true, theme: "dark" },
    });
    state.charts.analytics.render();
  }

  async function openInverterModal(invId) {
    const modal = el("m-inv-modal");
    if (!modal) return;
    el("m-modal-inv-id").textContent = invId;
    el("m-modal-inv-title").textContent = `Dettaglio Inverter ${invId}`;
    modal.style.display = "flex";

    try {
      const resp = await apiFetch(`/api/mammana/inverter/${encodeURIComponent(invId)}?date=${encodeURIComponent(state.selectedDate || "")}`);
      if (!resp.ok) return;
      const data = await resp.json();
      const d = data.inverter || {};
      const ser = data.series || {};

      el("m-modal-inv-title").textContent = `${d.ddg || ""} • ${d.tx_name || d.tx} • Linea MT ${d.mv_line || ""} • ${d.serial || ""}`;
      el("m-modal-alerts").innerHTML = (d.reasons || []).length
        ? d.reasons.map(r => `<div class="m-tt-alert ${r.severity === "yellow" ? "warn" : ""}" style="margin-bottom:0.35rem;"><b>${esc(r.title)}</b> — ${esc(r.desc)}</div>`).join("")
        : `<div class="m-tt-alert ok">Nessuna anomalia rilevata su ${esc(invId)} allo snapshot selezionato.</div>`;

      el("m-modal-kpis").innerHTML = [
        ["Potenza AC", d.ac_v != null ? `${d.ac_v.toFixed(1)} kW` : "OFF"],
        ["Vs Atteso (DC-norm)", d.ac_ratio_pct != null ? `${d.ac_ratio_pct.toFixed(1)}% (${(d.expected_ac_kw || 0).toFixed(1)} kW)` : "—"],
        ["Stringhe / DC", `${d.strings || 18} str • ${(d.dc_kwp || 0).toFixed(2)} kWp`],
        ["Picco Giornaliero", `${(d.peak_kw || 0).toFixed(1)} kW (${d.peak_ora || "--:--"})`],
        ["Energia Giornaliera", `${(d.daily_kwh || 0).toFixed(0)} kWh`],
        ["Limite CEI 0-16", `${(d.cei_ac_kw || 300).toFixed(0)} kW`],
      ].map(([lbl, val]) => `<div class="m-mkpi"><div class="lbl">${esc(lbl)}</div><div class="val">${esc(val)}</div></div>`).join("");

      destroyChart("modalInv");
      if (window.ApexCharts && (ser.ora || []).length) {
        state.charts.modalInv = new ApexCharts(el("m-modal-chart"), {
          chart: { type: "line", height: 270, background: "transparent" },
          theme: { mode: "dark" },
          stroke: { width: [2.5, 1.8], curve: "smooth" },
          colors: ["#38bdf8", "#fbbf24"],
          series: [
            { name: `${invId} (kW)`, data: ser.ac_kw || [] },
            { name: "POA (W/m²)", data: ser.poa_wm2 || [] },
          ],
          xaxis: { categories: ser.ora, tickAmount: 10, labels: { style: { colors: "#94a3b8" } } },
          yaxis: [
            { title: { text: "kW" } },
            { opposite: true, title: { text: "W/m²" } },
          ],
          grid: { borderColor: "rgba(255,255,255,0.06)" },
          tooltip: { shared: true, theme: "dark" },
        });
        state.charts.modalInv.render();
      }
    } catch (e) {}
  }

  async function openSettingsModal() {
    el("m-settings-modal").style.display = "flex";
    el("ms-save-status").textContent = "";
    el("ms-tg-feedback").textContent = "";
    try {
      const resp = await apiFetch("/api/mammana/settings");
      if (!resp.ok) return;
      const cfg = await resp.json();
      const th = cfg.thresholds || {};
      const tg = cfg.telegram || {};
      const ap = cfg.alert_preferences || {};

      el("ms-ac-drop").value = th.ac_drop_below_pct ?? 45;
      el("ms-ac-warn").value = th.ac_warn_below_pct ?? 20;
      el("ms-ac-passes").value = th.ac_crit_passes ?? 2;
      el("ms-min-poa").value = th.min_poa ?? 50;
      el("ms-grid-std").value = th.standard_grid_limit_pct ?? 100;
      el("ms-cooldown").value = th.cooldown_minutes ?? 120;

      el("ms-tg-enabled").checked = tg.enabled !== false;
      el("ms-tg-chat-id").value = tg.chat_id || "";

      ["plant_outage", "cabin_offline", "inverter_trip", "ac_drop", "comm_lost", "grid_limit_change"].forEach(k => {
        const dbEl = el(`mp-${k}-db`);
        const tgEl = el(`mp-${k}-tg`);
        if (dbEl) dbEl.checked = (ap[k] && ap[k].dashboard !== false);
        if (tgEl) tgEl.checked = (ap[k] && ap[k].telegram === true);
      });
      if (el("mp-recovery-tg")) el("mp-recovery-tg").checked = (ap.recovery && ap.recovery.telegram !== false);
    } catch (e) {}
  }

  async function saveSettings() {
    const status = el("ms-save-status");
    status.textContent = "Salvataggio...";
    status.style.color = "#38bdf8";

    const alert_preferences = {};
    ["plant_outage", "cabin_offline", "inverter_trip", "ac_drop", "comm_lost", "grid_limit_change"].forEach(k => {
      alert_preferences[k] = {
        dashboard: !!el(`mp-${k}-db`).checked,
        telegram: !!el(`mp-${k}-tg`).checked,
      };
    });
    alert_preferences.recovery = { telegram: !!el("mp-recovery-tg").checked };

    const payload = {
      thresholds: {
        ac_drop_below_pct: parseFloat(el("ms-ac-drop").value || "45"),
        ac_warn_below_pct: parseFloat(el("ms-ac-warn").value || "20"),
        ac_crit_passes: parseInt(el("ms-ac-passes").value || "2", 10),
        min_poa: parseFloat(el("ms-min-poa").value || "50"),
        standard_grid_limit_pct: parseFloat(el("ms-grid-std").value || "100"),
        cooldown_minutes: parseInt(el("ms-cooldown").value || "120", 10),
      },
      telegram: {
        enabled: !!el("ms-tg-enabled").checked,
        chat_id: el("ms-tg-chat-id").value.trim(),
      },
      alert_preferences,
    };

    try {
      const resp = await apiFetch("/api/mammana/settings", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify(payload),
      });
      const data = await resp.json();
      if (resp.ok && data.status === "success") {
        status.textContent = "Salvato! Rianalisi avviata.";
        status.style.color = "#6ee7b7";
        setTimeout(() => { fetchState(state.pinnedDate); }, 800);
      } else {
        status.textContent = data.message || "Errore salvataggio.";
        status.style.color = "#fca5a5";
      }
    } catch (e) {
      status.textContent = "Errore di rete.";
      status.style.color = "#fca5a5";
    }
  }

  async function testTgChat() {
    const fb = el("ms-tg-feedback");
    fb.textContent = "Invio test via @Mammana_bot...";
    fb.style.color = "#38bdf8";
    try {
      const resp = await apiFetch("/api/mammana/telegram/test", { method: "POST" });
      const data = await resp.json();
      if (resp.ok && data.ok) {
        fb.textContent = `Test inviato con successo a chat_id ${data.chat_id}!`;
        fb.style.color = "#6ee7b7";
      } else {
        fb.textContent = data.error || "Invio fallito.";
        fb.style.color = "#fca5a5";
      }
    } catch (e) {
      fb.textContent = "Errore invio test.";
      fb.style.color = "#fca5a5";
    }
  }

  async function triggerExtraction() {
    try {
      const resp = await apiFetch(`/api/mammana/extract`, { method: "POST" });
      const data = await resp.json();
      if (resp.ok) {
        el("m-extraction-status").textContent = "AVVIATO...";
        state.pinnedDate = null;
        setTimeout(() => fetchState(null), 5000);
      } else {
        alert(data.message || "Impossibile avviare l'estrazione.");
      }
    } catch (e) {}
  }

  function bindEvents() {
    document.querySelectorAll("#m-tab-nav .tab-btn").forEach(btn => {
      btn.addEventListener("click", () => {
        document.querySelectorAll("#m-tab-nav .tab-btn").forEach(b => b.classList.remove("active"));
        document.querySelectorAll("main.tab-content").forEach(m => m.classList.remove("active"));
        btn.classList.add("active");
        const target = el(btn.dataset.tab);
        if (target) target.classList.add("active");
        if (btn.dataset.tab === "tab-ac" && state.snapshot) renderAcTab(state.snapshot);
        if (btn.dataset.tab === "tab-sensors" && state.snapshot) renderSensorsTab(state.snapshot);
        if (btn.dataset.tab === "tab-analytics") renderAnalyticsChart();
      });
    });

    el("m-date-select").addEventListener("change", (e) => { state.pinnedDate = e.target.value; fetchState(e.target.value); });
    el("m-sync-btn").addEventListener("click", triggerExtraction);
    el("m-btn-trigger-extraction").addEventListener("click", triggerExtraction);

    document.querySelectorAll("#m-alert-filter-chips .filter-chip").forEach(chip => {
      chip.addEventListener("click", () => {
        document.querySelectorAll("#m-alert-filter-chips .filter-chip").forEach(c => c.classList.remove("active"));
        chip.classList.add("active");
        state.alertFilter = chip.dataset.filter;
        if (state.snapshot) renderAlerts(state.snapshot.active_anomalies || [], state.snapshot.historical_trail || []);
      });
    });

    document.querySelectorAll("#m-analytics-mode .filter-chip").forEach(chip => {
      chip.addEventListener("click", () => {
        document.querySelectorAll("#m-analytics-mode .filter-chip").forEach(c => c.classList.remove("active"));
        chip.classList.add("active");
        state.analyticsMode = chip.dataset.mode;
        renderAnalyticsChart();
      });
    });

    document.querySelectorAll("#m-ac-table th[data-sort]").forEach(th => {
      th.addEventListener("click", () => {
        const key = th.dataset.sort;
        if (state.acSort.key === key) state.acSort.asc = !state.acSort.asc;
        else { state.acSort.key = key; state.acSort.asc = true; }
        if (state.snapshot) renderAcTable(Object.values(state.snapshot.inverters || {}));
      });
    });

    el("m-modal-close").addEventListener("click", () => { el("m-inv-modal").style.display = "none"; });
    el("m-inv-modal").addEventListener("click", (e) => { if (e.target.id === "m-inv-modal") el("m-inv-modal").style.display = "none"; });

    el("m-settings-btn").addEventListener("click", openSettingsModal);
    el("m-settings-close").addEventListener("click", () => { el("m-settings-modal").style.display = "none"; });
    el("m-settings-modal").addEventListener("click", (e) => { if (e.target.id === "m-settings-modal") el("m-settings-modal").style.display = "none"; });
    el("ms-save-btn").addEventListener("click", saveSettings);
    el("ms-tg-test").addEventListener("click", testTgChat);
  }

  document.addEventListener("DOMContentLoaded", () => {
    bindEvents();
    fetchState(null).catch(() => renderEmpty());
    if (window.lucide) window.lucide.createIcons();
    // Auto-refresh every 60s when viewing live data
    setInterval(() => {
      // Unpinned: always follow the server default so the page rolls over to the new day.
      if (!state.pinnedDate || (state.snapshot && state.snapshot.eval_mode === "live")) {
        fetchState(state.pinnedDate).catch(() => {});
      }
    }, 60000);
  });
})();
