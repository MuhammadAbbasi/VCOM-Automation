/**
 * app.js — Mazara SCADA Monitor frontend logic.
 *
 * WebSocket-based real-time dashboard with 5 tabs:
 *   Tab 1 (Overview): Macro health, ingestion, LED matrix, alerts, downtime
 *   Tab 2 (PR): Performance Ratio detail table for all 36 inverters
 *   Tab 3 (Temp): Temperature detail table for all 36 inverters
 *   Tab 4 (DC): DC Current detail table for all 36 inverters
 *   Tab 5 (AC): AC Power detail table for all 36 inverters
 */

let socket;
let reconnectInterval = 2000;
let currentConfig = null;
let historicalData = [];
let lastData = null; // cache for tab switching
let lastTrackerData = null;
let currentNcuFilter = "all";
let activeAlertFilter = "ALL";

// Ordered list of inverter names matching the analyser
const INVERTER_NAMES = [
  ...Array.from({ length: 12 }, (_, i) => `INV TX1-${String(i + 1).padStart(2, "0")}`),
  ...Array.from({ length: 12 }, (_, i) => `INV TX2-${String(i + 1).padStart(2, "0")}`),
  ...Array.from({ length: 12 }, (_, i) => `INV TX3-${String(i + 1).padStart(2, "0")}`),
];

const FILE_LABELS = {
  PR: "PR Inverter",
  Potenza_AC: "Potenza AC",
  Corrente_DC: "Corrente DC",
  Resistenza_Isolamento: "Resistenza Isol.",
  Temperatura: "Temperatura",
  Irraggiamento: "Irraggiamento",
  Potenza_Attiva: "Grid Limit (Power Control)",
};

// Sort state for detail tables
const sortState = {
  pr:   { column: "value", direction: "desc" },
  temp: { column: "value", direction: "desc" },
  dc:   { column: "value", direction: "desc" },
  ac:   { column: "value", direction: "desc" },
};

// Global link heartbeat cache
let lastHeartbeatTimestamp = null;

// ─── Helpers ──────────────────────────────────────────────────────────────

function el(id) { return document.getElementById(id); }

function safeNum(v, fallback = "—") {
  return (v !== null && v !== undefined && !isNaN(v)) ? v : fallback;
}

function now() {
  return new Date().toLocaleTimeString("it-IT", { hour: "2-digit", minute: "2-digit", second: "2-digit" });
}

function getDomain(name) {
  // "INV TX1-01" → "TX1"
  return name.replace("INV ", "").substring(0, 3);
}

function updateDashboard(data) {
  if (!data || Object.keys(data).length === 0) return;
  document.querySelectorAll('.skeleton').forEach(e => e.classList.remove('skeleton'));
  updateMacro(data);
  updateIngestion(data);
  updateInverterGrid(data);
  updateAlerts(data);
  updateHistory(data);
  updateDowntime(data);
  updateSensorsTab(data);
  updateDataQuality(data);
}

// ─── 1. Macro health ──────────────────────────────────────────────────────

function updateMacro(data) {
  const m = data.macro_health || {};
  el("val-total").textContent   = safeNum(m.total_inverters, 36);
  el("val-online").textContent  = safeNum(m.online, "—");
  el("val-tripped").textContent = safeNum(m.tripped, "—");
  el("val-comms").textContent   = safeNum(m.comms_lost, "—");
  if (el("val-nostate")) el("val-nostate").textContent = safeNum(m.no_state, 0);
  
  // Update Plant ID
  if (data.system_id) {
      if (el("val-plant-id")) el("val-plant-id").textContent = data.system_id;
      if (el("val-footer-plant-id")) el("val-footer-plant-id").textContent = data.system_id;
  }
  
  // Update New Macro Metrics
  if (el("val-total-power")) {
      const pMw = m.total_ac_power_mw || 0;
      el("val-total-power").textContent = `${pMw.toFixed(2)} MW`;
  }
  if (el("val-daily-energy")) {
      const eMwh = m.total_energy_mwh || 0;
      el("val-daily-energy").textContent = `${eMwh.toFixed(2)} MWh`;
  }
  if (el("val-avg-pr")) {
      const avgPr = m.avg_pr || 0;
      el("val-avg-pr").textContent = `${avgPr.toFixed(1)}%`;
  }
  
  // Update Sensor Macro
  const sData = data.sensor_data || {};
  // Try to find a POA value to show on overview
  let poaKey = Object.keys(sData).find(k => k.toUpperCase().includes("POA"));
  // Fallback to any Irradiance key if POA not found
  if (!poaKey) {
      poaKey = Object.keys(sData).find(k => k.includes("Irraggiamento"));
  }

  if (poaKey && el("val-poa")) {
      const pVal = sData[poaKey];
      // If it's a number, format it; otherwise show as is (unless it's just the header name)
      if (typeof pVal === 'number') {
          el("val-poa").textContent = `${pVal.toFixed(1)} W/m²`;
      } else if (typeof pVal === 'string' && !pVal.includes("Irraggiamento")) {
          el("val-poa").textContent = pVal;
      } else {
          el("val-poa").textContent = "—";
      }
  }
  
  // Update Grid Limit
  if (el("val-grid-limit")) {
      // Standard is 87.6% (maximum allowed for this plant)
      const limit = m.grid_limit !== undefined ? m.grid_limit : 87.6;
      el("val-grid-limit").textContent = `${limit.toFixed(1)}%`;
      
      const card = el("card-grid-limit");
      if (limit < 87.5) {
          // Critical drop below allowed maximum
          card.classList.add("alert-red");
          card.classList.remove("alert-yellow", "normal");
      } else {
          // Normal production at or above 87.6%
          card.classList.remove("alert-red", "alert-yellow");
          card.classList.add("normal");
      }
  }

  
  // Header Metadata
  const start = m.plant_start_time || "--:--";
  const fetch = m.last_data_fetch ? m.last_data_fetch.substring(11, 16) : "--:--";
  
  el("meta-start-time").textContent = start;
  el("meta-last-fetch").textContent = fetch;
  
  // Downtime Subtitle
  const sub = el("downtime-subtitle");
  if (sub) {
    sub.textContent = `(Daylight Hours Starting from Production @ ${start})`;
  }
}

// ─── 2. File ingestion status ─────────────────────────────────────────────

function updateIngestion(data) {
  const fs = data.file_status || {};
  const grid = el("ingestion-grid");
  grid.innerHTML = "";

  const linkStatus = data.link_status || {};
  const linkFresh = String(linkStatus.status).toLowerCase() === "online";
  const trackerTimestamp = linkStatus.last_heartbeat || null;

  Object.entries(FILE_LABELS).forEach(([key, label]) => {
    const info = fs[key] || {};
    const status = info.status || "pending";
    const ts = info.timestamp ? info.timestamp.replace("T", " ").substring(11, 19) : "—";

    const card = document.createElement("div");
    card.className = `card file-card ${status}`;
    card.innerHTML = `
      <span class="file-name">${label}</span>
      <span class="file-status">${status === "loading" ? '<span class="spinner"></span>' : ""}${status}</span>
      <span class="file-time">${ts}</span>
    `;
    grid.appendChild(card);
  });

  // Add Tracker Status Card
  if (lastTrackerData && lastTrackerData.length > 0) {
    const latest = [...lastTrackerData].sort((a,b) => (b.last_update || "").localeCompare(a.last_update || ""))[0];
    const fallbackTs = latest && latest.last_update ? latest.last_update.replace("T", " ").substring(11, 19) : "—";
    const ts = trackerTimestamp ? trackerTimestamp.replace("T", " ").substring(11, 19) : fallbackTs;
    const status = linkFresh ? "connected" : "disconnected";
    const styleClass = linkFresh ? "success" : "error";

    // If the link is stale, show an age badge like "stale 65m" or "stale 1h5m"
    let displayTs = ts;
    if (!linkFresh && trackerTimestamp) {
      try {
        const dt = new Date(trackerTimestamp);
        const ageMin = Math.floor((Date.now() - dt.getTime()) / 60000);
        if (!isNaN(ageMin) && ageMin >= 0) {
          if (ageMin >= 60) {
            const hrs = Math.floor(ageMin / 60);
            const mins = ageMin % 60;
            displayTs = `${ts} (stale ${hrs}h${mins}m)`;
          } else {
            displayTs = `${ts} (stale ${ageMin}m)`;
          }
        }
      } catch (e) {
        // fallback: keep ts
      }
    }
    
    const card = document.createElement("div");
    card.className = `card file-card ${styleClass}`;
    card.style.borderLeft = linkFresh ? "4px solid var(--accent)" : "4px solid var(--danger)";
    card.innerHTML = `
      <span class="file-name">TRACKER FIELD</span>
      <span class="file-status">${status}</span>
      <span class="file-time">${displayTs}</span>
    `;
    grid.appendChild(card);
  }
}

// ─── 3. Inverter health matrix ────────────────────────────────────────────

function ledHtml(color, label, value) {
  let displayVal = "";
  if (value !== undefined && value !== null) {
    if (typeof value === "number") {
      if (label === "PR") displayVal = `: ${value.toFixed(1)}%`;
      else if (label === "Temp") displayVal = `: ${value.toFixed(1)}°C`;
      else if (label === "DC") displayVal = `: ${value.toFixed(1)}A`;
      else if (label === "AC") {
          displayVal = (value >= 1000) ? `: ${(value/1000).toFixed(1)}kW` : `: ${Math.round(value)}W`;
      }
      else if (label === "ISO") {
          displayVal = `: ${value.toFixed(0)} kΩ`;
      }
      else displayVal = `: ${value}`;
    } else {
      displayVal = `: ${value}`;
    }
  }
  return `<span class="led ${color}" title="${label}${displayVal}"></span>`;
}

function updateInverterGrid(data) {
  const health = data.inverter_health || {};
  const grid = el("inverter-grid");
  grid.innerHTML = "";
  
  // Group inverters by TX
  const groups = {};
  const nsInverters = [];
  INVERTER_NAMES.forEach(name => {
      const tx = getDomain(name);
      if (!groups[tx]) groups[tx] = [];
      groups[tx].push(name);
  });

  Object.entries(groups).sort().forEach(([tx, inverters]) => {
      const groupContainer = document.createElement("div");
      groupContainer.className = "inverter-group";
      groupContainer.innerHTML = `<div class="group-title">${tx}</div><div class="group-cards"></div>`;
      const cardsContainer = groupContainer.querySelector(".group-cards");
      
      inverters.forEach(name => {
        const flags = health[name] || {};
        const pr      = flags.pr           || "grey";
        const temp    = flags.temp         || "grey";
        const dc      = flags.dc_current   || "grey";
        const ac      = flags.ac_power     || "grey";
        const iso     = flags.iso          || "grey";
        const overall = flags.overall_status || "grey";
        
        if (overall === "no_state" || overall === "purple") {
            nsInverters.push(name.replace("INV TX", "TX"));
        }

        const shortName = name.replace("INV ", "");
        const card = document.createElement("div");
        card.className = `inverter-card status-${overall}`;
        card.title = `${name}`;
        
        const prT   = ledHtml(pr,   "PR",   flags.pr_v);
        const tempT = ledHtml(temp, "Temp", flags.temp_v);
        const dcT   = ledHtml(dc,   "DC",   flags.dc_v);
        const acT   = ledHtml(ac,   "AC",   flags.ac_v);
        const isoT  = ledHtml(iso,  "ISO",  flags.iso_v);
        // LIM: Active Power Limit from Logger4000 (power_limit_panel.js provides window.plLimitLed)
        const lim   = (window.plLimitLed && window.plLimitLed(name)) || { color: "grey", title: "LIM: nessun dato" };
        const limT  = `<span class="led ${lim.color}" title="${String(lim.title).replace(/"/g, "&quot;")}"></span>`;
        
        const getTitle = (html) => {
            const match = html.match(/title="([^"]+)"/);
            return match ? match[1] : "";
        };
        
        card.innerHTML = `
          <div class="inv-name">${shortName}</div>
          <div class="led-row">
            ${prT} ${tempT} ${dcT} ${acT} ${isoT} ${limT}
          </div>
          <div class="led-labels">
            <span class="led-label" title="${getTitle(prT)}">PR</span>
            <span class="led-label" title="${getTitle(tempT)}">T</span>
            <span class="led-label" title="${getTitle(dcT)}">DC</span>
            <span class="led-label" title="${getTitle(acT)}">AC</span>
            <span class="led-label" title="${getTitle(isoT)}">ISO</span>
            <span class="led-label" title="${getTitle(limT)}">LIM</span>
          </div>
        `;
        cardsContainer.appendChild(card);
      });
      grid.appendChild(groupContainer);
  });

  // Update No State summary in header
  const nsSummary = el("inverter-ns-summary");
  if (nsSummary) {
    if (nsInverters.length > 0) {
      nsSummary.innerHTML = `<span style="opacity:0.7; font-size:0.6rem; margin-right:0.5rem">NO STATE:</span> ${nsInverters.join(", ")}`;
    } else {
      nsSummary.textContent = "";
    }
  }

  renderInverterHeatmap();
}

// ─── 4. Active alerts ─────────────────────────────────────────────────────

function updateAlerts(data) {
  const alerts = data.active_anomalies || [];
  const containerCrit = el("alerts-container-critical");
  const containerOthers = el("alerts-container-others");

  if (!containerCrit) return;

  const getSevClass = (a) => {
    const s = (a.severity || "").toLowerCase();
    if (s.includes("red") || s.includes("crit")) return "red";
    if (s.includes("yellow") || s.includes("warn")) return "yellow";
    return "info";
  };

  const alertTemplate = (a) => {
    const sevClass = getSevClass(a);
    const titleText = `${a.inverter || "Unit"} · ${a.type || "Alert"}`;
    const timeDisplay = (a.trip_time || "").includes('T') ? a.trip_time.split('T')[1] : (a.trip_time || "—");
    
    return `
      <div class="alert-item ${sevClass}">
        <div class="alert-header-row">
          <span class="alert-title">${titleText}</span>
          <div class="header-right-meta">
            <span class="alert-time-small">${timeDisplay}</span>
          </div>
        </div>
        <div class="alert-body-text">
           <span class="alert-id-pill">${(a.id || "").slice(-4)}</span> ${a.message || ""}
        </div>
      </div>
    `;
  };

  const criticals = alerts.filter(a => getSevClass(a) === "red")
    .sort((a, b) => (b.trip_time || "").localeCompare(a.trip_time || ""));
    
  const others = alerts.filter(a => getSevClass(a) !== "red")
    .sort((a, b) => {
       const pa = (getSevClass(a) === "yellow" ? 1 : 2);
       const pb = (getSevClass(b) === "yellow" ? 1 : 2);
       if (pa !== pb) return pa - pb;
       return (b.trip_time || "").localeCompare(a.trip_time || "");
    });

  if (containerCrit) {
    containerCrit.innerHTML = criticals.length > 0 
      ? criticals.map(alertTemplate).join("") 
      : '<div class="empty-state" style="padding:1rem; font-size:0.7rem; opacity:0.6;">No critical alerts</div>';
  }

  if (containerOthers) {
    containerOthers.innerHTML = others.length > 0 
      ? others.map(alertTemplate).join("") 
      : '<div class="empty-state" style="padding:1rem; font-size:0.7rem; opacity:0.6;">No active warnings or info messages</div>';
  }
}

// Add event listeners for alert filter chips
function initAlertFilters() {
    const chips = document.querySelectorAll("#alert-filter-chips .filter-chip");
    chips.forEach(chip => {
        chip.addEventListener("click", () => {
            chips.forEach(c => c.classList.remove("active"));
            chip.classList.add("active");
            activeAlertFilter = chip.getAttribute("data-filter");
            if (lastData) updateAlerts(lastData);
        });
    });
}

// ─── 5. Historical alarm trail ────────────────────────────────────────────

function updateHistory(data) {
  historicalData = data.historical_trail || [];
  
  const filterEl = el("history-filter");
  if (filterEl) {
    const currentVal = filterEl.value;
    const uniqueCats = new Set(historicalData.map(a => a.type));
    
    const existingOptions = Array.from(filterEl.options).map(o => o.value);
    let changed = false;
    for (const c of uniqueCats) {
      if (!existingOptions.includes(c)) changed = true;
    }
    
    if (changed || existingOptions.length - 1 !== uniqueCats.size) {
      const opts = ['<option value="ALL">All Categories</option>'];
      [...uniqueCats].sort().forEach(c => {
        opts.push(`<option value="${c}" ${c === currentVal ? 'selected' : ''}>${c}</option>`);
      });
      filterEl.innerHTML = opts.join("");
    }
  }

  renderHistoryTiles();
}

function renderHistoryTiles() {
  const container = el("historical-container");
  if (!container || !historicalData) return;

  const filterEl = el("history-filter");
  const filterVal = filterEl ? filterEl.value : "ALL";

  const getSevClass = (a) => {
    const s = (a.severity || "").toLowerCase();
    if (s.includes("red") || s.includes("crit")) return "red";
    if (s.includes("yellow") || s.includes("warn")) return "yellow";
    return "info";
  };

  const filteredArr = filterVal === "ALL" ? historicalData : historicalData.filter(a => a.type === filterVal);
  
  if (filteredArr.length === 0) {
    container.innerHTML = '<div class="empty-state" style="padding:2rem;">No historical alarms matching filter</div>';
    return;
  }

  // Newest first
  const sorted = [...filteredArr].sort((a, b) => (b.recovery_time || b.trip_time || "").localeCompare(a.recovery_time || a.trip_time || "")).slice(0, 40);

  container.innerHTML = sorted.map(a => {
    const sevClass = getSevClass(a);
    const titleText = `${a.inverter || "Unit"} · ${a.type || "Event"}`;
    // Show recovery time as primary, trip time as secondary
    const timeDisplay = (a.recovery_time || "").includes('T') ? a.recovery_time.split('T')[1] : (a.recovery_time || "—");
    const tripDisplay = (a.trip_time || "").includes('T') ? a.trip_time.split('T')[1] : (a.trip_time || "—");
    
    return `
      <div class="alert-item ${sevClass}" style="filter: grayscale(0.5); opacity: 0.85;">
        <div class="alert-header-row">
          <span class="alert-title">${titleText}</span>
          <div class="header-right-meta">
            <span class="alert-time-small" title="Trip: ${tripDisplay}">Rec: ${timeDisplay}</span>
          </div>
        </div>
        <div class="alert-body-text" style="font-size: 0.65rem;">
           <span class="alert-id-pill" style="opacity:0.6">${(a.id || "").slice(-4)}</span> ${a.message || ""}
        </div>
      </div>
    `;
  }).join("");
}

// ─── 6. Downtime Tracker ────────────────────────────────────────────────────

function updateDowntime(data) {
  const downtime = data.downtime_tracker || {};
  const tbody = el("downtime-tbody");

  const keys = Object.keys(downtime);
  if (keys.length === 0) {
    tbody.innerHTML = '<tr><td colspan="6" class="empty-state">No downtime reported today</td></tr>';
    return;
  }

  // Sort by total time off descending
  const sorted = keys.map(k => downtime[k]).sort((a, b) => b.total_time_off - a.total_time_off);

  tbody.innerHTML = sorted.map(d => `
    <tr>
      <td>${d.inverter || "—"}</td>
      <td>${d.last_data_fetched || "—"}</td>
      <td>${d.last_poa || "—"}</td>
      <td>${d.time_stopped || "—"}</td>
      <td>${d.started_again || "—"}</td>
      <td><strong>${d.total_time_off || "0"}</strong></td>
    </tr>
  `).join("");
}

// ═══════════════════════════════════════════════════════════
// 7. DETAIL TABS (PR, Temperature, DC Current, AC Power)
// ═══════════════════════════════════════════════════════════

/**
 * Generic detail table renderer.
 * @param {Object}  opts
 * @param {string}  opts.metric    - "pr" | "temp" | "dc" | "ac"
 * @param {string}  opts.valueKey  - key in inverter_health flags, e.g. "pr_v"
 * @param {string}  opts.statusKey - key for LED status, e.g. "pr"
 * @param {string}  opts.unit      - "%" | "°C" | "A" | "W"
 * @param {string}  opts.tbodyId   - target <tbody> id
 * @param {Object}  opts.statIds   - { avg, max, min, extra } element IDs
 * @param {boolean} opts.higherIsBetter - true for PR/DC/AC, false for Temp
 * @param {Function} opts.formatValue - custom value formatter
 * @param {Function} opts.formatExtra - custom extra stat formatter
 * @param {Object}  data - full data payload
 */
function renderDetailTable(opts, data) {
  const health = data.inverter_health || {};
  const tbody  = el(opts.tbodyId);
  if (!tbody) return;

  // Collect all values
  const rows = [];
  INVERTER_NAMES.forEach(name => {
    const flags = health[name] || {};
    const rawVal = flags[opts.valueKey];
    const status = flags[opts.statusKey] || "grey";
    const domain = getDomain(name);
    const shortName = name.replace("INV ", "");

    rows.push({
      name,
      shortName,
      domain,
      value: (rawVal !== null && rawVal !== undefined && !isNaN(rawVal)) ? Number(rawVal) : null,
      status,
    });
  });

  // Calculate statistics
  const validValues = rows.filter(r => r.value !== null).map(r => r.value);
  const avg = validValues.length > 0 ? validValues.reduce((s, v) => s + v, 0) / validValues.length : null;
  const maxVal = validValues.length > 0 ? Math.max(...validValues) : null;
  const minVal = validValues.length > 0 ? Math.min(...validValues) : null;

  // Update stat cards
  if (el(opts.statIds.avg)) {
    el(opts.statIds.avg).textContent = avg !== null ? opts.formatValue(avg) : "—";
  }
  if (el(opts.statIds.max)) {
    el(opts.statIds.max).textContent = maxVal !== null ? opts.formatValue(maxVal) : "—";
  }
  if (el(opts.statIds.min)) {
    el(opts.statIds.min).textContent = minVal !== null ? opts.formatValue(minVal) : "—";
  }
  if (el(opts.statIds.extra) && opts.formatExtra) {
    el(opts.statIds.extra).textContent = opts.formatExtra(rows, validValues, avg);
  }

  // Sort rows
  const state = sortState[opts.metric];
  const sorted = [...rows].sort((a, b) => {
    let va, vb;
    switch (state.column) {
      case "name": va = a.shortName; vb = b.shortName; break;
      case "domain": va = a.domain; vb = b.domain; break;
      case "value":
      case "bar":
        va = a.value !== null ? a.value : -Infinity;
        vb = b.value !== null ? b.value : -Infinity;
        break;
      default: va = a.value; vb = b.value;
    }
    let cmp = 0;
    if (typeof va === "string") cmp = va.localeCompare(vb);
    else cmp = (va > vb) ? 1 : (va < vb) ? -1 : 0;
    return state.direction === "asc" ? cmp : -cmp;
  });

  // Calculate bar scale — use max of all values for 100% width
  const barMax = maxVal || 1;

  // Render rows
  if (sorted.length === 0 || validValues.length === 0) {
    tbody.innerHTML = `<tr><td colspan="6" class="empty-state">No data available yet</td></tr>`;
    return;
  }

  tbody.innerHTML = sorted.map(r => {
    const valStr = r.value !== null ? opts.formatValue(r.value) : "—";
    const statusLabel = getStatusLabel(r.status);

    // Deviation from average
    let devHtml = '<span class="deviation neutral">—</span>';
    if (r.value !== null && avg !== null && avg !== 0) {
      const devPct = ((r.value - avg) / avg) * 100;
      const sign = devPct >= 0 ? "+" : "";
      let devClass = "neutral";
      if (opts.higherIsBetter) {
        devClass = devPct >= 1 ? "positive" : devPct <= -3 ? "negative" : "neutral";
      } else {
        // For temp: lower is better
        devClass = devPct <= -1 ? "positive" : devPct >= 3 ? "negative" : "neutral";
      }
      devHtml = `<span class="deviation ${devClass}">${sign}${devPct.toFixed(1)}%</span>`;
    }

    // Distribution bar
    const barPct = r.value !== null ? Math.max(0, Math.min(100, (r.value / barMax) * 100)) : 0;
    const avgPct = avg !== null ? Math.max(0, Math.min(100, (avg / barMax) * 100)) : 0;

    return `
      <tr>
        <td><strong>${r.shortName}</strong></td>
        <td><span class="domain-badge ${r.domain}">${r.domain}</span></td>
        <td class="value-cell">${valStr}</td>
        <td>${statusLabel}</td>
        <td>${devHtml}</td>
        <td>
          <div class="dist-bar-container">
            <div class="dist-bar ${r.status}" style="width:${barPct}%"></div>
            <div class="dist-avg-marker" style="left:${avgPct}%" title="Plant Avg: ${avg !== null ? opts.formatValue(avg) : '—'}"></div>
          </div>
        </td>
      </tr>
    `;
  }).join("");
}

function getStatusLabel(status) {
  const labels = {
    green:  "OK",
    yellow: "Warning",
    red:    "Critical",
    grey:   "No Data",
  };
  return `<span class="status-pill ${status}"><span class="pill-dot"></span>${labels[status] || status}</span>`;
}

// ─── PR Detail ────────────────────────────────────────────────────────────

function updatePRDetail(data) {
  renderDetailTable({
    metric: "pr",
    valueKey: "pr_v",
    statusKey: "pr",
    unit: "%",
    tbodyId: "pr-tbody",
    statIds: { avg: "pr-avg", max: "pr-max", min: "pr-min", extra: "pr-ok-count" },
    higherIsBetter: true,
    formatValue: (v) => `${v.toFixed(1)}%`,
    formatExtra: (rows, vals) => {
      const okCount = vals.filter(v => v >= 85).length;
      return `${okCount} / ${vals.length}`;
    },
  }, data);
}

// ─── Temperature Detail ──────────────────────────────────────────────────

function updateTempDetail(data) {
  renderDetailTable({
    metric: "temp",
    valueKey: "temp_v",
    statusKey: "temp",
    unit: "°C",
    tbodyId: "temp-tbody",
    statIds: { avg: "temp-avg", max: "temp-max", min: "temp-min", extra: "temp-ok-count" },
    higherIsBetter: false,
    formatValue: (v) => `${v.toFixed(1)}°C`,
    formatExtra: (rows, vals) => {
      const okCount = vals.filter(v => v <= 40).length;
      return `${okCount} / ${vals.length}`;
    },
  }, data);
}

// ─── DC Current Detail ────────────────────────────────────────────────────

function updateDCDetail(data) {
  const tbody = document.getElementById("dc-tbody");
  if (!tbody || !data || !data.inverter_health) return;

  const health = data.inverter_health;
  const invIds = Object.keys(health).sort();
  
  const rows = invIds.map(id => {
    const h = health[id] || {};
    const rawVal = h.dc_v;
    const value = (rawVal !== null && rawVal !== undefined && !isNaN(rawVal)) ? Number(rawVal) : null;
    const status = h.dc_current || "grey";
    const domain = h.domain || id.split("-")[0].replace("INV ", "");
    const shortName = id.replace("INV ", "");

    return {
      id,
      name: id,
      shortName,
      domain,
      value,
      status,
      mppt_data: h.mppt_data || []
    };
  });

  // Stats - only consider valid numeric values
  const validValues = rows.filter(r => r.value !== null).map(r => r.value);
  const avg = validValues.length > 0 ? validValues.reduce((a, b) => a + b, 0) / validValues.length : null;
  const maxVal = validValues.length > 0 ? Math.max(...validValues) : null;
  const minVal = validValues.length > 0 ? Math.min(...validValues) : null;
  
  if (el("dc-avg")) el("dc-avg").textContent = avg !== null ? `${avg.toFixed(2)} A` : "—";
  if (el("dc-max")) el("dc-max").textContent = maxVal !== null ? `${maxVal.toFixed(2)} A` : "—";
  if (el("dc-min")) el("dc-min").textContent = minVal !== null ? `${minVal.toFixed(2)} A` : "—";
  if (el("dc-ok-count")) {
    const okCount = rows.filter(r => r.status === "green").length;
    el("dc-ok-count").textContent = `${okCount} / ${rows.length}`;
  }

  // Sorting
  const state = (typeof sortState !== "undefined" && sortState.dc) ? sortState.dc : { column: "value", direction: "desc" };
  const sorted = [...rows].sort((a, b) => {
    let va, vb;
    switch (state.column) {
      case "name": va = a.shortName; vb = b.shortName; break;
      case "domain": va = a.domain; vb = b.domain; break;
      case "value":
        va = a.value !== null ? a.value : -Infinity;
        vb = b.value !== null ? b.value : -Infinity;
        break;
      default: va = a.value !== null ? a.value : -Infinity; vb = b.value !== null ? b.value : -Infinity;
    }
    let cmp = 0;
    if (typeof va === "string") cmp = va.localeCompare(vb);
    else cmp = (va > vb) ? 1 : (va < vb) ? -1 : 0;
    return state.direction === "asc" ? cmp : -cmp;
  });

  if (sorted.length === 0) {
    tbody.innerHTML = '<tr><td colspan="6" class="empty-state">No DC Current data available</td></tr>';
    return;
  }

  tbody.innerHTML = sorted.map(r => {
    const valStr = r.value !== null ? `${r.value.toFixed(2)} A` : "—";
    const statusLabel = getStatusLabel(r.status);

    // Deviation
    let devHtml = '<span class="deviation neutral">—</span>';
    if (r.value !== null && avg !== null && avg !== 0) {
      const devPct = ((r.value - avg) / avg) * 100;
      const sign = devPct >= 0 ? "+" : "";
      const devClass = devPct >= 1 ? "positive" : devPct <= -5 ? "negative" : "neutral";
      devHtml = `<span class="deviation ${devClass}">${sign}${devPct.toFixed(1)}%</span>`;
    }

    // MPPT Grid
    let mpptGridHtml = '<div class="mppt-grid">';
    if (r.mppt_data && r.mppt_data.length > 0) {
        mpptGridHtml += r.mppt_data.map(m => {
            let mColor = "grey";
            if (m.v !== null && m.v !== undefined && m.exp !== null && m.exp !== undefined && m.exp > 0.5) {
                const ratio = m.v / m.exp;
                if (ratio < 0.2) mColor = "red";
                else if (ratio < 0.7) mColor = "yellow";
                else mColor = "green";
            } else if (m.strings === 0) {
                mColor = "empty";
            }
            const valFormatted = (m.v !== null && m.v !== undefined && !isNaN(m.v)) ? Number(m.v).toFixed(1) : '—';
            const expFormatted = (m.exp !== null && m.exp !== undefined && !isNaN(m.exp)) ? Number(m.exp).toFixed(1) : '—';
            const title = `MPPT ${m.mppt} (${m.strings} strings): ${valFormatted}A (Exp: ${expFormatted}A)`;
            return `<div class="mppt-dot ${mColor} strings-${m.strings}" title="${title}"></div>`;
        }).join("");
    } else {
        mpptGridHtml += '<span class="empty-state">No MPPT data</span>';
    }
    mpptGridHtml += '</div>';

    return `
      <tr>
        <td><strong>${r.shortName}</strong></td>
        <td><span class="domain-badge ${r.domain}">${r.domain}</span></td>
        <td class="value-cell">${valStr}</td>
        <td>${statusLabel}</td>
        <td>${devHtml}</td>
        <td>${mpptGridHtml}</td>
      </tr>
    `;
  }).join("");
}

// ─── AC Power Detail ──────────────────────────────────────────────────────

function updateACDetail(data) {
  renderDetailTable({
    metric: "ac",
    valueKey: "ac_v",
    statusKey: "ac_power",
    unit: "W",
    tbodyId: "ac-tbody",
    statIds: { avg: "ac-avg", max: "ac-max", min: "ac-min", extra: "ac-total" },
    higherIsBetter: true,
    formatValue: (v) => v >= 1000 ? `${(v/1000).toFixed(1)} kW` : `${Math.round(v)} W`,
    formatExtra: (rows, vals) => {
      const total = vals.reduce((s, v) => s + v, 0);
      return total >= 1000000 ? `${(total/1000000).toFixed(2)} MW` : total >= 1000 ? `${(total/1000).toFixed(0)} kW` : `${Math.round(total)} W`;
    },
  }, data);
}

// ─── Sensors Detail ────────────────────────────────────────────────────────
function updateSensorsTab(data) {
    const sData = data.sensor_data || {};
    const container = el("sensor-grid-container");
    if (!container) return;

    if (Object.keys(sData).length === 0) {
        container.innerHTML = '<div class="empty-state">No sensor data available in this cycle.</div>';
        return;
    }

    container.innerHTML = "";
    
    // Macro stats for sensor tab
    const macroStats = el("sensor-macro-stats");
    if (macroStats) {
        let poaTotal = 0, poaCount = 0;
        Object.entries(sData).forEach(([k, v]) => {
            if (k.toUpperCase().includes("POA") && typeof v === 'number') { 
                poaTotal += v; poaCount++; 
            }
        });
        const avgPoa = poaCount > 0 ? (poaTotal / poaCount).toFixed(1) : "—";
        macroStats.innerHTML = `
            <div class="stat-card">
              <div class="stat-value">${avgPoa}</div>
              <div class="stat-label">Avg Plant POA (W/m²)</div>
            </div>
        `;
    }

    // Find the site-wide last acquisition index (the last point where ANY sensor has data)
    const history = data.sensor_history || {};
    const oraList = history.Ora || [];
    let lastAcqIdx = -1;
    
    Object.entries(history).forEach(([k, series]) => {
        if (k === "Ora" || k === "Timestamp Fetch") return;
        if (!Array.isArray(series)) return;
        for (let i = series.length - 1; i > lastAcqIdx; i--) {
            if (series[i] !== 0 && series[i] !== null) {
                lastAcqIdx = i;
                break;
            }
        }
    });

    Object.entries(sData).forEach(([key, val]) => {
        const keyUpper = key.toUpperCase();
        if (keyUpper === "TIMESTAMP FETCH" || keyUpper === "ORA") return;
        
        const box = document.createElement("div");
        let type = "other";
        let icon = "📊";
        let unit = "—";
        let label = key;

        if (keyUpper.includes("IRRAGGIAMENTO") || keyUpper.includes("POA") || keyUpper.includes("GHI")) {
            unit = "W/m²";
            type = keyUpper.includes("GHI") ? "ghi" : "poa";
            icon = keyUpper.includes("GHI") ? "🌍" : "☀️";
            label = keyUpper.includes("GHI") ? "Global Horiz. Irrad." : "Plane of Array Irradiance";
        } else if (keyUpper.includes("TEMP") || keyUpper.includes("°C") || (key.includes("JB") && (key.includes("IT") || key.includes("AL")))) {
            type = "temp"; 
            icon = "🌡️"; 
            unit = "°C"; 
            label = "Ambient/Module Temperature";
        }
        
        if (key.includes("-DOWN")) label = "Module Temp (Lower)";
        if (key.includes("-UP")) label = "Module Temp (Upper)";
        if (key.includes("AL-") && !keyUpper.includes("IRRAGGIAMENTO")) { 
            type = "al"; icon = "📏"; unit = "°C"; label = "Irradiance Sensor Temp"; 
        }

        box.className = `sensor-box ${type}`;
        const chartId = `sensor-chart-${key.replace(/[^a-z0-9]/gi, '_')}`;
        
        box.innerHTML = `
            <div class="sensor-header">
                <span class="sensor-id">${key}</span>
                <span class="sensor-type-icon">${icon}</span>
            </div>
            <div class="sensor-val-row">
                <span class="sensor-val">${typeof val === 'number' ? val.toFixed(1) : val}</span>
                <span class="sensor-unit">${unit}</span>
            </div>
            <div class="sensor-label">${label}</div>
            <div id="${chartId}" class="sensor-sparkline-container"></div>
        `;
        container.appendChild(box);

        // Render the sparkline if we have history
        if (history[key] && history[key].length > 1) {
            // Process series: cut off precisely at the last site-wide acquisition point
            const processedSeries = history[key].map((v, idx) => (idx > lastAcqIdx) ? null : v);

            setTimeout(() => {
                renderSensorSparkline(chartId, key, processedSeries, type);
            }, 0);
        }
    });
}

/**
 * Render a subtle background sparkline for a sensor box.
 */
function renderSensorSparkline(chartId, name, seriesData, type) {
    const container = document.getElementById(chartId);
    if (!container) return;

    let color = '#3b82f6'; // default blue
    if (type === 'poa') color = '#f59e0b'; // yellow/orange for sun
    if (type === 'ghi') color = '#60a5fa'; // bright blue for sky
    if (type === 'temp') color = '#f97316'; // orange/red for heat
    if (type === 'al') color = '#8b5cf6'; // purple for specific electronics
    
    const options = {
        series: [{
            name: name,
            data: seriesData
        }],
        chart: {
            type: 'area',
            height: 60,
            width: 140,
            sparkline: { enabled: true },
            animations: { enabled: true, easing: 'easeinout', speed: 1000 },
            toolbar: { show: false }
        },
        stroke: {
            curve: 'smooth',
            width: 1.8,
            colors: [color],
            lineCap: 'round'
        },
        fill: {
            type: 'gradient',
            gradient: {
                shadeIntensity: 1,
                opacityFrom: 0.15,
                opacityTo: 0.0,
                stops: [0, 90, 100]
            }
        },
        colors: [color],
        tooltip: {
            enabled: false // Disabled for pure background aesthetics
        },
        grid: {
            padding: {
                left: 0,
                right: 0,
                top: 0,
                bottom: 0
            }
        }
    };

    const chart = new ApexCharts(container, options);
    chart.render();
}



// ═══════════════════════════════════════════════════════════
// TAB NAVIGATION
// ═══════════════════════════════════════════════════════════

function initTabs() {
  const tabBtns = document.querySelectorAll(".tab-btn");
  const tabContents = document.querySelectorAll(".tab-content");

  tabBtns.forEach(btn => {
    btn.addEventListener("click", () => {
      const targetId = btn.dataset.tab;

      // Deactivate all
      tabBtns.forEach(b => b.classList.remove("active"));
      tabContents.forEach(c => c.classList.remove("active"));

      // Activate target
      btn.classList.add("active");
      const target = document.getElementById(targetId);
      if (target) target.classList.add("active");

      // Re-render detail tab with cached data if switching to it
      if (lastData && targetId !== "tab-overview") {
        renderActiveDetailTab();
      }

      // Initialize tracker chart and refresh heartbeat when entering the Campo Tracker tab
      if (targetId === "tab-trackers") {
        initTrackerChart();
        fetchLinkStatus();
        if (lastTrackerData) updateTrackerSyncAndHeartbeat(lastTrackerData);
      }

      // Map tab: re-fit SVG now it has size (eager init runs while hidden)
      if (targetId === "tab-plant-map" && window.__plantMapSurveyed) {
        try { window.__plantMapSurveyed.measure(); window.__plantMapSurveyed.fitAll(); } catch (e) {}
      }
    });
  });
}

function renderActiveDetailTab() {
  if (!lastData) return;
  const activeTab = document.querySelector(".tab-content.active");
  if (!activeTab) return;
  const id = activeTab.id;

  if (id === "tab-pr")     updatePRDetail(lastData);
  if (id === "tab-temp")   updateTempDetail(lastData);
  if (id === "tab-dc")     updateDCDetail(lastData);
  if (id === "tab-ac")     updateACDetail(lastData);
  if (id === "tab-sensors") updateSensorsTab(lastData);
  if (id === "tab-logger") updateDataQuality(lastData);
}


// ─── Sort click handler for detail tables ──────────────────────────────────

function initSortableHeaders() {
  document.querySelectorAll(".detail-table th.sortable").forEach(th => {
    th.addEventListener("click", () => {
      const table = th.closest("table");
      const tableId = table.id; // e.g. "pr-table"
      const metric = tableId.replace("-table", ""); // e.g. "pr"
      const col = th.dataset.sort;

      const state = sortState[metric];
      if (!state) return;

      // Toggle direction or change column
      if (state.column === col) {
        state.direction = state.direction === "asc" ? "desc" : "asc";
      } else {
        state.column = col;
        state.direction = "desc";
      }

      // Update header classes
      table.querySelectorAll("th.sortable").forEach(h => {
        h.classList.remove("sort-asc", "sort-desc");
      });
      th.classList.add(state.direction === "asc" ? "sort-asc" : "sort-desc");

      // Re-render
      renderActiveDetailTab();
    });
  });
}


// ─── Data Quality / Logger Tab ────────────────────────────────────────────────

const DQ_METRICS = [
  { id: "pr",   label: "Performance Ratio", shortLabel: "PR",   icon: "⚡", valueKey: "pr_v"   },
  { id: "temp", label: "Temperatura",        shortLabel: "Temp", icon: "🌡️", valueKey: "temp_v" },
  { id: "dc",   label: "Corrente DC",        shortLabel: "DC",  icon: "🔌", valueKey: "dc_v"   },
  { id: "ac",   label: "Potenza AC",         shortLabel: "AC",  icon: "⚙️", valueKey: "ac_v"   },
  { id: "iso",  label: "Isolamento",         shortLabel: "ISO", icon: "🛡️", valueKey: "iso_v"  },
  { id: "irr",  label: "Irraggiamento",      shortLabel: "IRR", icon: "☀️", valueKey: "irr_v"  },
  { id: "act",  label: "Potenza Attiva",     shortLabel: "ACT", icon: "📊", valueKey: "act_v"  },
];

const DQ_FILE_LABELS = {
  PR:                   { label: "PR Inverter",             icon: "⚡" },
  Potenza_AC:           { label: "Potenza AC",              icon: "⚙️" },
  Corrente_DC:          { label: "Corrente DC",             icon: "🔌" },
  Resistenza_Isolamento:{ label: "Resistenza Isolamento",   icon: "🛡️" },
  Temperatura:          { label: "Temperatura",             icon: "🌡️" },
  Irraggiamento:        { label: "Irraggiamento",           icon: "☀️" },
  Potenza_Attiva:       { label: "Potenza Attiva (Grid)",   icon: "🔌" },
};

/**
 * Classify every inverter×metric cell into one of four states:
 *   "ok"      - value is a valid number (data present)
 *   "missing" - value is null/undefined during expected operational period
 *   "night"   - AC is 0 or null but the plant is not generating (off-hours)
 *   "na"      - inverter not in health map at all
 */
function buildDataCoverage(data) {
  const health = data.inverter_health || {};
  const macro  = data.macro_health   || {};

  // Plant is "active" if any inverter has AC power > 0
  const plantActive = Object.values(health).some(h => (h.ac_v || 0) > 0);

  return DQ_METRICS.map(m => {
    const perInverter = INVERTER_NAMES.map(name => {
      const h = health[name];
      if (!h) return { name, state: "na" };

      const val = h[m.valueKey];
      const hasValue = val !== null && val !== undefined && !isNaN(Number(val));

      if (hasValue) return { name, state: "ok", value: Number(val) };

      // AC at night: missing data vs genuinely off
      if (m.id === "ac" && !plantActive) return { name, state: "night" };

      return { name, state: "missing" };
    });

    const ok      = perInverter.filter(r => r.state === "ok");
    const missing = perInverter.filter(r => r.state === "missing");
    const night   = perInverter.filter(r => r.state === "night");

    return { ...m, perInverter, ok, missing, night, total: INVERTER_NAMES.length };
  });
}

function updateDataQuality(data) {
  if (!data) return;

  const coverage = buildDataCoverage(data);
  const macro    = data.macro_health || {};
  const fs       = data.file_status  || {};

  // ── Updated-at badge ──────────────────────────────────────────────────────
  const updatedAt = el("dq-updated-at");
  if (updatedAt) {
    const sync = macro.last_sync ? macro.last_sync.substring(11, 16) : "—";
    updatedAt.textContent = `Aggiornato: ${sync}`;
  }

  // ── Summary cards (one per metric) ────────────────────────────────────────
  const summaryGrid = el("dq-summary-grid");
  if (summaryGrid) {
    summaryGrid.innerHTML = coverage.map(m => {
      const pct     = m.total > 0 ? Math.round((m.ok.length / m.total) * 100) : 0;
      const hasMiss = m.missing.length > 0;
      const cardCls = hasMiss ? "dq-metric-card dq-card-warn" : "dq-metric-card dq-card-ok";
      const badge   = hasMiss
        ? `<span class="dq-badge dq-badge-warn">${m.missing.length} mancanti</span>`
        : `<span class="dq-badge dq-badge-ok">Completo</span>`;
      const barFill  = hasMiss ? "dq-bar-warn" : "dq-bar-ok";
      return `
        <div class="${cardCls}">
          <div class="dq-card-top">
            <span class="dq-card-icon">${m.icon}</span>
            <span class="dq-card-label">${m.label}</span>
            ${badge}
          </div>
          <div class="dq-card-counts">${m.ok.length} / ${m.total} inverter</div>
          <div class="dq-bar-track">
            <div class="dq-bar-fill ${barFill}" style="width:${pct}%"></div>
          </div>
        </div>`;
    }).join("");
  }

  // ── Extraction file status ─────────────────────────────────────────────────
  const extGrid = el("dq-extraction-grid");
  if (extGrid) {
    const now = Date.now();
    extGrid.innerHTML = Object.entries(DQ_FILE_LABELS).map(([key, meta]) => {
      const info   = fs[key] || {};
      const status = info.status || "pending";
      const ts     = info.timestamp || null;
      let ageStr   = "—";
      if (ts) {
        const ageMin = Math.round((now - new Date(ts).getTime()) / 60000);
        ageStr = ageMin < 60 ? `${ageMin}m fa` : `${Math.floor(ageMin / 60)}h ${ageMin % 60}m fa`;
      }
      const cls = status === "success" ? "dq-ext-ok"
                : status === "failed"  ? "dq-ext-fail"
                : status === "empty"   ? "dq-ext-empty"
                :                        "dq-ext-pending";
      const dot = status === "success" ? "🟢" : status === "failed" ? "🔴" : status === "empty" ? "🟡" : "⚪";
      return `
        <div class="dq-ext-card ${cls}">
          <div class="dq-ext-icon">${meta.icon}</div>
          <div class="dq-ext-body">
            <div class="dq-ext-name">${meta.label}</div>
            <div class="dq-ext-status">${dot} ${status}</div>
          </div>
          <div class="dq-ext-age">${ageStr}</div>
        </div>`;
    }).join("");
  }

  // ── Coverage matrix ────────────────────────────────────────────────────────
  const matrixBody = el("dq-matrix-body");
  if (matrixBody) {
    // Build a lookup: metricId → { invName → state }
    const stateMap = {};
    coverage.forEach(m => {
      stateMap[m.id] = {};
      m.perInverter.forEach(r => { stateMap[m.id][r.name] = r.state; });
    });

    let html = "";
    let lastGroup = null;
    INVERTER_NAMES.forEach(name => {
      const group = name.replace("INV ", "").substring(0, 3); // "TX1", "TX2", "TX3"
      if (group !== lastGroup) {
        lastGroup = group;
        html += `<tr class="dq-group-sep"><td colspan="8">${group}</td></tr>`;
      }
      const short = name.replace("INV ", "");
      const cells = DQ_METRICS.map(m => {
        const state = stateMap[m.id]?.[name] || "na";
        const cls   = `dq-cell dq-cell-${state}`;
        const tip   = state === "ok"      ? `${m.shortLabel}: dato presente`
                    : state === "missing" ? `${m.shortLabel}: DATO MANCANTE`
                    : state === "night"   ? `${m.shortLabel}: fuori orario`
                    :                       `${m.shortLabel}: nessun dato`;
        return `<td><span class="${cls}" title="${tip}"></span></td>`;
      }).join("");
      // Highlight rows with any missing cell
      const hasMissing = DQ_METRICS.some(m => stateMap[m.id]?.[name] === "missing");
      const rowCls = hasMissing ? "dq-row-warn" : "";
      html += `<tr class="${rowCls}"><td class="dq-inv-name">${short}</td>${cells}</tr>`;
    });
    matrixBody.innerHTML = html;
  }

  // ── Missing detail (per metric, only those with missing data) ─────────────
  const missingDetail = el("dq-missing-detail");
  if (missingDetail) {
    const withMissing = coverage.filter(m => m.missing.length > 0);
    if (withMissing.length === 0) {
      missingDetail.innerHTML = `<div class="dq-all-ok">✅ Tutti i dati presenti per tutti gli inverter nell'ultimo ciclo.</div>`;
    } else {
      missingDetail.innerHTML = withMissing.map(m => {
        const chips = m.missing.map(r =>
          `<span class="dq-inv-chip">${r.name.replace("INV ", "")}</span>`
        ).join("");
        return `
          <div class="dq-missing-block">
            <div class="dq-missing-header">
              ${m.icon} <strong>${m.label}</strong>
              <span class="dq-missing-count">${m.missing.length} inverter senza dato</span>
            </div>
            <div class="dq-inv-chips">${chips}</div>
          </div>`;
      }).join("");
    }
  }
}

// ─── WebSocket and Config ───────────────────────────────────────────────────

function connectWebSocket() {
  const protocol = window.location.protocol === 'https:' ? 'wss:' : 'ws:';
  const wsUrl = `${protocol}//${window.location.host}/ws`;
  
  socket = new WebSocket(wsUrl);
  
  socket.onopen = () => {
    const statusEl = el("global-last-update") || el("last-updated");
    if (statusEl) {
        statusEl.textContent = `Connected`;
        statusEl.style.color = "var(--green)";
        statusEl.style.opacity = "1";
    }
    reconnectInterval = 2000;
  };
  
  socket.onmessage = (event) => {
    try {
      const msg = JSON.parse(event.data);
      if (msg.type === "data_update") {
        const payload = msg;
        if (payload.data) {
          lastData = payload.data;
          updateDashboard(payload.data);
          
          // Update Link Status UI from nested data
          if (payload.data.link_status) {
            if (payload.data.link_status.last_heartbeat) {
              lastHeartbeatTimestamp = payload.data.link_status.last_heartbeat;
            }
            updateLinkStatusUI(payload.data.link_status);
          }
        }
        
        if (payload.trackers) {
          lastTrackerData = payload.trackers;
          updateTrackers(payload.trackers);
          if (lastData) updateIngestion(lastData);
          if (payload.timestamp) {
            updateTrackerChartRealtime(payload.trackers, payload.timestamp);
          }
        }

        // Global Last Update
        const lastUpdEl = el("global-last-update") || el("last-updated");
        if (lastUpdEl) {
          lastUpdEl.textContent = now();
        }
        
        // Update whichever detail tab is active
        renderActiveDetailTab();
        
      } else if (msg.type === "config_update") {
        applyConfig(msg.data);
      } else if (msg.type === "extraction_status") {
        updateExtractionUI(msg.is_extracting);
        if (msg.vcom_status) {
          updateVcomStatusUI(msg.vcom_status);
        }
      } else if (msg.type === "data_refresh" || msg.type === "page_reload") {
        console.log("[DASHBOARD] Extraction completed — performing in-place data refresh.");
        if (window.__plantMapSurveyed && typeof window.__plantMapSurveyed.refresh === "function") {
          try { window.__plantMapSurveyed.refresh(); } catch (e) { console.warn("Map refresh error:", e); }
        }
        if (typeof loadTrackerHistory === "function") {
          try { loadTrackerHistory(); } catch (e) {}
        }
        if (typeof loadAnalyticsConfig === "function") {
          try { loadAnalyticsConfig(); } catch (e) {}
        }
        renderActiveDetailTab();
      }
    } catch (err) {
      console.warn("WS message parse error:", err);
    }
  };
  
  socket.onclose = () => {
    const statusEl = el("global-last-update");
    if (statusEl) {
      statusEl.textContent = `Offline: Reconnecting...`;
      statusEl.style.color = "var(--yellow)";
      statusEl.style.opacity = "0.7";
    }
    setTimeout(connectWebSocket, reconnectInterval);
    reconnectInterval = Math.min(reconnectInterval * 1.5, 30000);
  };
}

function applyConfig(config) {
  currentConfig = config;
  if (!config) return;

  // Apply colors to CSS variables
  if (config.colors) {
    const root = document.documentElement;
    if (config.colors.green) root.style.setProperty('--green', config.colors.green);
    if (config.colors.yellow) root.style.setProperty('--yellow', config.colors.yellow);
    if (config.colors.red) root.style.setProperty('--red', config.colors.red);
    if (config.colors.grey) root.style.setProperty('--grey', config.colors.grey);
  }

  // Populate Settings form
  if (config.thresholds) {
    const t = config.thresholds;
    if (t.pr) {
      if (el("cfg-pr-green")) el("cfg-pr-green").value = t.pr.green;
      if (el("cfg-pr-yellow")) el("cfg-pr-yellow").value = t.pr.yellow;
    }
    if (t.temp) {
      if (el("cfg-temp-yellow")) el("cfg-temp-yellow").value = t.temp.yellow;
      if (el("cfg-temp-red")) el("cfg-temp-red").value = t.temp.red;
    }
    if (t.ac) {
      if (el("cfg-ac-green")) el("cfg-ac-green").value = t.ac.green;
      if (el("cfg-ac-yellow")) el("cfg-ac-yellow").value = t.ac.yellow;
    }
    if (t.dc) {
      if (el("cfg-dcm-green")) el("cfg-dcm-green").value = t.dc.morning_green;
      if (el("cfg-dcm-yellow")) el("cfg-dcm-yellow").value = t.dc.morning_yellow;
      if (el("cfg-dca-green")) el("cfg-dca-green").value = t.dc.afternoon_green;
      if (el("cfg-dca-yellow")) el("cfg-dca-yellow").value = t.dc.afternoon_yellow;
    }
    if (el("cfg-min-downtime") && t.min_downtime_minutes !== undefined) {
      el("cfg-min-downtime").value = t.min_downtime_minutes;
    }
    if (el("cfg-tracker-deviation") && t.tracker_deviation !== undefined) {
      el("cfg-tracker-deviation").value = t.tracker_deviation;
    }
    if (el("cfg-ac-drop-pct")) {
      el("cfg-ac-drop-pct").value = t.ac_drop_below_pct !== undefined ? t.ac_drop_below_pct : 45;
    }
    if (el("cfg-ac-crit-passes")) {
      el("cfg-ac-crit-passes").value = t.ac_crit_passes !== undefined ? t.ac_crit_passes : 2;
    }
    updateAcAlertHint();
  }

  // Alert Preferences
  if (config.alert_preferences) {
    const ap = config.alert_preferences;
    if (el("pref-comm-db")) el("pref-comm-db").checked = !!ap.comm_lost?.dashboard;
    if (el("pref-comm-tg")) el("pref-comm-tg").checked = !!ap.comm_lost?.telegram;
    
    if (el("pref-site-db")) el("pref-site-db").checked = !!ap.plant_drop?.dashboard;
    if (el("pref-site-tg")) el("pref-site-tg").checked = !!ap.plant_drop?.telegram;

    if (el("pref-trip-db")) el("pref-trip-db").checked = !!ap.inverter_trip?.dashboard;
    if (el("pref-trip-tg")) el("pref-trip-tg").checked = !!ap.inverter_trip?.telegram;
    
    if (el("pref-ac-db")) el("pref-ac-db").checked = !!ap.ac_drop?.dashboard;
    if (el("pref-ac-tg")) el("pref-ac-tg").checked = !!ap.ac_drop?.telegram;

    if (el("pref-pr-low-db")) el("pref-pr-low-db").checked = !!ap.low_pr?.dashboard;
    if (el("pref-pr-low-tg")) el("pref-pr-low-tg").checked = !!ap.low_pr?.telegram;
    if (el("pref-pr-crit-db")) el("pref-pr-crit-db").checked = !!ap.crit_pr?.dashboard;
    if (el("pref-pr-crit-tg")) el("pref-pr-crit-tg").checked = !!ap.crit_pr?.telegram;
    
    if (el("pref-temp-warn-db")) el("pref-temp-warn-db").checked = !!ap.high_temp?.dashboard;
    if (el("pref-temp-warn-tg")) el("pref-temp-warn-tg").checked = !!ap.high_temp?.telegram;
    if (el("pref-temp-crit-db")) el("pref-temp-crit-db").checked = !!ap.crit_temp?.dashboard;
    if (el("pref-temp-crit-tg")) el("pref-temp-crit-tg").checked = !!ap.crit_temp?.telegram;
    
    if (el("pref-dc-warn-db")) el("pref-dc-warn-db").checked = !!ap.dc_warning?.dashboard;
    if (el("pref-dc-warn-tg")) el("pref-dc-warn-tg").checked = !!ap.dc_warning?.telegram;
    if (el("pref-dc-crit-db")) el("pref-dc-crit-db").checked = !!ap.dc_critical?.dashboard;
    if (el("pref-dc-crit-tg")) el("pref-dc-crit-tg").checked = !!ap.dc_critical?.telegram;

    if (el("pref-iso-db")) el("pref-iso-db").checked = !!ap.iso_fault?.dashboard;
    if (el("pref-iso-tg")) el("pref-iso-tg").checked = !!ap.iso_fault?.telegram;
    if (el("pref-grid-db")) el("pref-grid-db").checked = !!ap.grid_limit_change?.dashboard;
    if (el("pref-grid-tg")) el("pref-grid-tg").checked = !!ap.grid_limit_change?.telegram;

    if (el("pref-tracker-db")) el("pref-tracker-db").checked = !!ap.tracker_comm?.dashboard;
    if (el("pref-tracker-tg")) el("pref-tracker-tg").checked = !!ap.tracker_comm?.telegram;
    if (el("pref-tracker-dev-db")) el("pref-tracker-dev-db").checked = !!ap.tracker_deviation?.dashboard;
    if (el("pref-tracker-dev-tg")) el("pref-tracker-dev-tg").checked = !!ap.tracker_deviation?.telegram;
    if (el("pref-mqtt-db")) el("pref-mqtt-db").checked = !!ap.mqtt_pulse?.dashboard;
    if (el("pref-mqtt-tg")) el("pref-mqtt-tg").checked = !!ap.mqtt_pulse?.telegram;

    if (el("pref-recovery-tg")) el("pref-recovery-tg").checked = !!ap.recovery?.telegram;
  }

  if (config.collection_interval !== undefined && el("cfg-collection-interval")) {
    el("cfg-collection-interval").value = config.collection_interval;
  }
  
  // Telegram status
  if (config.telegram) {
    const tg = config.telegram;
    if (el("cfg-tg-enabled")) el("cfg-tg-enabled").checked = !!tg.enabled;
    if (el("cfg-tg-token")) el("cfg-tg-token").value = tg.bot_token || "";
    if (el("cfg-tg-chat")) el("cfg-tg-chat").value = tg.chat_id || "";
    if (el("cfg-tg-personal")) el("cfg-tg-personal").value = tg.personal_id || "";
  }

  if (config.colors) {
    const c = config.colors;
    if (el("cfg-color-green")) el("cfg-color-green").value = c.green;
    if (el("cfg-color-yellow")) el("cfg-color-yellow").value = c.yellow;
    if (el("cfg-color-red")) el("cfg-color-red").value = c.red;
    if (el("cfg-color-grey")) el("cfg-color-grey").value = c.grey;
  }
}

function updateAcAlertHint() {
  const hintEl = el("cfg-ac-drop-hint");
  if (!hintEl) return;
  const rawDrop = parseFloat(el("cfg-ac-drop-pct")?.value);
  const drop = Number.isFinite(rawDrop) ? Math.min(94, Math.max(5, rawDrop)) : 45;
  const rawPasses = parseInt(el("cfg-ac-crit-passes")?.value, 10);
  const passes = Number.isFinite(rawPasses) ? Math.min(10, Math.max(1, rawPasses)) : 2;
  const remainPct = Math.round((100 - drop) * 10) / 10;
  hintEl.textContent = `Allarme critico Telegram se Potenza AC > ${drop}% sotto la mediana (< ${remainPct}% della mediana) per ${passes} ${passes === 1 ? "passaggio" : "passaggi consecutivi"}.`;
}

async function handleSaveSettings() {
  const btn = el("save-settings-btn");
  if (!btn || btn.classList.contains("loading")) return;
  
  btn.classList.add("loading");
  btn.textContent = "SALVATAGGIO...";

  try {
    const val = (id) => el(id) ? el(id).value : null;
    const num = (id, def) => el(id) ? (parseFloat(el(id).value) || def) : def;

    const newConfig = {
      thresholds: {
        pr: {
          green: num("cfg-pr-green", 85.0),
          yellow: num("cfg-pr-yellow", 75.0)
        },
        temp: {
          yellow: num("cfg-temp-yellow", 40.0),
          red: num("cfg-temp-red", 45.0)
        },
        ac: {
          green: num("cfg-ac-green", 5000),
          yellow: num("cfg-ac-yellow", 1000)
        },
        dc: {
          morning_green: num("cfg-dcm-green", 10.0),
          morning_yellow: num("cfg-dcm-yellow", 2.0),
          afternoon_green: num("cfg-dca-green", 5.0),
          afternoon_yellow: num("cfg-dca-yellow", 0.5)
        },
        min_downtime_minutes: num("cfg-min-downtime", 9),
        tracker_deviation: num("cfg-tracker-deviation", 5.0),
        ac_drop_below_pct: Math.min(94, Math.max(5, num("cfg-ac-drop-pct", 45))),
        ac_crit_passes: Math.min(10, Math.max(1, Math.round(num("cfg-ac-crit-passes", 2))))
      },
      colors: {
        green: val("cfg-color-green") || "#10b981",
        yellow: val("cfg-color-yellow") || "#f59e0b",
        red: val("cfg-color-red") || "#ef4444",
        grey: val("cfg-color-grey") || "#6b7280"
      },
      collection_interval: num("cfg-collection-interval", 15),
      telegram: {
        enabled: el("cfg-tg-enabled") ? el("cfg-tg-enabled").checked : false,
        bot_token: val("cfg-tg-token") || "",
        chat_id: val("cfg-tg-chat") || "",
        personal_id: val("cfg-tg-personal") || ""
      },
      alert_preferences: {
        comm_lost: { 
          dashboard: !!el("pref-comm-db")?.checked,
          telegram: !!el("pref-comm-tg")?.checked
        },
        plant_drop: {
          dashboard: !!el("pref-site-db")?.checked,
          telegram: !!el("pref-site-tg")?.checked
        },
        inverter_trip: {
          dashboard: !!el("pref-trip-db")?.checked,
          telegram: !!el("pref-trip-tg")?.checked
        },
        ac_drop: {
          dashboard: !!el("pref-ac-db")?.checked,
          telegram: !!el("pref-ac-tg")?.checked
        },
        low_pr: {
          dashboard: !!el("pref-pr-low-db")?.checked,
          telegram: !!el("pref-pr-low-tg")?.checked
        },
        crit_pr: {
          dashboard: !!el("pref-pr-crit-db")?.checked,
          telegram: !!el("pref-pr-crit-tg")?.checked
        },
        high_temp: {
          dashboard: !!el("pref-temp-warn-db")?.checked,
          telegram: !!el("pref-temp-warn-tg")?.checked
        },
        crit_temp: {
          dashboard: !!el("pref-temp-crit-db")?.checked,
          telegram: !!el("pref-temp-crit-tg")?.checked
        },
        dc_warning: {
          dashboard: !!el("pref-dc-warn-db")?.checked,
          telegram: !!el("pref-dc-warn-tg")?.checked
        },
        dc_critical: {
          dashboard: !!el("pref-dc-crit-db")?.checked,
          telegram: !!el("pref-dc-crit-tg")?.checked
        },
        iso_fault: {
          dashboard: !!el("pref-iso-db")?.checked,
          telegram: !!el("pref-iso-tg")?.checked
        },
        grid_limit_change: {
          dashboard: !!el("pref-grid-db")?.checked,
          telegram: !!el("pref-grid-tg")?.checked
        },
        tracker_comm: {
          dashboard: !!el("pref-tracker-db")?.checked,
          telegram: !!el("pref-tracker-tg")?.checked
        },
        tracker_deviation: {
          dashboard: !!el("pref-tracker-dev-db")?.checked,
          telegram: !!el("pref-tracker-dev-tg")?.checked
        },
        mqtt_pulse: {
          dashboard: !!el("pref-mqtt-db")?.checked,
          telegram: !!el("pref-mqtt-tg")?.checked
        },
        recovery: {
          telegram: !!el("pref-recovery-tg")?.checked
        }
      }
    };

    const controller = new AbortController();
    const timeoutId = setTimeout(() => controller.abort(), 10000);

    const resp = await fetch("/api/settings", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(newConfig),
      signal: controller.signal
    });
    
    clearTimeout(timeoutId);
    
    if (resp.ok) {
      const settingsModal = el("settings-modal");
      if (settingsModal) settingsModal.classList.add("modal-hidden");

      const summary = `✅ IMPOSTAZIONI SALVATE CON SUCCESSO

Soglia PR Verde: ${newConfig.thresholds.pr.green}%
Soglia Temp Rossa: ${newConfig.thresholds.temp.red}°C
Allarme AC Critico: -${newConfig.thresholds.ac_drop_below_pct}% (${newConfig.thresholds.ac_crit_passes} passaggi)
Intervallo Estrazione: ${newConfig.collection_interval} min
Telegram: ${newConfig.telegram.enabled ? "ABILITATO" : "DISABILITATO"}`;
      setTimeout(() => alert(summary), 50);
    } else {
      let errMsg = "Errore sconosciuto";
      try {
        const err = await resp.json();
        errMsg = err.message || err.detail || JSON.stringify(err);
      } catch (e) {}
      alert("Impossibile salvare: " + errMsg);
    }
  } catch (err) {
    if (err.name === 'AbortError') {
      alert("Errore: Salvataggio in timeout. Il server non risponde.");
    } else {
      alert("Errore durante il salvataggio: " + (err.message || err));
    }
  } finally {
    btn.classList.remove("loading");
    btn.textContent = "SALVA E APPLICA";
  }
}

async function handleTestTelegram() {
  const btn = el("test-tg-btn");
  if (!btn || btn.classList.contains("loading")) return;

  btn.classList.add("loading");
  const oldText = btn.textContent;
  btn.textContent = "SENDING...";

  try {
    const resp = await fetch("/api/telegram/test", { method: "POST" });
    const result = await resp.json();
    if (result.status === "success") {
      alert("Test message sent! Check your Telegram group.");
    } else {
      alert("Error: " + result.message);
    }
  } catch (err) {
    alert("Connection failed: " + err);
  } finally {
    btn.classList.remove("loading");
    btn.textContent = oldText;
  }
}

// ─── Bootstrap ────────────────────────────────────────────────────────────
async function handleRescan() {
  const btn = el("rescan-btn");
  if (!btn || btn.classList.contains("loading")) return;

  if (!confirm("Are you sure you want to delete today's analysis and re-run all forensic rules?")) return;

  btn.classList.add("loading");
  btn.textContent = "RE-SCANNING";

  try {
    const resp = await fetch("/api/forensic/rescan", { method: "POST" });
    const result = await resp.json();
    
    if (result.status === "success") {
      alert("Rescan triggered! The dashboard will update automatically in a few moments.");
    } else {
      alert("Rescan failed: " + result.message);
    }
  } catch (err) {
    alert("Error triggering rescan: " + err);
  } finally {
    btn.classList.remove("loading");
    btn.textContent = "FORENSIC RE-SCAN";
  }
}

// ─── Analytics Manager ───────────────────────────────────────────────────
class AnalyticsManager {
    constructor() {
        this.chart = null;
        this.metrics = [];
        this.inverters = [];
        this.availableDates = [];
        this.isInitialized = false;
    }

    async init() {
        if (this.isInitialized) return;
        
        try {
            const resp = await fetch("/api/analytics/config");
            const config = await resp.json();
            
            this.metrics = config.metrics;
            this.inverters = config.inverters;
            this.availableDates = config.available_dates;
            
            this.populateFilters();
            this.initChart();
            this.setupListeners();
            
            this.isInitialized = true;
            console.log("Analytics Manager Initialized");
        } catch (err) {
            console.error("Failed to init analytics:", err);
        }
    }

    populateFilters() {
        const metricSelect = el("ana-metric-select");
        metricSelect.innerHTML = this.metrics.map(m => `<option value="${m}">${m}</option>`).join("");
        
        const invList = el("ana-inv-list");
        invList.innerHTML = `
            <div class="inv-item">
                <input type="checkbox" id="ana-inv-all" checked>
                <label for="ana-inv-all">Select All Inverters</label>
            </div>
            ${this.inverters.map(inv => `
                <div class="inv-item">
                    <input type="checkbox" class="ana-inv-check" value="${inv}" checked>
                    <label>${inv}</label>
                </div>
            `).join("")}
        `;

        // Set default dates (last 3 days)
        if (this.availableDates.length > 0) {
            el("ana-end-date").value = this.availableDates[this.availableDates.length - 1];
            el("ana-start-date").value = this.availableDates[Math.max(0, this.availableDates.length - 3)];
        } else {
            const today = new Date().toISOString().split('T')[0];
            el("ana-end-date").value = today;
            el("ana-start-date").value = today;
        }
    }

    initChart() {
        const options = {
            series: [],
            chart: {
                type: 'line',
                height: 500,
                background: 'transparent',
                foreColor: 'var(--muted)',
                toolbar: { show: true },
                animations: { enabled: true }
            },
            stroke: { curve: 'smooth', width: 2 },
            colors: ['#3b82f6', '#10b981', '#f59e0b', '#ef4444', '#8b5cf6', '#ec4899', '#06b6d4'],
            xaxis: {
                type: 'datetime',
                labels: { datetimeUTC: false }
            },
            yaxis: {
                title: { text: 'Value' }
            },
            grid: { borderColor: 'var(--border)' },
            tooltip: { theme: 'dark', x: { format: 'dd MMM HH:mm' } },
            legend: { position: 'top', horizontalAlign: 'right' },
            noData: { text: 'Select filters and run analysis' }
        };

        this.baseOptions = options;
        this.chart = new ApexCharts(el("analytics-chart"), options);
        this.chart.render();
    }

    // Rebuild the chart: axis count / series count change between metrics and views
    renderChart(over) {
        const o = Object.assign({}, this.baseOptions, over);
        o.chart = Object.assign({}, this.baseOptions.chart, over.chart || {});
        if (this.chart) this.chart.destroy();
        this.chart = new ApexCharts(el("analytics-chart"), o);
        this.chart.render();
    }

    setupListeners() {
        el("ana-run-btn").addEventListener("click", () => this.fetchData());

        // Potenza attiva: whole plant (VCOM) vs 36 inverters
        this.scope = "plant";
        const syncScope = () => {
            const isPower = el("ana-metric-select").value === "Potenza attiva";
            el("ana-scope-group").hidden = !isPower;
            el("ana-inv-group").hidden = isPower && this.scope === "plant";
        };
        el("ana-metric-select").addEventListener("change", syncScope);
        document.querySelectorAll(".ana-seg-btn").forEach(b => b.addEventListener("click", () => {
            this.scope = b.dataset.scope;
            document.querySelectorAll(".ana-seg-btn").forEach(x => x.classList.toggle("active", x === b));
            syncScope();
            this.fetchData();
        }));
        syncScope();
        
        el("ana-inv-all").addEventListener("change", (e) => {
            const checks = document.querySelectorAll(".ana-inv-check");
            checks.forEach(c => c.checked = e.target.checked);
        });
    }

    async fetchData() {
        const btn = el("ana-run-btn");
        btn.disabled = true;
        btn.textContent = "Processing...";
        
        const metric = el("ana-metric-select").value;
        const start = el("ana-start-date").value;
        const end = el("ana-end-date").value;
        
        const selectedInverters = Array.from(document.querySelectorAll(".ana-inv-check:checked")).map(c => c.value);
        const invParam = el("ana-inv-all").checked ? "" : selectedInverters.join(",");
        const isPower = metric === "Potenza attiva";
        const t0 = el("ana-start-time").value || "00:00";
        const t1 = el("ana-end-time").value || "23:59";
        
        try {
            let url = `/api/analytics/data?metric=${encodeURIComponent(metric)}&start=${start}&end=${end}&inverters=${invParam}`;
            if (isPower) url += `&scope=${this.scope}&t0=${t0}&t1=${t1}`;
            const resp = await fetch(url);
            const data = await resp.json();
            
            if (data.error) {
                alert("Error: " + data.error);
                return;
            }

            this.updateChart(data);
            this.updateStats(data);
        } catch (err) {
            alert("Failed to fetch analytics data: " + err);
        } finally {
            btn.disabled = false;
            btn.textContent = "Genera Analisi";
        }
    }

    updateChart(data) {
        // Convert timestamps to JS Date objects or numbers
        const timestamps = data.timestamps.map(ts => new Date(ts).getTime());
        
        const series = data.series.map(s => ({
            name: s.name,
            data: s.points ? s.points.map(([t, v]) => [new Date(t).getTime(), v])
                           : s.data.map((val, i) => [timestamps[i], val])
        }));
        const unit = data.unit || "";
        const meta = data.series;
        const limIdx = meta.map((s, i) => s.limit ? i : -1).filter(i => i >= 0);
        const nMain = meta.length - limIdx.length;
        const many = nMain > 12;
        const fmt = v => v == null ? "" : (Math.abs(v) >= 100 ? v.toFixed(0) : v.toFixed(1));
        // one axis per series (ApexCharts), grouped: kW on the left, limit % on the right
        const yaxis = !limIdx.length
            ? { title: { text: unit ? `Potenza [${unit}]` : 'Value' }, labels: { formatter: fmt } }
            : [
                { seriesName: meta.filter(s => !s.limit).map(s => s.name), min: 0,
                  title: { text: `Potenza [${unit}]` }, labels: { formatter: fmt } },
                { seriesName: meta.filter(s => s.limit).map(s => s.name), opposite: true, min: 0, max: 100,
                  title: { text: 'Limite potenza attiva [%]' }, labels: { formatter: v => v == null ? "" : v.toFixed(0) } }
              ];
        const palette = ['#3b82f6', '#10b981', '#f59e0b', '#ef4444', '#8b5cf6', '#ec4899', '#06b6d4'];
        let k = 0;
        const colors = meta.map((s, i) => s.color ? s.color : s.limit
            ? (s.inverters && s.inverters.length === 1 ? '#ef4444' : '#f59e0b')
            : (many ? `hsl(${Math.round(i * 360 / nMain)},70%,60%)` : palette[k++ % palette.length]));
        this.renderChart({
            series,
            legend: { position: 'top', horizontalAlign: 'left', offsetX: 0, clusterGroupedSeries: false, clusterGroupedSeriesOrientation: 'horizontal', itemMargin: { horizontal: 6, vertical: 2 } },
            yaxis,
            stroke: { curve: 'straight', width: meta.map(s => s.limit ? 2.5 : (many ? 1.2 : 2)),
                      dashArray: meta.map(s => s.limit ? 6 : 0) },
            colors,
            chart: { animations: { enabled: !many } },
            // limit deviation of running inverters (e.g. TX3 at 100 %): shaded band + label
            annotations: { xaxis: (data.events || []).map(ev => ({
                x: new Date(ev.start).getTime(), x2: new Date(ev.end).getTime(),
                fillColor: ev.color, opacity: 0.18, borderColor: ev.color,
                label: { text: ev.text, orientation: 'horizontal', position: 'top',
                         borderColor: ev.color, style: { background: ev.color, color: '#fff', fontSize: '11px' } }
            })) },
            tooltip: { theme: 'dark', shared: true, intersect: false,
                       custom: ({ dataPointIndex: i, w }) => this.tooltipHtml(i, w, meta, colors, unit) }
        });
    }

    // Every series at the hovered time: limits / plant lines first, then the inverters in a grid
    tooltipHtml(i, w, meta, colors, unit) {
        const t = new Date(w.globals.seriesX[0][i]);
        const pad = n => String(n).padStart(2, "0");
        const when = `${pad(t.getDate())}/${pad(t.getMonth() + 1)} ${pad(t.getHours())}:${pad(t.getMinutes())}`;
        const hidden = new Set(w.globals.collapsedSeriesIndices);
        const rows = meta.map((s, k) => ({ s, k, v: (w.config.series[k].data[i] || [])[1] }))
                         .filter(r => !hidden.has(r.k));
        const val = r => r.v == null ? '<span style="opacity:.45">—</span>'
            : `<b>${r.v.toFixed(1)}</b> ${r.s.unit || unit}`;
        const dot = k => `<span style="display:inline-block;width:8px;height:8px;border-radius:50%;background:${colors[k]};margin-right:5px"></span>`;
        const line = r => `<div style="display:flex;justify-content:space-between;gap:10px;white-space:nowrap">`
            + `<span>${dot(r.k)}${r.s.name}</span><span>${val(r)}</span></div>`;
        const head = rows.filter(r => r.s.limit || r.s.overlay || r.s.color);
        const inv = rows.filter(r => !(r.s.limit || r.s.overlay || r.s.color));
        let html = `<div style="padding:8px 10px;font-size:11px;line-height:1.45;max-width:760px">`
                 + `<div style="font-weight:600;margin-bottom:4px">${when}</div>`;
        if (inv.length > 1) {
            const tot = inv.reduce((a, r) => a + (r.v || 0), 0);
            html += `<div style="margin-bottom:4px">Totale ${inv.length} inverter: <b>${tot.toFixed(0)} ${unit}</b></div>`;
        }
        if (inv.length) {
            const cols = inv.length > 24 ? 4 : inv.length > 8 ? 3 : 1;
            html += `<div style="display:grid;grid-template-columns:repeat(${cols},auto);column-gap:16px">`
                  + inv.map(line).join("") + `</div>`;
        }
        if (head.length) html += `<div style="border-top:1px solid #334155;margin-top:5px;padding-top:4px">${head.map(line).join("")}</div>`;
        return html + `</div>`;
    }

    updateStats(data) {
        let allVals = [];
        data.series.forEach(s => { if (!s.limit && !s.overlay && s.data) allVals = allVals.concat(s.data); });
        
        if (allVals.length === 0) {
            el("ana-stat-peak").textContent = "—";
            el("ana-stat-avg").textContent = "—";
            el("ana-stat-points").textContent = "0";
            return;
        }

        let peak = -Infinity;
        let sum = 0;
        let count = 0;
        
        for (let i = 0; i < allVals.length; i++) {
            const v = allVals[i];
            if (v !== null && v !== undefined && !isNaN(v)) {
                if (v > peak) peak = v;
                sum += v;
                count++;
            }
        }
        
        if (count === 0) {
            el("ana-stat-peak").textContent = "—";
            el("ana-stat-avg").textContent = "—";
            el("ana-stat-points").textContent = "0";
            return;
        }

        const avg = sum / count;
        
        const u = data.unit ? " " + data.unit : "";
        el("ana-stat-peak").textContent = peak === -Infinity ? "—" : peak.toFixed(1) + u;
        el("ana-stat-avg").textContent = avg.toFixed(1) + u;
        el("ana-stat-points").textContent = count.toLocaleString();
    }
}

const analyticsManager = new AnalyticsManager();

document.addEventListener("DOMContentLoaded", () => {
  // Initialize tabs
  initTabs();
  initSortableHeaders();
  initAlertFilters();
  initTrackerFilters();

  // Initialize Analytics if tab is switched to
  document.querySelector('[data-tab="tab-analytics"]').addEventListener('click', () => {
      analyticsManager.init();
  });

  // Settings Modal Tabs
  const modalTabBtns = document.querySelectorAll(".m-tab-btn");
  const modalTabPanels = document.querySelectorAll(".m-tab-panel");
  modalTabBtns.forEach(btn => {
    btn.addEventListener("click", () => {
      const targetId = btn.dataset.mTab;
      modalTabBtns.forEach(b => b.classList.remove("active"));
      modalTabPanels.forEach(p => p.classList.remove("active"));
      btn.classList.add("active");
      if (el(targetId)) el(targetId).classList.add("active");
    });
  });
  
  // WebSocket
  connectWebSocket();

  const rescanBtn = el("rescan-btn");
  if (rescanBtn) rescanBtn.addEventListener("click", handleRescan);

  const settingsBtn = el("settings-btn");
  const closeSettingsBtn = el("close-settings");
  const saveSettingsBtn = el("save-settings-btn");
  const settingsModal = el("settings-modal");

  if (settingsBtn && settingsModal) {
    settingsBtn.addEventListener("click", () => {
      settingsModal.classList.remove("modal-hidden");
    });
  }
  
  if (closeSettingsBtn && settingsModal) {
    closeSettingsBtn.addEventListener("click", () => {
      settingsModal.classList.add("modal-hidden");
    });
  }

  if (saveSettingsBtn) {
    saveSettingsBtn.addEventListener("click", handleSaveSettings);
  }

  ["cfg-ac-drop-pct", "cfg-ac-crit-passes"].forEach(id => {
    const inp = el(id);
    if (inp) inp.addEventListener("input", updateAcAlertHint);
  });

  // Telegram test
  const testTgBtn = el("test-tg-btn");
  if (testTgBtn) testTgBtn.addEventListener("click", handleTestTelegram);

  // History Filter
  const filterEl = el("history-filter");
  if (filterEl) {
    filterEl.addEventListener("change", renderHistoryTiles);
  }

  // AI Chatbot logic
  const chatInput = el("chat-input");
  const chatSendBtn = el("chat-send-btn");
  const chatMessages = el("chat-messages");

  function escapeHtml(s) {
    return s.replace(/&/g,'&amp;').replace(/</g,'&lt;').replace(/>/g,'&gt;').replace(/"/g,'&quot;');
  }

  function appendChatMessage(text, sender) {
    if (!chatMessages) return;
    const msgDiv = document.createElement("div");
    msgDiv.className = `chat-message ${sender}`;
    if (sender === "user") msgDiv.setAttribute("data-avatar", "ME");
    else msgDiv.setAttribute("data-avatar", "AI");

    chatMessages.appendChild(msgDiv);

    const contentDiv = document.createElement("div");
    contentDiv.className = "msg-content";

    if (sender.includes("bot") && (text.includes("```") || text.includes("**"))) {
        // Escape HTML first, then apply safe markdown substitutions only
        let formatted = escapeHtml(text)
            .replace(/\*\*(.*?)\*\*/g, '<strong>$1</strong>')
            .replace(/^\s*[-*]\s+(.*)/gm, '• $1')
            .replace(/```python([\s\S]*?)```/g, '<code>$1</code>');
        contentDiv.innerHTML = formatted;
    } else {
      contentDiv.textContent = text;
    }
    
    msgDiv.appendChild(contentDiv);
    chatMessages.scrollTop = chatMessages.scrollHeight;
  }

  async function handleChatSend() {
    if (!chatInput || !chatSendBtn) return;
    const question = chatInput.value.trim();
    if (!question) return;

    chatInput.value = "";
    appendChatMessage(question, "user");

    const thinkingDiv = document.createElement("div");
    thinkingDiv.className = "chat-message bot thinking";
    thinkingDiv.setAttribute("data-avatar", "AI");
    thinkingDiv.innerHTML = '<div class="msg-content"><span class="spinner"></span> Thinking...</div>';
    chatMessages.appendChild(thinkingDiv);
    chatMessages.scrollTop = chatMessages.scrollHeight;

    try {
      chatSendBtn.disabled = true;
      chatSendBtn.style.opacity = "0.5";

      const resp = await fetch("/api/chat", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ question })
      });
      
      let result;
      const contentType = (resp.headers.get("content-type") || "").toLowerCase();
      if (contentType.includes("application/json")) {
        result = await resp.json();
      } else {
        const rawText = await resp.text();
        if (resp.status === 524 || resp.status === 504) {
          result = { status: "error", message: "Timeout di rete/Cloudflare: l'elaborazione dell'AI ha impiegato troppo tempo (>100s). Riprova con una domanda più specifica." };
        } else if (resp.status === 401) {
          result = { status: "error", message: "Sessione non autenticata o scaduta. Effettua nuovamente il login." };
        } else {
          result = { status: "error", message: `Risposta imprevista dal server (HTTP ${resp.status}): ${rawText.slice(0, 120)}` };
        }
      }

      if (thinkingDiv) thinkingDiv.remove();

      if (result.status === "success") {
        appendChatMessage(result.answer, "bot");
      } else {
        appendChatMessage("Error: " + result.message, "bot");
      }
    } catch (err) {
      if (thinkingDiv) thinkingDiv.remove();
      appendChatMessage("Error communicating with AI: " + (err.message || err), "bot");
    } finally {
      if (chatSendBtn) {
        chatSendBtn.disabled = false;
        chatSendBtn.style.opacity = "1";
      }
    }
  }

  if (chatSendBtn) {
    chatSendBtn.addEventListener("click", handleChatSend);
  }
  
  if (chatInput) {
    chatInput.addEventListener("keypress", (e) => {
      if (e.key === "Enter") handleChatSend();
    });
  }
});

/**
 * Update the UI to reflect if the scraper is currently extracting data
 */
function updateExtractionUI(isExtracting) {
  const btn = el("btn-trigger-extraction");
  const icon = el("trigger-icon");
  const text = el("trigger-text");
  const statusLabel = el("extraction-status-label");

  if (!btn || !statusLabel) return;

  if (isExtracting) {
    btn.classList.add("extracting");
    btn.disabled = true;
    if (icon) icon.innerHTML = `<span class="spinner"></span>`;
    if (text) text.textContent = "Extracting data...";
    statusLabel.textContent = "BUSY";
    statusLabel.style.color = "var(--yellow)";
  } else {
    btn.classList.remove("extracting");
    btn.disabled = false;
    if (icon) icon.innerHTML = '<svg xmlns="http://www.w3.org/2000/svg" width="15" height="15" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><polygon points="13 2 3 14 12 14 11 22 21 10 12 10 13 2"/></svg>';
    if (text) text.textContent = "Get Data Now";
    statusLabel.textContent = "Idle";
    statusLabel.style.color = "var(--text)";
  }
}

/**
 * Update the UI top banner when VCOM portal is down
 */
function updateVcomStatusUI(vcomStatus) {
  const banner = el("vcom-down-banner");
  const bannerText = el("vcom-down-text");
  if (!banner) return;

  if (vcomStatus && vcomStatus.status === "down") {
    banner.style.display = "block";
    const msg = vcomStatus.error_message || "Impossibile raggiungere vcom.meteocontrol.com";
    const code = vcomStatus.http_code ? ` (HTTP ${vcomStatus.http_code})` : "";
    if (bannerText) {
      bannerText.textContent = `🚨 ALLARME PORTALE VCOM DOWN — ${msg}${code}`;
    }
  } else {
    banner.style.display = "none";
  }
}

/**
 * Manual trigger for VCOM data extraction
 */
async function triggerExtraction() {
  const btn = el("btn-trigger-extraction");
  if (!btn || btn.classList.contains("extracting")) return;

  try {
    // Optimistic UI update
    updateExtractionUI(true);
    
    const resp = await fetch("/api/extraction/trigger", { method: "POST" });
    const result = await resp.json();
    
    if (result.status === "error") {
      alert("Trigger failed: " + result.message);
      updateExtractionUI(false);
    } else {
      console.log("Extraction triggered successfully.");
    }
  } catch (err) {
    console.error("Failed to trigger extraction:", err);
    alert("Error communicating with scraper. Check if the dashboard is connected.");
    updateExtractionUI(false);
  }
}

/**
 * Rapid-fire suggestion handler for the AI Chat
 */
function sendSuggestion(text) {
  const input = el("chat-input");
  if (input) {
    input.value = text;
    input.focus();
  }
}

// ─── Tracker Field Rendering ─────────────────────────────────────────────

function parseDateTimeParts(isoOrStr) {
  if (!isoOrStr) return null;
  const raw = String(isoOrStr).trim();
  if (!raw || raw === "—" || raw === "null" || raw === "undefined") return null;

  let datePart = "";
  let timePart = "";

  if (raw.includes("T")) {
    const parts = raw.split("T");
    datePart = parts[0];
    timePart = parts[1].substring(0, 5);
  } else if (raw.includes(" ")) {
    const parts = raw.split(" ");
    datePart = parts[0];
    timePart = parts[1].substring(0, 5);
  } else if (raw.includes(":")) {
    timePart = raw.substring(0, 5);
  }

  let formattedDate = "";
  let isYesterdayOrEarlier = false;

  if (datePart && datePart.includes("-")) {
    const dParts = datePart.split("-");
    if (dParts.length === 3) {
      formattedDate = `${dParts[2]}/${dParts[1]}/${dParts[0]}`;
      const now = new Date();
      const todayStr = `${now.getFullYear()}-${String(now.getMonth() + 1).padStart(2, '0')}-${String(now.getDate()).padStart(2, '0')}`;
      if (datePart < todayStr) {
        isYesterdayOrEarlier = true;
      }
    }
  }

  return {
    raw,
    time: timePart || "—",
    date: formattedDate,
    dateIso: datePart,
    isYesterdayOrEarlier
  };
}

function updateTrackerSyncAndHeartbeat(trackers = lastTrackerData) {
  // 1. Determine latest tracker telemetry sync time
  let latestTrackerTime = null;
  if (trackers && trackers.length > 0) {
    const latest = [...trackers].sort((a, b) => (b.last_update || "").localeCompare(a.last_update || ""))[0];
    if (latest && latest.last_update) {
      latestTrackerTime = latest.last_update;
    }
  }

  const syncParsed = parseDateTimeParts(latestTrackerTime);
  const syncIsYesterdayOrEarlier = syncParsed ? syncParsed.isYesterdayOrEarlier : false;

  // 2. Render Sync Dati Tracker card
  const syncEl = el("stat-last-sync");
  if (syncEl) {
    if (syncParsed && syncParsed.time !== "—") {
      const showSyncDate = syncIsYesterdayOrEarlier && syncParsed.date;
      syncEl.innerHTML = showSyncDate
        ? `${syncParsed.time}<div style="font-size: 0.8rem; font-weight: 500; opacity: 0.8; margin-top: 0.25rem; font-family: 'Outfit', sans-serif;">${syncParsed.date}</div>`
        : syncParsed.time;
    } else {
      syncEl.textContent = "—";
    }
  }

  // 3. Render Ultimo Heartbeat card
  const hbEl = el("stat-last-heartbeat");
  if (hbEl) {
    const hbRaw = lastHeartbeatTimestamp || (lastData && lastData.link_status && lastData.link_status.last_heartbeat);
    const hbParsed = parseDateTimeParts(hbRaw);
    if (hbParsed && hbParsed.time !== "—") {
      // If sync time is yesterday or earlier OR heartbeat itself is yesterday or earlier, show date + time
      const showHbDate = (syncIsYesterdayOrEarlier || hbParsed.isYesterdayOrEarlier) && hbParsed.date;
      hbEl.innerHTML = showHbDate
        ? `${hbParsed.time}<div style="font-size: 0.8rem; font-weight: 500; opacity: 0.8; margin-top: 0.25rem; font-family: 'Outfit', sans-serif;">${hbParsed.date}</div>`
        : hbParsed.time;
    } else {
      hbEl.textContent = "—";
    }
  }
}

async function fetchLinkStatus() {
  try {
    const res = await fetch("/api/link_status", { credentials: "same-origin" });
    if (res.ok) {
      const data = await res.json();
      if (data && data.last_heartbeat) {
        lastHeartbeatTimestamp = data.last_heartbeat;
        updateTrackerSyncAndHeartbeat(lastTrackerData);
      }
    }
  } catch (e) {
    // silent fallback
  }
}

function updateTrackers(trackers) {
  const gridContainer = el("tracker-led-grid");
  if (!gridContainer) return;

  if (!trackers) trackers = [];

  // 1. Group data by Global Tracker No (1-370)
  const trackerMap = {};
  const getGlobalId = (t) => {
    // Robust parsing for string prefixes
    const extractNum = (str) => {
        if (!str) return null;
        const match = String(str).match(/(\d+)/);
        return match ? parseInt(match[1]) : null;
    };

    const tcu = extractNum(t.tcu_id);
    const ncuStr = String(t.ncu_id || "").replace("_", " "); // "NCU_01" -> "NCU 01"
    
    if (tcu) {
        if (ncuStr.includes("NCU 01") || ncuStr.includes("NCU 1")) return tcu;
        if (ncuStr.includes("NCU 02") || ncuStr.includes("NCU 2")) return 121 + tcu;
        if (ncuStr.includes("NCU 03") || ncuStr.includes("NCU 3")) return 121 + 122 + tcu;
    }

    const tno = extractNum(t.tracker_no);
    if (tno) return tno;

    return null;
  };

  trackers.forEach(t => {
    const gid = getGlobalId(t);
    if (gid) trackerMap[gid] = t;
  });

  // 2. Stats
  const stats = {
    total: 370,
    connected: trackers.length,
    am: trackers.filter(t => String(t.mode).toUpperCase() === "AM").length,
    mm: trackers.filter(t => String(t.mode).toUpperCase() === "MM").length,
    wm: trackers.filter(t => String(t.mode).toUpperCase() === "WM").length,
    ns: 0, // Will be summed in the loop below for consistency
    alarm: trackers.filter(t => t.alarm && t.alarm !== 'green' && t.alarm !== 'grey').length,
    ncu: {
      "NCU 01": { total: 121, connected: 0, am: 0, mm: 0, wm: 0, ns: 0 },
      "NCU 02": { total: 122, connected: 0, am: 0, mm: 0, wm: 0, ns: 0 },
      "NCU 03": { total: 127, connected: 0, am: 0, mm: 0, wm: 0, ns: 0 }
    },
    nsList: []
  };

  trackers.forEach(t => {
    const gid = getGlobalId(t);
    const ncuKey = String(t.ncu_id || "").replace("_", " ");
    if (stats.ncu[ncuKey]) {
      stats.ncu[ncuKey].connected++;
      const m = String(t.mode || "").toUpperCase().trim();
      
      if (m === "AM") {
          stats.ncu[ncuKey].am++;
      } else if (m === "MM") {
          stats.ncu[ncuKey].mm++;
      } else if (m === "WM") {
          stats.ncu[ncuKey].wm++;
      } else {
          // Fallback: Anything else (including empty, "No State", "OFFLINE", etc)
          stats.ncu[ncuKey].ns++;
          stats.ns++;
          stats.nsList.push(gid);
      }
    }
  });

  // 3. Update UI Elements
  if (el("stat-total-connected")) el("stat-total-connected").textContent = `${stats.connected} / ${stats.total}`;
  if (el("stat-total-auto"))      el("stat-total-auto").textContent = stats.am;
  if (el("stat-total-manual"))    el("stat-total-manual").textContent = stats.mm;
  if (el("stat-total-wind"))      el("stat-total-wind").textContent = stats.wm;
  if (el("stat-total-nostate"))   el("stat-total-nostate").textContent = stats.ns;
  if (el("stat-total-critical"))  el("stat-total-critical").textContent = stats.alarm;

  // Update Sync Dati Tracker & Ultimo Heartbeat
  updateTrackerSyncAndHeartbeat(trackers);

  ["NCU 01", "NCU 02", "NCU 03"].forEach((ncu, idx) => {
    const id = idx + 1;
    if (el(`stat-n${id}-count`)) el(`stat-n${id}-count`).textContent = stats.ncu[ncu].connected;
    if (el(`stat-n${id}-am`))    el(`stat-n${id}-am`).textContent = stats.ncu[ncu].am;
    if (el(`stat-n${id}-mm`))    el(`stat-n${id}-mm`).textContent = stats.ncu[ncu].mm;
    if (el(`stat-n${id}-wm`))    el(`stat-n${id}-wm`).textContent = stats.ncu[ncu].wm;
    if (el(`stat-n${id}-ns`))    el(`stat-n${id}-ns`).textContent = stats.ncu[ncu].ns;
  });

  // Update Tracker No State Header
  const nsListEl = el("tracker-nostate-list");
  if (nsListEl) {
      if (stats.nsList.length > 0) {
          nsListEl.textContent = stats.nsList.sort((a,b)=>a-b).join(", ");
      } else {
          nsListEl.textContent = "None";
      }
  }

  // Update Overview Card (Macro health)
  if (el("val-tracker-health")) el("val-tracker-health").textContent = `${stats.am} / ${stats.total}`;
  if (el("val-n1-am")) el("val-n1-am").textContent = stats.ncu["NCU 01"].am;
  if (el("val-n2-am")) el("val-n2-am").textContent = stats.ncu["NCU 02"].am;
  if (el("val-n3-am")) el("val-n3-am").textContent = stats.ncu["NCU 03"].am;
  if (el("val-tracker-crit")) el("val-tracker-crit").textContent = `${stats.alarm} Alarms`;

  if (el("val-tracker-last-sync") && trackers.length > 0) {
      const latest = [...trackers].sort((a,b) => (b.last_update || "").localeCompare(a.last_update || ""))[0];
      if (latest && latest.last_update) {
          el("val-tracker-last-sync").textContent = latest.last_update.split("T")[1].substring(0, 5);
      }
  }

  // 4. Render Grid
  let html = "";
  const ranges = [
    { label: "NCU 01 (1-121)", start: 1, end: 121, id: "NCU 01" },
    { label: "NCU 02 (122-243)", start: 122, end: 243, id: "NCU 02" },
    { label: "NCU 03 (244-370)", start: 244, end: 370, id: "NCU 03" }
  ];

  ranges.forEach(range => {
    if (currentNcuFilter !== "all" && currentNcuFilter !== range.id) return;

    html += `<div class="ncu-header">${range.label}</div>`;
    for (let i = range.start; i <= range.end; i++) {
      const t = trackerMap[i];
      let statusClass = "status-grey";
      let modeClass = "";
      
      if (t) {
        const m = String(t.mode || "").toUpperCase().trim();
        if (t.alarm && t.alarm !== 'green' && t.alarm !== 'grey') {
            statusClass = "status-red";
            modeClass = "mode-alarm";
        } else if (m === "MM") {
            statusClass = "status-yellow";
            modeClass = "mode-mm";
        } else if (m === "WM") {
            statusClass = "status-blue";
            modeClass = "mode-wm";
        } else if (m === "AM") {
            statusClass = "status-green";
            modeClass = "mode-am";
        } else {
            statusClass = "status-purple";
            modeClass = "mode-ns";
        }
      }

      const tcu = t ? t.tcu_id : "—";
      const ncu = t ? t.ncu_id : "—";
      const mode = t ? t.mode : "OFFLINE";
      const target = t ? t.target_angle.toFixed(1) : "—";
      const actual = t ? t.actual_angle.toFixed(1) : "—";

      html += `
        <div class="tracker-card-detailed ${statusClass}" onclick="showTrackerDetail(${t ? JSON.stringify(t).replace(/"/g, '&quot;') : 'null'})">
          <div class="card-id-row">
            <span class="card-tracker-num">#${i}</span>
            <span class="card-tcu-label">TCU ${tcu}</span>
          </div>
          <div class="card-data-grid">
            <div class="data-item">
              <span class="data-label">Actual</span>
              <span class="data-val">${actual}°</span>
            </div>
            <div class="data-item">
              <span class="data-label">Target</span>
              <span class="data-val">${target}°</span>
            </div>
            <div class="data-item">
              <span class="data-label">NCU</span>
              <span class="data-val">${ncu}</span>
            </div>
            <div class="data-item">
              <span class="data-label">Status</span>
              <span class="data-val">${t ? 'ONLINE' : 'OFFLINE'}</span>
            </div>
          </div>
          <div class="card-mode-badge ${modeClass}">${mode} MODE</div>
        </div>`;
    }
  });

  gridContainer.innerHTML = html;

  // 5. Render Deviation LED Strips
  const devContainer = el("tracker-deviation-container");
  if (devContainer) {
    let devHtml = "";
    ranges.forEach(range => {
      let stripHtml = "";
      const counts = { green: 0, yellow: 0, red: 0, purple: 0, grey: 0 };

      for (let i = range.start; i <= range.end; i++) {
        const t = trackerMap[i];
        let colorClass = "grey";
        let tip = `Tracker ${i}: No Data`;

        if (t) {
          const isNoState = String(t.mode).includes("No State");
          const dev = Math.abs(t.actual_angle - t.target_angle);
          const threshold = currentConfig?.thresholds?.tracker_deviation || 5.0;
          
          if (isNoState) colorClass = "purple";
          else if (dev <= threshold) colorClass = "green";
          else if (dev <= threshold * 2) colorClass = "yellow";
          else colorClass = "red";
          
          tip = `Tracker ${i}\nMode: ${t.mode}\nActual: ${t.actual_angle.toFixed(1)}°\nTarget: ${t.target_angle.toFixed(1)}°\nDev: ${dev.toFixed(1)}°`;
        }
        
        counts[colorClass]++;
        stripHtml += `<div class="dev-led ${colorClass}" title="${tip}"></div>`;
      }
      
      const statusParts = [];
      if (counts.green > 0) statusParts.push(`OK: ${counts.green}`);
      if (counts.yellow > 0) statusParts.push(`Attenzione: ${counts.yellow}`);
      if (counts.red > 0) statusParts.push(`Critico: ${counts.red}`);
      if (counts.purple > 0) statusParts.push(`Senza Stato: ${counts.purple}`);
      if (counts.grey > 0) statusParts.push(`Offline: ${counts.grey}`);
      
      const statusText = statusParts.join(" | ");

      devHtml += `
        <div class="deviation-ncu-block">
          <div class="deviation-label">
            <span>${range.id} Accuracy Health</span>
            <span style="opacity: 0.6">${statusText}</span>
          </div>
          <div class="deviation-led-strip">
            ${stripHtml}
          </div>
        </div>`;
    });
    devContainer.innerHTML = devHtml;
  }
}

// Re-bind filter buttons (since they might have changed or need to handle new container)
function initTrackerFilters() {
    document.querySelectorAll(".tracker-filters .filter-btn").forEach(btn => {
        btn.onclick = () => {
          document.querySelectorAll(".tracker-filters .filter-btn").forEach(b => b.classList.remove("active"));
          btn.classList.add("active");
          currentNcuFilter = btn.dataset.ncu;
          
          // Sync to chart NCU filter buttons
          document.querySelectorAll(".tracker-chart-filters .filter-btn").forEach(b => {
            b.classList.remove("active");
          });
          let chartBtnId = "btn-chart-ncu-all";
          if (currentNcuFilter === "NCU 01") chartBtnId = "btn-chart-ncu-n1";
          else if (currentNcuFilter === "NCU 02") chartBtnId = "btn-chart-ncu-n2";
          else if (currentNcuFilter === "NCU 03") chartBtnId = "btn-chart-ncu-n3";
          const chartBtn = el(chartBtnId);
          if (chartBtn) chartBtn.classList.add("active");

          if (lastTrackerData) updateTrackers(lastTrackerData);
          if (trackerChart) renderTrackerChart();
        };
    });
}

// ─── Tracker Chart Visualization ──────────────────────────────────────────

let trackerChart = null;
let trackerChartMode = "angles"; // angles, deviation
let trackerHistoryData = null;

async function initTrackerChart() {
  const chartDiv = el("tracker-history-chart");
  if (!chartDiv) return;

  chartDiv.innerHTML = `<div style="padding: 2rem; text-align: center; color: var(--grey);"><span class="spinner"></span> Caricamento dati storici dei tracker...</div>`;

  try {
    const res = await fetch("/api/trackers/history");
    trackerHistoryData = await res.json();
    renderTrackerChart();
  } catch (err) {
    console.error("Failed to load tracker chart history:", err);
    chartDiv.innerHTML = `<div style="padding: 2rem; text-align: center; color: var(--red);">Errore nel caricamento della cronologia dei tracker.</div>`;
  }
}

function setTrackerChartNcu(ncuFilter) {
  currentNcuFilter = ncuFilter;
  
  // Update chart filter buttons active state
  document.querySelectorAll(".tracker-chart-filters .filter-btn").forEach(btn => {
    btn.classList.remove("active");
  });
  
  let btnId = "btn-chart-ncu-all";
  if (ncuFilter === "NCU 01") btnId = "btn-chart-ncu-n1";
  else if (ncuFilter === "NCU 02") btnId = "btn-chart-ncu-n2";
  else if (ncuFilter === "NCU 03") btnId = "btn-chart-ncu-n3";
  
  const activeBtn = el(btnId);
  if (activeBtn) activeBtn.classList.add("active");
  
  // Also update main grid filter buttons at the bottom for consistency
  document.querySelectorAll(".tracker-filters .filter-btn").forEach(btn => {
    btn.classList.remove("active");
    if (btn.dataset.ncu === ncuFilter) {
      btn.classList.add("active");
    }
  });

  // Re-render chart and grid
  renderTrackerChart();
  if (lastTrackerData) updateTrackers(lastTrackerData);
}

function renderTrackerChart() {
  const chartDiv = el("tracker-history-chart");
  if (!chartDiv || !trackerHistoryData) return;

  const { timestamps, trackers } = trackerHistoryData;
  if (!timestamps || timestamps.length === 0) {
    chartDiv.innerHTML = `<div style="padding: 2rem; text-align: center; color: var(--grey);">Nessun dato storico dei tracker disponibile per le ultime 36 ore.</div>`;
    return;
  }

  const series = [];
  const sortedTids = Object.keys(trackers).sort((a,b) => parseInt(a) - parseInt(b));

  sortedTids.forEach(tid => {
    const t = trackers[tid];
    const ncuKey = String(t.ncu || "").replace("_", " ");
    
    if (currentNcuFilter !== "all" && ncuKey !== currentNcuFilter) {
      return;
    }

    if (trackerChartMode === "angles") {
      // 1. Actual Series (Solid)
      series.push({
        name: `Tracker #${tid} Reale`,
        ncu: t.ncu,
        data: t.actual
      });
      // 2. Target Series (Dashed)
      series.push({
        name: `Tracker #${tid} Target`,
        ncu: t.ncu,
        data: t.target
      });
    } else if (trackerChartMode === "deviation") {
      const devData = t.actual.map((act, idx) => {
        const tgt = t.target[idx];
        if (act === null || tgt === null) return null;
        return parseFloat(Math.abs(act - tgt).toFixed(2));
      });
      series.push({
        name: `Tracker #${tid} Deviazione`,
        ncu: t.ncu,
        data: devData
      });
    }
  });

  const formattedTimestamps = timestamps.map(ts => {
    try {
      if (ts.includes("T")) {
        const time = ts.split("T")[1];
        return time.substring(0, 5);
      }
      return ts;
    } catch(e) {
      return ts;
    }
  });

  const options = {
    series: series,
    chart: {
      type: 'line',
      height: 350,
      animations: { enabled: false }, // Critical for performance with hundreds of series
      background: 'transparent',
      toolbar: { show: true },
      zoom: { enabled: true }
    },
    theme: {
      mode: 'dark'
    },
    stroke: {
      width: series.map((s, idx) => {
        if (trackerChartMode === "angles") {
          return idx % 2 === 0 ? 1.2 : 0.8; // Actual is slightly thicker than target
        }
        return 1.2;
      }),
      curve: 'straight',
      dashArray: series.map((s, idx) => {
        if (trackerChartMode === "angles") {
          return idx % 2 === 0 ? 0 : 4; // Solid for Actual, Dashed for Target
        }
        return 0; // Solid for Deviation
      })
    },
    grid: {
      borderColor: 'rgba(255,255,255,0.08)',
      xaxis: { lines: { show: true } },
      yaxis: { lines: { show: true } }
    },
    xaxis: {
      categories: formattedTimestamps,
      labels: {
        style: { colors: '#aaa', fontSize: '10px' },
        rotate: -45,
        hideOverlappingLabels: true
      },
      tickAmount: 15
    },
    yaxis: {
      title: {
        text: trackerChartMode === "deviation" ? 'Deviazione (°)' : 'Angolo (°)',
        style: { color: '#ccc', fontSize: '12px' }
      },
      labels: {
        style: { colors: '#aaa' }
      }
    },
    legend: {
      show: false
    },
    tooltip: {
      shared: false,
      x: {
        formatter: function(val, { seriesIndex, dataPointIndex, w }) {
          const rawTs = timestamps[dataPointIndex] || "";
          if (rawTs.includes("T")) {
            const parts = rawTs.split("T");
            return `${parts[0]} ${parts[1].substring(0, 5)}`;
          }
          return rawTs;
        }
      },
      y: {
        formatter: function (val) {
          return val !== null ? val.toFixed(1) + "°" : "N/D";
        }
      }
    }
  };

  // Generate HSL colors in pairs for actual/target so they share the exact same hue
  const colors = [];
  series.forEach((s, idx) => {
    const ncuStr = String(s.ncu || "").replace("_", " ");
    
    if (trackerChartMode === "angles") {
      if (idx % 2 === 0) {
        let hue = 200;
        if (ncuStr.includes("NCU 01") || ncuStr.includes("NCU 1")) {
          hue = 200 + Math.random() * 20; // Azure/Blue
        } else if (ncuStr.includes("NCU 02") || ncuStr.includes("NCU 2")) {
          hue = 135 + Math.random() * 20; // Emerald Green/Teal
        } else {
          hue = 20 + Math.random() * 20; // Golden Amber/Orange/Yellow
        }
        const color = `hsl(${hue}, 85%, 55%)`;
        colors.push(color); // Actual
        colors.push(color); // Target
      }
    } else {
      let hue = 200;
      if (ncuStr.includes("NCU 01") || ncuStr.includes("NCU 1")) {
        hue = 200 + Math.random() * 20;
      } else if (ncuStr.includes("NCU 02") || ncuStr.includes("NCU 2")) {
        hue = 135 + Math.random() * 20;
      } else {
        hue = 20 + Math.random() * 20;
      }
      colors.push(`hsl(${hue}, 85%, 55%)`);
    }
  });
  options.colors = colors;

  if (trackerChart) {
    trackerChart.destroy();
  }

  trackerChart = new ApexCharts(chartDiv, options);
  trackerChart.render();
}

function setTrackerChartMode(mode) {
  trackerChartMode = mode;
  document.querySelectorAll(".tracker-chart-modes .filter-btn").forEach(btn => {
    btn.classList.remove("active");
  });
  const activeBtn = el(`btn-chart-${mode === "angles" ? "angles" : "deviation"}`);
  if (activeBtn) activeBtn.classList.add("active");
  renderTrackerChart();
}

function updateTrackerChartRealtime(trackersList, serverTimestamp) {
  if (!trackerChart || !trackerHistoryData || !trackersList || trackersList.length === 0) return;

  const rawTs = serverTimestamp || new Date().toISOString();
  const cleanTs = rawTs.includes(".") ? rawTs.split(".")[0] : rawTs;

  if (trackerHistoryData.timestamps.includes(cleanTs)) {
    return;
  }

  trackerHistoryData.timestamps.push(cleanTs);
  if (trackerHistoryData.timestamps.length > 250) {
    trackerHistoryData.timestamps.shift();
  }

  const newValuesMap = {};
  trackersList.forEach(t => {
    let tid = null;
    if (t.tracker_no && String(t.tracker_no).match(/(\d+)/)) {
      tid = parseInt(String(t.tracker_no).match(/(\d+)/)[1]);
    } else {
      const extractNum = (str) => {
        if (!str) return null;
        const match = String(str).match(/(\d+)/);
        return match ? parseInt(match[1]) : null;
      };
      const tcu = extractNum(t.tcu_id);
      const ncuStr = String(t.ncu_id || "").replace("_", " ");
      if (tcu) {
        if (ncuStr.includes("NCU 01") || ncuStr.includes("NCU 1")) tid = tcu;
        else if (ncuStr.includes("NCU 02") || ncuStr.includes("NCU 2")) tid = 121 + tcu;
        else if (ncuStr.includes("NCU 03") || ncuStr.includes("NCU 3")) tid = 121 + 122 + tcu;
      }
    }

    if (tid) {
      newValuesMap[String(tid)] = t;
    }
  });

  Object.keys(trackerHistoryData.trackers).forEach(tidStr => {
    const tHistory = trackerHistoryData.trackers[tidStr];
    const newVal = newValuesMap[tidStr];

    let actual = newVal ? newVal.actual_angle : null;
    let target = newVal ? newVal.target_angle : null;
    let mode = newVal ? newVal.mode : null;

    tHistory.actual.push(actual);
    tHistory.target.push(target);
    tHistory.mode.push(mode);

    if (tHistory.actual.length > trackerHistoryData.timestamps.length) {
      tHistory.actual.shift();
      tHistory.target.shift();
      tHistory.mode.shift();
    }
  });

  renderTrackerChart();
}

// ─── Link Status Monitoring ──────────────────────────────────────────────

function updateLinkStatusUI(linkInfo) {
  const badge = el("link-status-badge");
  if (!badge) return;

  const status = linkInfo.status || "offline";
  const site = linkInfo.site || "GATEWAY";

  badge.className = `link-status-pill ${status}`;
  
  if (status === "online") {
    badge.textContent = "LINK: ONLINE";
  } else if (status === "stale") {
    badge.textContent = "LINK: STALE";
  } else {
    badge.textContent = "LINK: OFFLINE";
  }
}

// ─── 24-Hour Inverter Heatmap Renderer (Real Data API & 15-Min Granularity) ─

function getLocalTodayStr() {
  const d = new Date();
  return `${d.getFullYear()}-${String(d.getMonth() + 1).padStart(2, '0')}-${String(d.getDate()).padStart(2, '0')}`;
}

let heatmapPendingFetch = false;
let lastHeatmapFetchTime = 0;

async function renderInverterHeatmap(forceLoading = false) {
  const container = el("inverter-heatmap-grid");
  const metricSelect = el("heatmap-metric-select");
  const dateInput = el("heatmap-date-select");
  const inverterControl = el("heatmap-inverter-control");
  const inverterSelect = el("heatmap-inverter-select");
  if (!container || heatmapPendingFetch) return;

  const selectedMetric = metricSelect ? metricSelect.value : "ac";

  // Toggle Inverter Selector visibility (only relevant for DC Current)
  if (inverterControl) {
    inverterControl.style.display = (selectedMetric === "dc") ? "inline-flex" : "none";
  }

  const selectedInverter = (selectedMetric === "dc" && inverterSelect) ? (inverterSelect.value || "ALL") : "ALL";

  const nowTs = Date.now();
  if (!forceLoading && (nowTs - lastHeatmapFetchTime) < 15000) return;
  lastHeatmapFetchTime = nowTs;

  const localToday = getLocalTodayStr();

  // Set default date picker to Today if empty
  if (dateInput && !dateInput.value) {
    dateInput.value = localToday;
  }

  const selectedDate = dateInput ? dateInput.value : localToday;

  heatmapPendingFetch = true;

  // Show glowing loading bar immediately whenever metric/date/inverter changes or on initial load
  const activeKey = `${selectedDate}_${selectedMetric}_${selectedInverter}`;
  const isDifferentKey = container.dataset.activeKey !== activeKey;
  if (forceLoading || isDifferentKey || !container.querySelector(".hm-row")) {
    container.dataset.activeKey = activeKey;
    const metricLabel = selectedMetric === "dc"
      ? (selectedInverter !== "ALL" && !selectedInverter.startsWith("TX") ? `DC MPPT ${selectedInverter}` : `DC ${selectedInverter}`)
      : selectedMetric.toUpperCase();
    container.innerHTML = `
      <div class="hm-loading-box">
        <div class="hm-loading-bar-track">
          <div class="hm-loading-bar-fill"></div>
        </div>
        <div class="hm-loading-text">
          <span class="hm-loading-spinner"></span> Caricamento matrice Heatmap 24 Ore (${metricLabel})...
        </div>
      </div>
    `;
  }

  try {
    const url = `/api/heatmap/data?date=${encodeURIComponent(selectedDate)}&metric=${encodeURIComponent(selectedMetric)}&inverter=${encodeURIComponent(selectedInverter)}`;
    const resp = await fetch(url, { credentials: "same-origin" });
    if (!resp.ok) throw new Error("API error " + resp.status);
    const data = await resp.json();

    // Auto-update date picker bounds ensuring today is always selectable
    if (dateInput) {
      const latestAvail = (data.available_dates && data.available_dates.length)
        ? data.available_dates[data.available_dates.length - 1]
        : localToday;
      dateInput.max = latestAvail > localToday ? latestAvail : localToday;
      if (data.available_dates && data.available_dates.length) {
        dateInput.min = data.available_dates[0];
      }
      if (!dateInput.value) {
        dateInput.value = data.date || localToday;
      }
    }

    const inverters = data.inverters || [
      "TX1-01", "TX1-02", "TX1-03", "TX1-04", "TX1-05", "TX1-06",
      "TX1-07", "TX1-08", "TX1-09", "TX1-10", "TX1-11", "TX1-12",
      "TX2-01", "TX2-02", "TX2-03", "TX2-04", "TX2-05", "TX2-06",
      "TX2-07", "TX2-08", "TX2-09", "TX2-10", "TX2-11", "TX2-12",
      "TX3-01", "TX3-02", "TX3-03", "TX3-04", "TX3-05", "TX3-06",
      "TX3-07", "TX3-08", "TX3-09", "TX3-10", "TX3-11", "TX3-12"
    ];

    const slots = data.slots || Array.from({ length: 96 }, (_, i) => {
      const hh = String(Math.floor(i / 4)).padStart(2, "0");
      const mm = String((i % 4) * 15).padStart(2, "0");
      return `${hh}:${mm}`;
    });

    const matrix = data.matrix || {};
    const hours = Array.from({ length: 24 }, (_, i) => String(i).padStart(2, "0") + ":00");
    const mode = data.mode || (selectedMetric === "dc" ? (data.selected_inverter ? "single_inverter_mppt" : "additive_dc") : "standard");
    const mpptStringsMap = data.mppt_strings || {};

    let unit = 'kW';
    if (selectedMetric === 'pr') unit = '%';
    else if (selectedMetric === 'temp') unit = '°C';
    else if (selectedMetric === 'dc') unit = mode === 'single_inverter_mppt' ? 'A (MPPT)' : 'A (Totale DC)';

    // Update heatmap title dynamically based on mode and selection
    const titleEl = el("heatmap-title");
    if (titleEl) {
      const titleSpan = titleEl.querySelector("span");
      if (titleSpan) {
        if (mode === "single_inverter_mppt") {
          titleSpan.textContent = `Matrice Heatmap Corrente DC MPPT — ${data.selected_inverter} (12 MPPT)`;
        } else if (mode === "additive_dc") {
          const groupName = selectedInverter === "ALL" ? "36 Inverter" : (selectedInverter.startsWith("TX") ? `Gruppo ${selectedInverter} (12 Inverter)` : `${selectedInverter}`);
          titleSpan.textContent = `Matrice Heatmap Corrente DC Additiva (${groupName})`;
        } else {
          titleSpan.textContent = `Matrice Heatmap Inverter 24 Ore (${inverters.length} Inverter)`;
        }
      }
    }

    const isContinuous = (selectedMetric === "ac");
    container.classList.toggle("hm-continuous", isContinuous);

    // Check if DOM rows must be rebuilt (e.g. switching between 36 inverters, 12 inverters, or 12 MPPT channels)
    const existingRows = container.querySelectorAll(".hm-row");
    const existingInvIds = Array.from(existingRows).map(r => r.dataset.invId);
    const existingTrack = container.querySelector(".hm-cells-track");
    const needRebuild = existingRows.length !== inverters.length || 
                        inverters.some((id, idx) => existingInvIds[idx] !== id) ||
                        !existingTrack;

    if (needRebuild) {
      container.innerHTML = "";

      // Time Header Row
      const headerRow = document.createElement("div");
      headerRow.className = "hm-time-header";
      headerRow.innerHTML = '<div class="hm-inv-label"></div>' +
        '<div class="hm-time-track">' +
        hours.map(h => `<div class="hm-time-label">${h}</div>`).join("") +
        '</div>';
      container.appendChild(headerRow);

      // Inverter / MPPT Rows
      inverters.forEach(invId => {
        const row = document.createElement("div");
        row.className = "hm-row";
        row.dataset.invId = invId;
        const strCount = (mode === "single_inverter_mppt" && mpptStringsMap[invId]) ? mpptStringsMap[invId] : null;
        const labelHtml = strCount ? `${invId} <span style="font-size:0.58rem; color:#94a3b8; font-weight:500;">(${strCount}s)</span>` : invId;
        row.innerHTML = `<div class="hm-inv-label">${labelHtml}</div><div class="hm-cells-track"></div>`;
        const track = row.querySelector(".hm-cells-track");

        slots.forEach((_, sIdx) => {
          const cell = document.createElement("div");
          cell.className = "hm-cell";
          cell.dataset.slotIdx = sIdx;
          track.appendChild(cell);
        });

        container.appendChild(row);
      });
    }

    // Update cell background colors, continuous gradient and tooltips in-place seamlessly
    inverters.forEach(invId => {
      const row = container.querySelector(`.hm-row[data-inv-id="${invId}"]`);
      if (!row) return;
      const track = row.querySelector(".hm-cells-track") || row;

      const altInvId = invId.includes("-INV") ? invId.replace("-INV", "-") : invId.replace("TX1-", "TX1-INV").replace("TX2-", "TX2-INV").replace("TX3-", "TX3-INV");
      const invValues = matrix[invId] || matrix[altInvId] || [];
      const cells = row.querySelectorAll(".hm-cell");
      const strCount = (mode === "single_inverter_mppt" && mpptStringsMap[invId]) ? mpptStringsMap[invId] : 2;

      // Ensure row label always displays current inverter's MPPT string count badge
      const labelEl = row.querySelector(".hm-inv-label");
      if (labelEl) {
        const sCount = (mode === "single_inverter_mppt" && mpptStringsMap[invId]) ? mpptStringsMap[invId] : null;
        const strBadge = sCount ? ` <span style="font-size:0.58rem; color:#94a3b8; font-weight:500;">(${sCount}s)</span>` : "";
        labelEl.innerHTML = `${invId}${strBadge}`;
      }

      const slotColors = [];

      slots.forEach((timeStr, sIdx) => {
        const cell = cells[sIdx];
        if (!cell) return;

        const val = invValues[sIdx];
        let color = "rgba(30, 41, 59, 0.25)"; // Missing / Future slot background
        let displayVal = "Dati non disponibili";

        if (val !== null && val !== undefined) {
          const valPerStr = strCount > 0 ? Math.round((val / strCount) * 10) / 10 : val;
          displayVal = mode === "single_inverter_mppt"
            ? `${val} A (${valPerStr} A/str)`
            : `${val} ${unit}`;

          if (val === 0 || (selectedMetric === "dc" && mode === "single_inverter_mppt" && val < 0.3) || (selectedMetric === "dc" && mode === "additive_dc" && val < 1.0)) {
            color = "rgba(15, 23, 42, 0.9)"; // Night zero output
          } else {
            color = getHeatmapCellColor(selectedMetric, val, mode, strCount);
          }
        }

        slotColors.push(color);

        if (isContinuous) {
          cell.style.background = "transparent";
          cell.style.border = "none";
        } else {
          cell.style.background = color;
          cell.style.border = (val === 0) ? "1px solid rgba(255, 255, 255, 0.04)" : "none";
        }

        const strWord = strCount === 1 ? "1 stringa" : `${strCount} stringhe`;
        const entityLabel = mode === "single_inverter_mppt" 
          ? `Inverter: ${data.selected_inverter || selectedInverter}\nCanale: ${invId} (${strWord})`
          : `Inverter: ${invId}`;
        cell.title = `${entityLabel}\nOra: ${timeStr}\nValore: ${displayVal}`;
      });

      if (isContinuous && slotColors.length > 0) {
        const stops = [`${slotColors[0]} 0%`];
        slotColors.forEach((col, idx) => {
          const pct = ((idx + 0.5) / slots.length * 100).toFixed(2);
          stops.push(`${col} ${pct}%`);
        });
        stops.push(`${slotColors[slotColors.length - 1]} 100%`);
        track.style.background = `linear-gradient(to right, ${stops.join(", ")})`;
      } else {
        track.style.background = "transparent";
      }
    });

    renderHeatmapLegend(selectedMetric, mode);

  } catch (err) {
    console.error("Heatmap render error:", err);
  } finally {
    heatmapPendingFetch = false;
  }
}

// ─── Heatmap Cell Color Calculation (Dynamic Hue Ramps for Higher Values) ───

function getHeatmapCellColor(metric, val, mode = "", strings = 1) {
  if (val === null || val === undefined) return "rgba(30, 41, 59, 0.25)";
  if (val === 0) return "rgba(15, 23, 42, 0.9)";

  if (metric === "ac") {
    // Continuous multi-tier thermal-to-electric hue ramp:
    // Low / Ramp: Warm Red to Orange (0 - 40 kW)
    // Rampa Bassa: Orange to Gold/Yellow (40 - 90 kW)
    // Media Generazione: Yellow to Lime (90 - 160 kW)
    // Elevata Generazione: Lime to Rich Emerald Green (160 - 220 kW)
    // Alta Produzione: Deep Green to Vivid Teal (220 - 255 kW)
    // Picco Massimo: Vivid Teal to Radiant Electric Cyan / Sky Blue (255 - 280+ kW)
    if (val < 40) {
      const t = Math.max(0, val / 40);
      const hue = Math.round(5 + t * 25); // 5 to 30
      return `hsl(${hue}, 88%, 46%)`;
    } else if (val < 90) {
      const t = (val - 40) / 50;
      const hue = Math.round(30 + t * 28); // 30 to 58
      return `hsl(${hue}, 92%, 48%)`;
    } else if (val < 160) {
      const t = (val - 90) / 70;
      const hue = Math.round(58 + t * 47); // 58 to 105
      return `hsl(${hue}, 82%, 43%)`;
    } else if (val < 220) {
      const t = (val - 160) / 60;
      const hue = Math.round(105 + t * 35); // 105 to 140
      return `hsl(${hue}, 80%, 40%)`;
    } else if (val < 255) {
      const t = (val - 220) / 35;
      const hue = Math.round(140 + t * 30); // 140 to 170 (Green to Teal)
      return `hsl(${hue}, 85%, 41%)`;
    } else {
      const t = Math.min(1, (val - 255) / 30);
      const hue = Math.round(170 + t * 28); // 170 to 198 (Teal to Cyan/Sky Blue)
      const light = Math.round(42 + t * 7); // 42% to 49%
      return `hsl(${hue}, 95%, ${light}%)`;
    }
  }

  if (metric === "pr") {
    // Performance Ratio (%) dynamic hue curve:
    // Critico (< 75%): Crimson Red
    // Sotto Soglia (75 - 82%): Amber / Warm Orange
    // Accettabile (82 - 85%): Golden Yellow / Lime
    // Buono (85 - 87.5%): Lime to Clean Green
    // Ottimo (87.5 - 89.5%): Rich Emerald to Mint Teal
    // Eccellente (89.5 - 91.5%): Bright Mint to Vivid Cyan
    // Superiore / Top Tier (≥ 91.5%): Radiant Electric Cyan / Sky Blue
    if (val < 75) {
      const t = Math.max(0, (val - 50) / 25);
      const hue = Math.round(t * 18); // 0 to 18
      return `hsl(${hue}, 85%, 46%)`;
    } else if (val < 82) {
      const t = (val - 75) / 7;
      const hue = Math.round(22 + t * 22); // 22 to 44
      return `hsl(${hue}, 92%, 48%)`;
    } else if (val < 85) {
      const t = (val - 82) / 3;
      const hue = Math.round(48 + t * 34); // 48 to 82
      return `hsl(${hue}, 82%, 44%)`;
    } else if (val < 87.5) {
      const t = (val - 85) / 2.5;
      const hue = Math.round(85 + t * 45); // 85 to 130 (Lime to Green)
      return `hsl(${hue}, 78%, 40%)`;
    } else if (val < 89.5) {
      const t = (val - 87.5) / 2;
      const hue = Math.round(130 + t * 35); // 130 to 165 (Green to Emerald/Teal)
      return `hsl(${hue}, 82%, 40%)`;
    } else if (val < 91.5) {
      const t = (val - 89.5) / 2;
      const hue = Math.round(165 + t * 25); // 165 to 190 (Teal to Cyan)
      const light = Math.round(41 + t * 6); // 41% to 47%
      return `hsl(${hue}, 88%, ${light}%)`;
    } else {
      const t = Math.min(1, (val - 91.5) / 3.5);
      const hue = Math.round(190 + t * 18); // 190 to 208 (Cyan to Electric Sky)
      const light = Math.round(47 + t * 5); // 47% to 52%
      return `hsl(${hue}, 95%, ${light}%)`;
    }
  }

  if (metric === "dc") {
    if (mode === "single_inverter_mppt") {
      // String-normalized MPPT current grading:
      // Nominal single string current peaks at ~10.0 - 12.5 A.
      // 2-string MPPTs peak at ~20 - 25 A, 1-string MPPTs peak at ~10 - 12.5 A.
      // We normalize by string count (val / strings) so both 1-string and 2-string MPPTs
      // produce the exact same peak cyan and progressive hue curve at full output!
      const strCount = strings > 0 ? strings : 1;
      const valPerStr = val / strCount;

      if (valPerStr < 0.3) return "rgba(15, 23, 42, 0.9)";
      if (valPerStr < 2.0) {
        const t = Math.max(0, (valPerStr - 0.3) / 1.7);
        const hue = Math.round(15 + t * 23); // 15 to 38 (Warm Red to Orange)
        return `hsl(${hue}, 88%, 46%)`;
      } else if (valPerStr < 4.5) {
        const t = (valPerStr - 2.0) / 2.5;
        const hue = Math.round(38 + t * 37); // 38 to 75 (Orange to Gold/Yellow)
        return `hsl(${hue}, 88%, 46%)`;
      } else if (valPerStr < 7.0) {
        const t = (valPerStr - 4.5) / 2.5;
        const hue = Math.round(75 + t * 50); // 75 to 125 (Yellow to Lime/Green)
        return `hsl(${hue}, 80%, 42%)`;
      } else if (valPerStr < 9.2) {
        const t = (valPerStr - 7.0) / 2.2;
        const hue = Math.round(125 + t * 43); // 125 to 168 (Green to Emerald/Teal)
        return `hsl(${hue}, 85%, 41%)`;
      } else {
        const t = Math.min(1, (valPerStr - 9.2) / 3.0);
        const hue = Math.round(168 + t * 30); // 168 to 198 (Teal to Radiant Electric Cyan)
        const light = Math.round(42 + t * 7); // 42% to 49%
        return `hsl(${hue}, 95%, ${light}%)`;
      }
    } else {
      // Additive Inverter DC Current: sum of 12 MPPTs (~0 A to 240+ A)
      if (val < 1.0) return "rgba(15, 23, 42, 0.9)";
      if (val < 35) {
        const t = (val - 1.0) / 34.0;
        const hue = Math.round(10 + t * 25); // 10 to 35
        return `hsl(${hue}, 88%, 46%)`;
      } else if (val < 80) {
        const t = (val - 35) / 45;
        const hue = Math.round(35 + t * 45); // 35 to 80
        return `hsl(${hue}, 88%, 46%)`;
      } else if (val < 140) {
        const t = (val - 80) / 60;
        const hue = Math.round(80 + t * 50); // 80 to 130
        return `hsl(${hue}, 80%, 42%)`;
      } else if (val < 195) {
        const t = (val - 140) / 55;
        const hue = Math.round(130 + t * 38); // 130 to 168
        return `hsl(${hue}, 84%, 41%)`;
      } else {
        const t = Math.min(1, (val - 195) / 50);
        const hue = Math.round(168 + t * 30); // 168 to 198 (Cyan/Sky)
        const light = Math.round(42 + t * 7);
        return `hsl(${hue}, 95%, ${light}%)`;
      }
    }
  }

  if (metric === "temp") {
    // Operating Inverter Temperature range: 30°C to 75°C
    if (val < 35) return "hsl(185, 75%, 45%)";
    else if (val < 50) return "hsl(140, 75%, 42%)";
    else if (val < 62) return "hsl(45, 90%, 50%)";
    else if (val < 70) return "hsl(25, 90%, 50%)";
    else return "#ef4444";
  }

  return "rgba(30, 41, 59, 0.25)";
}

function renderHeatmapLegend(metric, mode = "") {
  const legendContainer = el("heatmap-legend");
  if (!legendContainer) return;

  let items = [];

  if (metric === "ac") {
    items = [
      { label: "Assenti / Futuri", color: "rgba(30, 41, 59, 0.45)" },
      { label: "Notte (0 kW)", color: "rgba(15, 23, 42, 0.9)" },
      { label: "< 40 kW", color: "hsl(18, 88%, 46%)" },
      { label: "40 - 90 kW", color: "hsl(44, 92%, 48%)" },
      { label: "90 - 160 kW", color: "hsl(80, 82%, 43%)" },
      { label: "160 - 220 kW", color: "hsl(125, 80%, 40%)" },
      { label: "220 - 255 kW", color: "hsl(155, 85%, 41%)" },
      { label: "> 255 kW (Picco)", color: "hsl(185, 95%, 46%)" }
    ];
  } else if (metric === "dc") {
    if (mode === "single_inverter_mppt") {
      items = [
        { label: "Assenti / Futuri", color: "rgba(30, 41, 59, 0.45)" },
        { label: "0 A (Notte)", color: "rgba(15, 23, 42, 0.9)" },
        { label: "< 2.0 A/str", color: "hsl(20, 88%, 46%)" },
        { label: "2.0 - 4.5 A/str", color: "hsl(55, 88%, 46%)" },
        { label: "4.5 - 7.0 A/str", color: "hsl(100, 80%, 42%)" },
        { label: "7.0 - 9.2 A/str", color: "hsl(145, 85%, 41%)" },
        { label: "≥ 9.2 A/str (Picco)", color: "hsl(185, 95%, 46%)" }
      ];
    } else {
      items = [
        { label: "Assenti / Futuri", color: "rgba(30, 41, 59, 0.45)" },
        { label: "0 A (Notte)", color: "rgba(15, 23, 42, 0.9)" },
        { label: "< 35 A", color: "hsl(20, 88%, 46%)" },
        { label: "35 - 80 A", color: "hsl(55, 88%, 46%)" },
        { label: "80 - 140 A", color: "hsl(105, 80%, 42%)" },
        { label: "140 - 195 A", color: "hsl(150, 84%, 41%)" },
        { label: "> 195 A (Picco Totale DC)", color: "hsl(185, 95%, 46%)" }
      ];
    }
  } else if (metric === "temp") {
    items = [
      { label: "Assenti / Futuri", color: "rgba(30, 41, 59, 0.45)" },
      { label: "Cool (< 35°C)", color: "hsl(185, 75%, 45%)" },
      { label: "Normale (35 - 50°C)", color: "hsl(140, 75%, 42%)" },
      { label: "Operativa (50 - 62°C)", color: "hsl(45, 90%, 50%)" },
      { label: "Calda (62 - 70°C)", color: "hsl(25, 90%, 50%)" },
      { label: "Critica (> 70°C)", color: "#ef4444" }
    ];
  } else if (metric === "pr") {
    items = [
      { label: "Assenti / Futuri", color: "rgba(30, 41, 59, 0.45)" },
      { label: "Critico (< 75%)", color: "hsl(10, 85%, 46%)" },
      { label: "Sotto Soglia (75 - 82%)", color: "hsl(33, 92%, 48%)" },
      { label: "Accettabile (82 - 85%)", color: "hsl(65, 82%, 44%)" },
      { label: "Buono (85 - 87.5%)", color: "hsl(108, 78%, 40%)" },
      { label: "Ottimo (87.5 - 89.5%)", color: "hsl(148, 82%, 40%)" },
      { label: "Eccellente (89.5 - 91.5%)", color: "hsl(178, 88%, 44%)" },
      { label: "Top Tier (≥ 91.5%)", color: "hsl(198, 95%, 48%)" }
    ];
  }

  legendContainer.innerHTML = '<span style="font-weight:600; margin-right: 0.25rem;">LEGENDA:</span>' +
    items.map(item => `
      <div style="display: flex; align-items: center; gap: 0.35rem;">
        <span style="width: 12px; height: 10px; border-radius: 2px; background: ${item.color}; border: 1px solid rgba(255,255,255,0.15); display: inline-block;"></span>
        <span>${item.label}</span>
      </div>
    `).join("");
}

async function fetchInitialData() {
  try {
    const resp = await fetch("/api/plants/summary", { credentials: "same-origin" });
    if (resp.ok) {
      const data = await resp.json();
      if (data) {
        lastData = data;
        updateDashboard(data);
      }
    }
  } catch (err) {
    console.warn("Initial summary fetch error:", err);
  }
}

document.addEventListener("DOMContentLoaded", () => {
  const metricSelect = el("heatmap-metric-select");
  const dateInput = el("heatmap-date-select");
  const inverterSelect = el("heatmap-inverter-select");

  if (dateInput && !dateInput.value) {
    dateInput.value = getLocalTodayStr();
  }

  if (metricSelect) metricSelect.addEventListener("change", () => renderInverterHeatmap(true));
  if (dateInput) dateInput.addEventListener("change", () => renderInverterHeatmap(true));
  if (inverterSelect) inverterSelect.addEventListener("change", () => renderInverterHeatmap(true));

  fetchInitialData();
  fetchLinkStatus();
  setInterval(fetchLinkStatus, 10000);
  renderInverterHeatmap();

  // Auto-refresh today's heatmap every 30 seconds
  setInterval(() => {
    const dateInput = el("heatmap-date-select");
    const localToday = getLocalTodayStr();
    if (!dateInput || dateInput.value === localToday) {
      renderInverterHeatmap();
    }
  }, 30000);
});

lucide.createIcons();
