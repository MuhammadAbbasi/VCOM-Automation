/**
 * v2.js — Mazara SCADA NOC Wall Display V2 Controller
 * Features:
 *   - 30-Second Auto-Rotation Loop (Overview <-> Surveyed Map)
 *   - 36 Inverter Vertical LED Towers (PR, Temp, DC, AC, ISO)
 *   - Real-time Tracker Telemetry (Modes, Angles, NCU, Deviations)
 *   - Real-time String Telemetry (808 Strings, Currents, Anomalies)
 *   - Spot-on Map Problem Beacons & Immediate Fly-to Navigation
 *   - Live Wall Clock, Fullscreen Kiosk, and Real-time WebSocket
 */

(function () {
  "use strict";

  // State
  var state = {
    currentView: "overview", // 'overview' | 'map'
    kioskEnabled: true,
    kioskSecondsLeft: 30,
    kioskDuration: 30,
    kioskTimer: null,
    isPaused: false,
    
    // Telemetry caches
    surveyedState: null,
    macroHealth: null,
    trackerData: null,
    selectedInverter: null,
    lastEnrichedDetail: null,
    mapInstance: null,
    radarGroup: null,

    // DC Telemetry Views (String view is DEFAULT)
    modalDcView: "string",    // 'string' (default) | 'mppt'
    deckDcView: "string",     // 'string' (default) | 'mppt'
    tooltipDcView: "string",  // 'string' (default) | 'mppt'
    userSettings: null
  };

  // 36 Inverters in order
  var ALL_INVERTERS = [];
  ["TX1", "TX2", "TX3"].forEach(function (tx) {
    for (var i = 1; i <= 12; i++) {
      ALL_INVERTERS.push(tx + "-" + (i < 10 ? "0" + i : i));
    }
  });

  /* -------------------------------------------------------------------------
   * INITIALIZATION
   * ----------------------------------------------------------------------- */
  document.addEventListener("DOMContentLoaded", function () {
    initClock();
    initControls();
    initInverterTowersSkeleton();
    initMap();
    startKioskLoop();
    connectWebSocket();
    fetchInitialData();
  });

  /* -------------------------------------------------------------------------
   * 1. WALL CLOCK
   * ----------------------------------------------------------------------- */
  function initClock() {
    function tick() {
      var now = new Date();
      var hh = String(now.getHours()).padStart(2, "0");
      var mm = String(now.getMinutes()).padStart(2, "0");
      var ss = String(now.getSeconds()).padStart(2, "0");
      var clockEl = document.getElementById("noc-wall-clock");
      if (clockEl) clockEl.textContent = hh + ":" + mm + ":" + ss;

      var dateEl = document.getElementById("noc-wall-date");
      if (dateEl) {
        var dd = String(now.getDate()).padStart(2, "0");
        var mo = String(now.getMonth() + 1).padStart(2, "0");
        var yyyy = now.getFullYear();
        dateEl.textContent = dd + "/" + mo + "/" + yyyy;
      }
    }
    tick();
    setInterval(tick, 1000);
  }

  /* -------------------------------------------------------------------------
   * 2. CONTROLS & 30-SECOND AUTO-ROTATION KIOSK
   * ----------------------------------------------------------------------- */
  function initControls() {
    // View Switchers
    var btnOverview = document.getElementById("noc-btn-view-overview");
    var btnMap = document.getElementById("noc-btn-view-map");
    
    if (btnOverview) {
      btnOverview.addEventListener("click", function () {
        switchView("overview");
      });
    }
    if (btnMap) {
      btnMap.addEventListener("click", function () {
        switchView("map");
      });
    }

    // Toggle Pause/Resume
    var btnPause = document.getElementById("noc-btn-toggle-rotate");
    if (btnPause) {
      btnPause.addEventListener("click", function () {
        toggleKioskPause();
      });
    }

    // AC Alert Settings Modal
    var btnSettings = document.getElementById("noc-btn-settings");
    if (btnSettings) {
      btnSettings.addEventListener("click", function () {
        openNocSettingsModal();
      });
    }
    var btnSaveV2 = document.getElementById("v2-btn-save-settings");
    if (btnSaveV2) {
      btnSaveV2.addEventListener("click", saveNocSettings);
    }
    ["v2-cfg-ac-drop-pct", "v2-cfg-ac-crit-passes", "v2-cfg-ac-tg"].forEach(function (id) {
      var inp = document.getElementById(id);
      if (inp) {
        inp.addEventListener("input", updateV2AcPreview);
        inp.addEventListener("change", updateV2AcPreview);
      }
    });
    var settingsOverlay = document.getElementById("noc-settings-modal");
    if (settingsOverlay) {
      settingsOverlay.addEventListener("click", function (ev) {
        if (ev.target === settingsOverlay) closeNocSettingsModal();
      });
    }

    // Fullscreen Toggle
    var btnFull = document.getElementById("noc-btn-fullscreen");
    if (btnFull) {
      btnFull.addEventListener("click", function () {
        if (!document.fullscreenElement) {
          document.documentElement.requestFullscreen().catch(function () {});
        } else {
          document.exitFullscreen().catch(function () {});
        }
      });
    }

    // Map follows fullscreen on/off (size changes without a window resize on some browsers)
    document.addEventListener("fullscreenchange", function () {
      setTimeout(function () {
        if (state.mapInstance) { state.mapInstance.measure(); state.mapInstance.apply(); }
      }, 150);
    });

    // Map Quick Zoom Buttons
    var mapZoomIn = document.getElementById("map-zoom-in");
    var mapZoomOut = document.getElementById("map-zoom-out");
    var mapZoomFit = document.getElementById("map-zoom-fit");

    if (mapZoomIn) mapZoomIn.addEventListener("click", function () {
      if (state.mapInstance) state.mapInstance.zoomTo(state.mapInstance.k * 1.35);
    });
    if (mapZoomOut) mapZoomOut.addEventListener("click", function () {
      if (state.mapInstance) state.mapInstance.zoomTo(state.mapInstance.k / 1.35);
    });
    if (mapZoomFit) mapZoomFit.addEventListener("click", function () {
      if (state.mapInstance) state.mapInstance.fitAll();
    });
  }

  function startKioskLoop() {
    if (state.kioskTimer) clearInterval(state.kioskTimer);
    state.kioskSecondsLeft = state.kioskDuration;
    updateKioskProgressUI();

    state.kioskTimer = setInterval(function () {
      if (state.isPaused) return;

      state.kioskSecondsLeft--;
      if (state.kioskSecondsLeft <= 0) {
        // Toggle view
        var nextView = state.currentView === "overview" ? "map" : "overview";
        switchView(nextView, true);
        state.kioskSecondsLeft = state.kioskDuration;
      }
      updateKioskProgressUI();
    }, 1000);
  }

  function toggleKioskPause(forcePause) {
    if (forcePause !== undefined) {
      state.isPaused = forcePause;
    } else {
      state.isPaused = !state.isPaused;
    }

    var btn = document.getElementById("noc-btn-toggle-rotate");
    var icon = document.getElementById("noc-icon-pause");
    var text = document.getElementById("noc-text-pause");
    var pill = document.getElementById("noc-kiosk-pill");

    if (state.isPaused) {
      if (btn) btn.classList.add("paused");
      if (text) text.textContent = "RIPRENDI";
      if (icon) icon.setAttribute("data-lucide", "play");
      if (pill) pill.classList.add("paused");
      var label = document.getElementById("noc-kiosk-label");
      if (label) label.textContent = "ROTAZIONE IN PAUSA";
    } else {
      if (btn) btn.classList.remove("paused");
      if (text) text.textContent = "PAUSA";
      if (icon) icon.setAttribute("data-lucide", "pause");
      if (pill) pill.classList.remove("paused");
    }
    if (window.lucide) window.lucide.createIcons();
  }

  function updateKioskProgressUI() {
    if (state.isPaused) return;

    var pct = ((state.kioskDuration - state.kioskSecondsLeft) / state.kioskDuration) * 100;
    var circle = document.getElementById("kiosk-circle-progress");
    if (circle) {
      circle.setAttribute("stroke-dasharray", pct + ", 100");
    }

    var label = document.getElementById("noc-kiosk-label");
    if (label) {
      var target = state.currentView === "overview" ? "MAPPA" : "PANORAMICA";
      label.textContent = target + " TRA " + state.kioskSecondsLeft + "s";
    }
  }

  function switchView(targetView, fromAutoRotation) {
    state.currentView = targetView;

    var btnOverview = document.getElementById("noc-btn-view-overview");
    var btnMap = document.getElementById("noc-btn-view-map");
    var soloIcon = document.getElementById("map-solo-btn-icon");

    if (targetView === "overview") {
      document.body.classList.remove("view-map-only");
      if (btnOverview) btnOverview.classList.add("active");
      if (btnMap) btnMap.classList.remove("active");
      if (soloIcon) soloIcon.setAttribute("data-lucide", "maximize-2");
    } else {
      document.body.classList.add("view-map-only");
      if (btnOverview) btnOverview.classList.remove("active");
      if (btnMap) btnMap.classList.add("active");
      if (soloIcon) soloIcon.setAttribute("data-lucide", "minimize-2");
    }

    // Give map container time to establish layout dimensions
    setTimeout(function () {
      if (state.mapInstance) {
        state.mapInstance.measure();
        state.mapInstance.fitAll();
        drawMapSpotBeacons();
      }
    }, 60);

    // If switched manually, reset timer countdown
    if (!fromAutoRotation) {
      state.kioskSecondsLeft = state.kioskDuration;
      updateKioskProgressUI();
    }

    if (window.lucide) window.lucide.createIcons();
  }

  window.toggleMapSoloView = function () {
    var next = state.currentView === "map" ? "overview" : "map";
    switchView(next);
  };

  window.switchToMapAndFilterIssues = function () {
    toggleKioskPause(true); // pause so operator can inspect
    switchView("map");
    setTimeout(function () {
      mapPresetZoom("issues");
    }, 150);
  };

  /* -------------------------------------------------------------------------
   * 3. INVERTER VERTICAL LED TOWERS MATRIX (36 INVERTERS) & DC TELEMETRY
   * ----------------------------------------------------------------------- */
  function isDaylight() {
    var h = new Date().getHours();
    return h >= 6 && h < 20;
  }

  function getInverterDcTelemetry(invId) {
    if (!invId) return { mppts: [], totalStrings: 0, totalDcA: null, avgDcA: null };
    var normId = invId.replace("TX1-", "TX1-INV").replace("TX2-", "TX2-INV").replace("TX3-", "TX3-INV");
    var surveyed = state.surveyedState || {};
    var inverters = surveyed.inverters || {};
    var mpptsMap = surveyed.mppts || {};
    var stringsMap = surveyed.strings || {};

    var invData = inverters[normId] || inverters[invId] || inverters[invId.replace("-INV", "-")] || {};

    // 1. High-precision real physical string telemetry if present
    var rawStrings = invData.strings_telemetry ||
      (surveyed.string_telemetry && surveyed.string_telemetry.inverters &&
       (surveyed.string_telemetry.inverters[invId] ||
        surveyed.string_telemetry.inverters[normId] ||
        surveyed.string_telemetry.inverters[invId.replace("TX1-INV", "TX1-").replace("TX2-INV", "TX2-").replace("TX3-INV", "TX3-")] ||
        surveyed.string_telemetry.inverters[normId.replace("TX1-INV", "TX1-").replace("TX2-INV", "TX2-").replace("TX3-INV", "TX3-")])) || [];

    if (rawStrings && rawStrings.length > 0) {
      var mpptBuckets = {};
      rawStrings.forEach(function (st) {
        var mNum = st.mppt;
        if (!mpptBuckets[mNum]) {
          mpptBuckets[mNum] = {
            key: normId + "-MPPT" + (mNum < 10 ? "0" + mNum : mNum),
            num: mNum,
            label: "MPPT " + (mNum < 10 ? "0" + mNum : mNum),
            v: 0,
            status: "green",
            stringsCount: 0,
            strings: []
          };
        }
        var b = mpptBuckets[mNum];
        b.v += (st.current || 0);
        b.stringsCount++;
        if (st.status === "disconnected") b.status = "red";
        else if (st.status === "under_observation" && b.status !== "red") b.status = "yellow";

        b.strings.push({
          key: normId + "-STR" + (st.position < 10 ? "0" + st.position : st.position),
          num: st.position,
          code: st.string_code,
          label: st.is_reserve ? "RISERVA (" + st.input_letter + ")" : ("STR " + st.string_code + " [" + st.input_letter + "]"),
          perStringA: st.current,
          inverterAvgA: st.inverter_avg,
          ratio: st.ratio,
          isReserve: st.is_reserve,
          status: st.status === "normal" ? "green" : (st.status === "disconnected" ? "red" : (st.status === "under_observation" ? "yellow" : "grey")),
          note: st.diagnosis,
          mpptKey: normId + "-MPPT" + (mNum < 10 ? "0" + mNum : mNum)
        });
      });

      var mpptsList = Object.keys(mpptBuckets).map(function (k) {
        var it = mpptBuckets[k];
        it.v = parseFloat(it.v.toFixed(2));
        return it;
      });
      mpptsList.sort(function (a, b) { return a.num - b.num; });

      var totA = mpptsList.reduce(function (sum, m) { return sum + m.v; }, 0);
      var activeStrings = rawStrings.filter(function (s) { return !s.is_reserve; });
      var avgA = activeStrings.length > 0 ? (totA / activeStrings.length) : (invData.dc_v != null ? invData.dc_v : null);

      return {
        normId: normId,
        invId: invId,
        invData: invData,
        mppts: mpptsList,
        strings: rawStrings,
        totalStrings: rawStrings.length,
        activeStringsCount: activeStrings.length,
        totalDcA: parseFloat(totA.toFixed(1)),
        avgDcA: avgA != null ? parseFloat(avgA.toFixed(2)) : null
      };
    }

    // 2. Standard surveyed fallback
    var mppts = [];
    Object.keys(mpptsMap).forEach(function (key) {
      if (key.indexOf(normId + "-MPPT") === 0 || key.indexOf(invId + "-MPPT") === 0) {
        var item = mpptsMap[key] || {};
        var mNum = parseInt(key.split("-MPPT")[1], 10) || 0;
        mppts.push({
          key: key,
          num: mNum,
          label: "MPPT " + (mNum < 10 ? "0" + mNum : mNum),
          v: item.v != null ? item.v : null,
          exp: item.exp,
          status: item.status || "green",
          stringsCount: item.strings || 2,
          perStringA: item.per_string_a,
          note: item.note || "",
          openCircuit: !!item.open_circuit,
          singleStringLoss: !!item.single_string_loss,
          strings: []
        });
      }
    });
    mppts.sort(function (a, b) { return a.num - b.num; });

    var totalStrings = 0;
    Object.keys(stringsMap).forEach(function (sKey) {
      if (sKey.indexOf(normId + "-STR") === 0 || sKey.indexOf(invId + "-STR") === 0) {
        totalStrings++;
        var sItem = stringsMap[sKey] || {};
        var sNum = parseInt(sKey.split("-STR")[1], 10) || 0;
        var strObj = {
          key: sKey,
          num: sNum,
          label: "STR " + (sNum < 10 ? "0" + sNum : sNum),
          perStringA: sItem.per_string_a,
          mpptA: sItem.mppt_a,
          status: sItem.status || "green",
          note: sItem.note || "",
          mpptKey: sItem.mppt
        };
        var matched = mppts.find(function (m) {
          return m.key === sItem.mppt || (sItem.mppt && m.num === parseInt(sItem.mppt.split("-MPPT")[1], 10));
        });
        if (matched) matched.strings.push(strObj);
      }
    });

    mppts.forEach(function (m) {
      m.strings.sort(function (a, b) { return a.num - b.num; });
    });

    var totalDcA = invData.dc_total_a;
    if (totalDcA == null) {
      var sum = 0, count = 0;
      mppts.forEach(function (m) {
        if (typeof m.v === "number") { sum += m.v; count++; }
      });
      if (count > 0) totalDcA = parseFloat(sum.toFixed(1));
    }
    var avgDcA = invData.dc_v != null ? parseFloat(invData.dc_v.toFixed(1)) : null;

    return {
      normId: normId,
      invId: invId,
      invData: invData,
      mppts: mppts,
      strings: [],
      totalStrings: totalStrings,
      activeStringsCount: totalStrings,
      totalDcA: totalDcA,
      avgDcA: avgDcA
    };
  }

  function buildDcMultilineTitle(invId, invData) {
    var dc = getInverterDcTelemetry(invId);
    var header = "Inverter " + invId + " — Dettaglio Correnti DC";
    if (dc.avgDcA != null) {
      header += "\nMedia MPPT: " + dc.avgDcA.toFixed(1) + " A • Totale DC: " + (dc.totalDcA != null ? dc.totalDcA.toFixed(1) + " A" : "-- A");
    }
    if (!dc.mppts || dc.mppts.length === 0) {
      return header + (invData && invData.dc_v != null ? "\nDC: " + invData.dc_v.toFixed(1) + "A" : "");
    }

    var lines = [header, "--------------------------------------------------"];
    dc.mppts.forEach(function (m) {
      var mVal = m.v != null ? m.v.toFixed(1) + " A" : "--";
      var strParts = m.strings.map(function (s) {
        return s.label.replace("STR ", "S") + ": " + (s.perStringA != null ? s.perStringA.toFixed(1) + "A" : "--");
      });
      var strDesc = strParts.length > 0 ? " (" + strParts.join(", ") + ")" : " (" + m.stringsCount + " str)";
      var flag = m.status === "red" ? " [CRITICO]" : (m.status === "yellow" ? " [ATTENZIONE]" : "");
      lines.push("• " + m.label + ": " + mVal + strDesc + flag);
    });
    return lines.join("\n");
  }

  function escHtml(str) {
    if (str == null) return "";
    return String(str)
      .replace(/&/g, "&amp;")
      .replace(/</g, "&lt;")
      .replace(/>/g, "&gt;")
      .replace(/"/g, "&quot;")
      .replace(/'/g, "&#39;");
  }

  function getInverterDataById(invId) {
    var invs = state.surveyedState && state.surveyedState.inverters;
    if (!invs || !invId) return {};
    var normId = invId.replace("TX1-", "TX1-INV").replace("TX2-", "TX2-INV").replace("TX3-", "TX3-INV");
    return invs[invId] || invs[normId] || invs[invId.replace("TX", "TX-INV")] || {};
  }

  function doesReasonMatchMetric(reason, focusMetric) {
    if (!reason || !focusMetric) return false;
    var t = reason.type || "";
    var title = reason.title || "";
    if (focusMetric === "dc") {
      return t === "dc" || t === "mppt_open" || t === "mppt_loss" || t === "string_obs" || (t === "problem" && /DC|MPPT|STR/i.test(title));
    }
    if (focusMetric === "ac") {
      return t === "ac" || (t === "problem" && /\bAC\b|POTENZA/i.test(title));
    }
    if (focusMetric === "pr") {
      return t === "pr" || (t === "problem" && /\bPR\b/i.test(title));
    }
    if (focusMetric === "temp") {
      return t === "temp" || (t === "problem" && /TEMP/i.test(title));
    }
    if (focusMetric === "iso") {
      return t === "iso" || (t === "problem" && /ISO/i.test(title));
    }
    return false;
  }

  function buildTooltipErrorBannerHtml(invId, invData, focusMetric) {
    var reasons = getInverterWarningReasons(invId, invData).slice();
    if (!reasons.length) {
      return { html: "", hasCrit: false, hasWarn: false, count: 0 };
    }

    reasons.sort(function (a, b) {
      var aMatch = doesReasonMatchMetric(a, focusMetric) ? 1 : 0;
      var bMatch = doesReasonMatchMetric(b, focusMetric) ? 1 : 0;
      if (aMatch !== bMatch) return bMatch - aMatch;
      var aSev = a.severity === "red" ? 0 : 1;
      var bSev = b.severity === "red" ? 0 : 1;
      return aSev - bSev;
    });

    var hasCrit = reasons.some(function (r) { return r.severity === "red"; });
    var hasWarn = reasons.some(function (r) { return r.severity === "yellow"; });
    var shown = reasons.slice(0, 4);
    var extra = reasons.length - shown.length;

    var cardsHtml = shown.map(function (r) {
      var boxCls = r.severity === "red" ? "crit" : "warn";
      var iconName = r.icon || (r.severity === "red" ? "alert-octagon" : "alert-triangle");
      return '<div class="dc-tt-alert-box ' + boxCls + '">' +
        '<div class="dc-tt-alert-title">' +
          '<i data-lucide="' + escHtml(iconName) + '" style="width:13px; height:13px; flex-shrink:0;"></i>' +
          '<span>' + escHtml(r.title) + '</span>' +
        '</div>' +
        (r.desc ? '<div class="dc-tt-alert-desc">' + escHtml(r.desc) + '</div>' : '') +
      '</div>';
    }).join("");

    if (extra > 0) {
      cardsHtml += '<div class="dc-tt-alert-more">+' + extra + ' altri avvisi attivi &mdash; clicca sull\'inverter per tutti i dettagli</div>';
    }

    return {
      html: '<div class="dc-tt-alerts">' + cardsHtml + '</div>',
      hasCrit: hasCrit,
      hasWarn: hasWarn,
      count: reasons.length
    };
  }

  var dcTipHideTimer = null;
  var dcTipHideFinishTimer = null;
  var activeTipInvId = null;
  var activeTipMetric = "dc";

  function showDcStringsTooltip(e, invId) {
    showInverterTooltip(e, invId, "dc");
  }

  function showInverterTooltip(e, invId, focusMetric) {
    if (dcTipHideTimer) {
      clearTimeout(dcTipHideTimer);
      dcTipHideTimer = null;
    }
    if (dcTipHideFinishTimer) {
      clearTimeout(dcTipHideFinishTimer);
      dcTipHideFinishTimer = null;
    }

    var metric = focusMetric || "dc";
    activeTipInvId = invId;
    activeTipMetric = metric;

    var tip = document.getElementById("dc-string-tooltip");
    if (!tip) {
      tip = document.createElement("div");
      tip.id = "dc-string-tooltip";
      tip.className = "noc-dc-tooltip";
      document.body.appendChild(tip);
    }

    tip.onmouseenter = function () {
      if (dcTipHideTimer) {
        clearTimeout(dcTipHideTimer);
        dcTipHideTimer = null;
      }
      if (dcTipHideFinishTimer) {
        clearTimeout(dcTipHideFinishTimer);
        dcTipHideFinishTimer = null;
      }
    };
    tip.onmouseleave = function () {
      scheduleHideDcStringsTooltip();
    };

    var invData = getInverterDataById(invId);
    var alertInfo = buildTooltipErrorBannerHtml(invId, invData, metric);
    var isOffline = !!invData.comms_lost;
    var hasCrit = isOffline || alertInfo.hasCrit || invData.status === "red";
    var hasWarn = !hasCrit && (alertInfo.hasWarn || invData.status === "yellow");

    tip.classList.remove("has-crit", "has-warn");
    if (hasCrit) {
      tip.classList.add("has-crit");
    } else if (hasWarn) {
      tip.classList.add("has-warn");
    }

    if (metric === "dc") {
      var dc = getInverterDcTelemetry(invId);
      var avgStr = dc.avgDcA != null ? dc.avgDcA.toFixed(1) + " A" : "--";
      var totStr = dc.totalDcA != null ? dc.totalDcA.toFixed(1) + " A" : "--";
      var viewMode = state.tooltipDcView || "string";
      var contentHtml = "";

      if (viewMode === "string") {
        // High-precision physical string view (DEFAULT)
        if (dc.strings && dc.strings.length > 0) {
          contentHtml = '<div class="dc-tt-str-grid">' +
            dc.strings.map(function (s) {
              var sVal = s.is_reserve ? "0.0 A" : (s.current != null ? s.current.toFixed(1) + " A" : "--");
              var sLabel = s.is_reserve ? "R" : s.string_code;
              var inpBadge = (s.mppt < 10 ? "0" + s.mppt : s.mppt) + s.input_letter;
              var cls = (s.is_reserve || s.status === "offline") ? "grey" : (s.status === "disconnected" ? "crit" : (s.status === "under_observation" ? "warn" : ""));
              return '<div class="dc-tt-str-item ' + cls + '">' +
                '<div class="dc-tt-str-badge"><span class="code">' + escHtml(sLabel) + '</span><span class="inp">' + escHtml(inpBadge) + '</span></div>' +
                '<span class="dc-tt-str-val ' + cls + '">' + escHtml(sVal) + '</span>' +
              '</div>';
            }).join('') +
          '</div>';
        } else if (dc.mppts && dc.mppts.length > 0) {
          // Fallback: extract strings from MPPT items
          var allStrs = [];
          dc.mppts.forEach(function (m) {
            if (m.strings) allStrs = allStrs.concat(m.strings);
          });
          if (allStrs.length > 0) {
            contentHtml = '<div class="dc-tt-str-grid">' +
              allStrs.map(function (s) {
                var sVal = s.perStringA != null ? s.perStringA.toFixed(1) + " A" : "--";
                var sLabel = s.code || s.label.replace("STR ", "S");
                var cls = s.status === "red" ? "crit" : (s.status === "yellow" ? "warn" : "");
                return '<div class="dc-tt-str-item ' + cls + '">' +
                  '<div class="dc-tt-str-badge"><span class="code">' + escHtml(sLabel) + '</span></div>' +
                  '<span class="dc-tt-str-val ' + cls + '">' + escHtml(sVal) + '</span>' +
                '</div>';
              }).join('') +
            '</div>';
          } else {
            contentHtml = '<div style="font-size:0.75rem; color:var(--text-secondary); text-align:center; padding:0.5rem;">Caricamento dettaglio stringhe in corso...</div>';
          }
        } else {
          contentHtml = '<div style="font-size:0.75rem; color:var(--text-secondary); text-align:center; padding:0.5rem;">Caricamento dettaglio stringhe in corso...</div>';
        }
      } else {
        // 12 MPPT Channel View
        if (dc.mppts && dc.mppts.length > 0) {
          contentHtml = '<div class="dc-tt-grid">' +
            dc.mppts.map(function (m) {
              var valStr = m.v != null ? m.v.toFixed(1) + " A" : "--";
              var strShort = m.strings.map(function (s) {
                var sLabel = s.isReserve ? "R" : (s.code ? s.code : s.label.replace("STR ", "S"));
                var sVal = s.isReserve ? "0A" : (s.perStringA != null ? s.perStringA.toFixed(1) + "A" : "--");
                return sLabel + ":" + sVal;
              }).join("  ");
              var cls = m.status === "red" ? "crit" : (m.status === "yellow" ? "warn" : "");
              return '<div class="dc-tt-item ' + cls + '">' +
                '<div><span class="dc-tt-mppt">' + escHtml(m.label) + '</span>' + (strShort ? '<span class="dc-tt-strings">' + escHtml(strShort) + '</span>' : '') + '</div>' +
                '<span class="dc-tt-val">' + escHtml(valStr) + '</span>' +
              '</div>';
            }).join('') +
          '</div>';
        } else {
          contentHtml = '<div style="font-size:0.75rem; color:var(--text-secondary); text-align:center; padding:0.5rem;">Caricamento dettaglio canali MPPT...</div>';
        }
      }

      tip.innerHTML =
        '<div class="dc-tt-head">' +
          '<div class="dc-tt-title">' +
            '<i data-lucide="zap" style="width:14px; height:14px; color:var(--cyan);"></i>' +
            '<span>' + escHtml(invId) + ' &bull; ' + (viewMode === "string" ? "STRINGHE DC (24)" : "CANALI MPPT (12)") + '</span>' +
          '</div>' +
          '<div class="dc-tt-switch">' +
            '<button class="dc-tt-btn ' + (viewMode === "string" ? "active" : "") + '" onclick="switchTooltipDcView(\'string\', \'' + escHtml(invId) + '\', event)">STRINGHE</button>' +
            '<button class="dc-tt-btn ' + (viewMode === "mppt" ? "active" : "") + '" onclick="switchTooltipDcView(\'mppt\', \'' + escHtml(invId) + '\', event)">MPPT (12)</button>' +
          '</div>' +
        '</div>' +
        alertInfo.html +
        '<div class="dc-tt-stats" style="margin-bottom:0.2rem;">Media: ' + avgStr + ' &bull; Totale: ' + totStr + '</div>' +
        contentHtml +
        '<div class="dc-tt-footer">Clicca sull\'inverter per aprire la telemetria diagnostica approfondita</div>';
    } else {
      var metricTitleMap = {
        pr: "PERFORMANCE RATIO (PR)",
        temp: "TEMPERATURA INVERTER",
        ac: "POTENZA AC",
        iso: "ISOLAMENTO DC"
      };
      var chipCls = isOffline ? "grey" : (hasCrit ? "crit" : (hasWarn ? "warn" : "ok"));
      var chipLbl = isOffline ? "OFFLINE" : (hasCrit ? "CRITICO" : (hasWarn ? "ATTENZIONE" : "REGOLARE"));

      var kpis = [
        { key: "pr", lbl: "PR", val: invData.pr_v != null ? invData.pr_v.toFixed(1) + "%" : "--", st: isOffline ? "grey" : (invData.pr || "green") },
        { key: "temp", lbl: "T", val: invData.temp_v != null ? invData.temp_v.toFixed(1) + "°C" : "--", st: isOffline ? "grey" : (invData.temp || "green") },
        { key: "dc", lbl: "DC", val: invData.dc_v != null ? invData.dc_v.toFixed(1) + " A" : "--", st: isOffline ? "grey" : (invData.dc || "green") },
        { key: "ac", lbl: "AC", val: invData.ac_v != null ? (invData.ac_v / 1000).toFixed(1) + " kW" : "--", st: isOffline ? "grey" : (invData.ac || "green") },
        { key: "iso", lbl: "ISO", val: invData.iso_v != null ? invData.iso_v.toFixed(0) + " kΩ" : "--", st: isOffline ? "grey" : (invData.iso || "green") }
      ];

      var kpiStripHtml = '<div class="dc-tt-kpi-strip">' +
        kpis.map(function (k) {
          return '<div class="dc-tt-kpi-pill st-' + escHtml(k.st) + (k.key === metric ? ' focused' : '') + '">' +
            '<span class="dc-tt-kpi-lbl">' + k.lbl + '</span>' +
            '<span class="dc-tt-kpi-val">' + escHtml(k.val) + '</span>' +
          '</div>';
        }).join("") +
      '</div>';

      var bodyAlertsHtml = alertInfo.count > 0
        ? alertInfo.html
        : '<div class="dc-tt-alerts">' +
            '<div class="dc-tt-alert-box ok">' +
              '<div class="dc-tt-alert-title">' +
                '<i data-lucide="check-circle-2" style="width:13px; height:13px; flex-shrink:0;"></i>' +
                '<span>Tutti i parametri nella norma</span>' +
              '</div>' +
              '<div class="dc-tt-alert-desc">Nessuna anomalia attiva rilevata su questo inverter.</div>' +
            '</div>' +
          '</div>';

      tip.innerHTML =
        '<div class="dc-tt-head">' +
          '<div class="dc-tt-title">' +
            '<i data-lucide="activity" style="width:14px; height:14px; color:var(--cyan);"></i>' +
            '<span>' + escHtml(invId) + ' &bull; ' + (metricTitleMap[metric] || "TELEMETRIA") + '</span>' +
          '</div>' +
          '<span class="dc-tt-status-chip ' + chipCls + '">' + chipLbl + '</span>' +
        '</div>' +
        kpiStripHtml +
        bodyAlertsHtml +
        '<div class="dc-tt-footer">Clicca sull\'inverter per aprire la telemetria diagnostica approfondita</div>';
    }

    var anchorEl = null;
    if (e && e.currentTarget && e.currentTarget.classList &&
        (e.currentTarget.classList.contains("led-bar-segment") || e.currentTarget.classList.contains("tower-power-val"))) {
      anchorEl = e.currentTarget;
    } else {
      anchorEl = document.getElementById("led-" + metric + "-" + invId) || document.getElementById("tower-" + invId);
    }

    tip.style.display = "flex";
    positionDcTooltip(e, anchorEl);
    requestAnimationFrame(function () {
      tip.classList.add("visible");
    });
    if (window.lucide) window.lucide.createIcons();
  }

  function positionDcTooltip(e, targetEl) {
    var tip = document.getElementById("dc-string-tooltip");
    if (!tip || tip.style.display === "none") return;

    var el = targetEl || (e ? e.currentTarget : null);
    var rect = el && el.getBoundingClientRect ? el.getBoundingClientRect() : null;

    var tipWidth = tip.offsetWidth || 440;
    var tipHeight = tip.offsetHeight || 300;

    var left = 0, top = 0;
    if (rect) {
      left = rect.left + (rect.width / 2) - (tipWidth / 2);
      if (rect.top - tipHeight - 12 > 10) {
        top = rect.top - tipHeight - 12;
      } else {
        top = rect.bottom + 12;
      }
    } else if (e) {
      left = e.clientX - (tipWidth / 2);
      top = e.clientY - tipHeight - 16;
    }

    var pad = 12;
    if (left < pad) left = pad;
    if (left + tipWidth > window.innerWidth - pad) {
      left = window.innerWidth - tipWidth - pad;
    }
    if (top < pad) top = pad;
    if (top + tipHeight > window.innerHeight - pad) {
      top = window.innerHeight - tipHeight - pad;
    }

    tip.style.left = Math.round(left) + "px";
    tip.style.top = Math.round(top) + "px";
  }

  function scheduleHideDcStringsTooltip() {
    if (dcTipHideTimer) clearTimeout(dcTipHideTimer);
    dcTipHideTimer = setTimeout(function () {
      hideDcStringsTooltip();
    }, 280);
  }

  function hideDcStringsTooltip() {
    var tip = document.getElementById("dc-string-tooltip");
    if (!tip) return;
    tip.classList.remove("visible");
    if (dcTipHideFinishTimer) clearTimeout(dcTipHideFinishTimer);
    dcTipHideFinishTimer = setTimeout(function () {
      if (!tip.classList.contains("visible")) {
        tip.style.display = "none";
      }
      dcTipHideFinishTimer = null;
    }, 150);
  }

  function initInverterTowersSkeleton() {
    ["TX1", "TX2", "TX3"].forEach(function (tx) {
      var container = document.getElementById("towers-" + tx.toLowerCase());
      if (!container) return;
      container.innerHTML = "";

      for (var i = 1; i <= 12; i++) {
        var num = i < 10 ? "0" + i : String(i);
        var invId = tx + "-" + num;

        var tower = document.createElement("div");
        tower.className = "inverter-tower";
        tower.id = "tower-" + invId;
        tower.dataset.inverterId = invId;

        tower.innerHTML =
          '<div class="tower-top">' +
            '<span class="tower-id">' + num + '</span>' +
            '<span class="tower-status-dot green" id="dot-' + invId + '"></span>' +
          '</div>' +
          '<div class="vertical-led-ladder">' +
            '<div class="led-bar-segment green" id="led-pr-' + invId + '"><span class="led-seg-label">PR</span></div>' +
            '<div class="led-bar-segment green" id="led-temp-' + invId + '"><span class="led-seg-label">T</span></div>' +
            '<div class="led-bar-segment green" id="led-dc-' + invId + '"><span class="led-seg-label">DC</span></div>' +
            '<div class="led-bar-segment green" id="led-ac-' + invId + '"><span class="led-seg-label">AC</span></div>' +
            '<div class="led-bar-segment green" id="led-iso-' + invId + '"><span class="led-seg-label">ISO</span></div>' +
          '</div>' +
          '<div class="tower-load-track">' +
            '<div class="tower-load-fill" id="fill-' + invId + '" style="height: 0%"></div>' +
          '</div>' +
          '<span class="tower-power-val" id="kw-' + invId + '">-- kW</span>';

        // Attach single custom NOC hover tooltip to all inverter metrics & kW label (no native browser title popups)
        var hoverTargets = [
          { sel: "#led-pr-" + invId, m: "pr" },
          { sel: "#led-temp-" + invId, m: "temp" },
          { sel: "#led-dc-" + invId, m: "dc" },
          { sel: "#led-ac-" + invId, m: "ac" },
          { sel: "#led-iso-" + invId, m: "iso" },
          { sel: "#kw-" + invId, m: "ac" }
        ];
        hoverTargets.forEach(function (ht) {
          var el = tower.querySelector(ht.sel);
          if (!el) return;
          el.style.cursor = "pointer";
          el.addEventListener("mouseenter", (function (id, metric) {
            return function (e) { showInverterTooltip(e, id, metric); };
          })(invId, ht.m));
          el.addEventListener("mouseleave", function () {
            scheduleHideDcStringsTooltip();
          });
        });

        tower.addEventListener("click", (function (id) {
          return function () {
            openInverterModal(id);
          };
        })(invId));

        container.appendChild(tower);
      }
    });
  }

  function updateInverterTowers(invertersData) {
    if (!invertersData) return;

    var txTotals = {
      TX1: { kw: 0, online: 0, offline: 0, alarms: 0 },
      TX2: { kw: 0, online: 0, offline: 0, alarms: 0 },
      TX3: { kw: 0, online: 0, offline: 0, alarms: 0 }
    };

    ALL_INVERTERS.forEach(function (invId) {
      // Find matching inverter in data (support TX1-01 or TX1-INV01)
      var d = invertersData[invId] || invertersData[invId.replace("TX", "TX-INV")] || invertersData[invId.replace("TX1-", "TX1-INV").replace("TX2-", "TX2-INV").replace("TX3-", "TX3-INV")] || {};
      
      var tx = invId.split("-")[0];
      var tower = document.getElementById("tower-" + invId);
      if (!tower) return;

      var isOffline = !!d.comms_lost;
      var status = d.status || "green";
      tower.className = "inverter-tower " + (isOffline ? "status-offline" : ("status-" + status));

      // Status Dot
      var dot = document.getElementById("dot-" + invId);
      if (dot) dot.className = "tower-status-dot " + (isOffline ? "red" : status);

      // LED Ladder Segments (native browser titles removed; custom NOC tooltip handles all metrics)
      setLedSegment("led-pr-" + invId, d.pr);
      setLedSegment("led-temp-" + invId, d.temp);
      setLedSegment("led-dc-" + invId, d.dc);
      setLedSegment("led-ac-" + invId, d.ac);
      setLedSegment("led-iso-" + invId, d.iso);

      // Power Bar & KW
      var acWatts = d.ac_v || 0;
      var acKw = acWatts > 1000 ? Math.round(acWatts / 1000) : Math.round(acWatts);
      var pct = isOffline ? 0 : Math.min(100, Math.round((acKw / 185) * 100)); // 185kW nominal capacity

      var fill = document.getElementById("fill-" + invId);
      if (fill) fill.style.height = pct + "%";

      var kwEl = document.getElementById("kw-" + invId);
      if (kwEl) kwEl.textContent = isOffline ? "OFF" : (acKw + " kW");

      if (txTotals[tx]) {
        if (isOffline) {
          txTotals[tx].offline++;
        } else {
          txTotals[tx].kw += acKw;
          txTotals[tx].online++;
          if (status === "red" || status === "yellow") txTotals[tx].alarms++;
        }
      }
    });

    // Update Substation Headers & Offline Badges
    var totalOnline = 0, totalOffline = 0, totalAlarms = 0;
    var offlineTxList = [];
    ["TX1", "TX2", "TX3"].forEach(function (tx) {
      var stats = txTotals[tx];
      if (!stats) return;
      totalOnline += stats.online;
      totalOffline += stats.offline;
      totalAlarms += stats.alarms;

      var subBlock = document.getElementById("substation-" + tx.toLowerCase());
      var tel = document.getElementById("sub-telemetry-" + tx.toLowerCase());
      if (stats.online === 0 && stats.offline === 12) {
        offlineTxList.push(tx);
        if (subBlock) subBlock.classList.add("substation-offline");
        if (tel) tel.innerHTML = '<span class="sub-offline-pill">&#9888;&#65039; CABINA OFFLINE &bull; 0/12 Online</span>';
      } else {
        if (subBlock) subBlock.classList.remove("substation-offline");
        if (tel) {
          tel.textContent = stats.kw.toLocaleString() + " kW \u2022 " + stats.online + "/12 Online" +
            (stats.offline > 0 ? (" (" + stats.offline + " Offline)") : "");
        }
      }
    });

    // Update KPI Ribbon Inverters Online & Breakdown
    setText("kpi-inv-online", totalOnline);
    var invBreak = document.getElementById("kpi-inv-breakdown");
    if (invBreak) {
      if (totalOffline > 0) {
        invBreak.innerHTML = '<span class="badge-dot red"></span> ' + totalOnline + ' Operativi &bull; ' +
          totalOffline + ' Offline' + (offlineTxList.length ? (' (' + offlineTxList.join(', ') + ')') : '');
      } else {
        var dotCol = totalAlarms > 0 ? "yellow" : "green";
        invBreak.innerHTML = '<span class="badge-dot ' + dotCol + '"></span> ' + totalOnline + ' Operativi &bull; ' + totalAlarms + ' Avvisi';
      }
    }
  }

  function setLedSegment(id, status) {
    var seg = document.getElementById(id);
    if (!seg) return;
    var col = status || "green";
    seg.className = "led-bar-segment " + col;
    seg.removeAttribute("title");
  }

  /* -------------------------------------------------------------------------
   * 4. TRACKER TELEMETRY PANEL (STABLE MULTI-SOURCE NORMALIZATION)
   * ----------------------------------------------------------------------- */
  function updateTrackerPanel(trackersData, stateObj) {
    if (!trackersData) return;

    var counts = { AM: 0, WM: 0, MM: 0, NS: 0, total: 0 };
    var ncu = { 1: { ok: 0, tot: 0 }, 2: { ok: 0, tot: 0 }, 3: { ok: 0, tot: 0 } };
    var targetSum = 0, actualSum = 0, countAngles = 0;
    var deviatedList = [];

    // Normalize input: handles both Array (from WebSocket) and Object (from surveyed state)
    var items = [];
    if (Array.isArray(trackersData)) {
      items = trackersData;
    } else if (typeof trackersData === "object") {
      Object.keys(trackersData).forEach(function (k) {
        var obj = trackersData[k] || {};
        items.push(Object.assign({}, obj, { _key: k }));
      });
    }

    items.forEach(function (t) {
      if (!t) return;
      counts.total++;

      // Mode
      var mode = (t.mode || "AM").toUpperCase();
      if (counts[mode] !== undefined) counts[mode]++;
      else counts.AM++;

      // Extract Tracker Number e.g. "070" -> 70, or from "TRACKER 163" -> 163
      var trackerNum = null;
      if (t.tracker_no != null && String(t.tracker_no).trim() !== "") {
        trackerNum = parseInt(t.tracker_no, 10);
      } else if (t.tracker_id != null) {
        var m0 = String(t.tracker_id).match(/\d+/);
        if (m0) trackerNum = parseInt(m0[0], 10);
      } else if (t._key) {
        var m1 = String(t._key).match(/\d+/);
        if (m1) trackerNum = parseInt(m1[0], 10);
      }

      var trackerLabel = trackerNum != null ? "TRACKER " + trackerNum : (t._key || "TRACKER");

      // Extract NCU and TCU strings
      var ncuStr = t.ncu_id || t.ncu || "";
      var tcuStr = t.tcu_id || t.tcu || "";

      // Auto-assign NCU if not provided
      if (!ncuStr && trackerNum != null) {
        var ncuNum = trackerNum <= 123 ? 1 : (trackerNum <= 246 ? 2 : 3);
        ncuStr = "NCU " + (ncuNum < 10 ? "0" + ncuNum : ncuNum);
      }
      ncuStr = ncuStr.replace("_", " ");

      // Status / Alarm normalization with high stability
      var rawStatus = t.status || t.alarm || "green";
      var devVal = 0;
      if (t.target_angle != null && t.actual_angle != null) {
        devVal = Math.abs(t.actual_angle - t.target_angle);
      }
      var isTracking = (mode === "AM" || mode === "WM" || mode === "AUTO_TRACKING");
      var isHealthy = (rawStatus === "ok" || rawStatus === "green" || (isTracking && devVal < 5.0 && rawStatus !== "red"));
      var status = isHealthy ? "green" : (rawStatus === "red" || devVal >= 10.0 ? "red" : "yellow");

      // Bucket into NCU 1, 2, or 3
      var ncuIdx = 1;
      if (ncuStr.indexOf("2") !== -1 || (trackerNum != null && trackerNum > 123 && trackerNum <= 246)) {
        ncuIdx = 2;
      } else if (ncuStr.indexOf("3") !== -1 || (trackerNum != null && trackerNum > 246)) {
        ncuIdx = 3;
      }
      ncu[ncuIdx].tot++;
      if (status === "green") ncu[ncuIdx].ok++;

      // Angles & Deviations
      if (t.target_angle != null && t.actual_angle != null) {
        targetSum += t.target_angle;
        actualSum += t.actual_angle;
        countAngles++;

        var dev = Math.abs(t.actual_angle - t.target_angle);
        if (dev >= 5.0 || status === "yellow" || status === "red") {
          deviatedList.push({
            id: trackerLabel,
            trackerNum: trackerNum,
            ncu: ncuStr,
            tcu: tcuStr,
            fullCode: trackerLabel + (ncuStr ? " · " + ncuStr : "") + (tcuStr ? " / " + tcuStr : ""),
            dev: (t.actual_angle - t.target_angle).toFixed(1),
            target: t.target_angle.toFixed(1),
            actual: t.actual_angle.toFixed(1),
            status: status
          });
        }
      }
    });

    // Update Counts
    setText("trk-mode-am", counts.AM);
    setText("trk-mode-wm", counts.WM);
    setText("trk-mode-mm", counts.MM);
    setText("trk-mode-ns", counts.NS);
    setText("trk-mode-dev", deviatedList.length);
    setText("kpi-trk-auto", counts.AM);
    setText("trk-deviated-count", deviatedList.length);

    // Angles
    if (countAngles > 0) {
      var avgTarget = targetSum / countAngles;
      var avgActual = actualSum / countAngles;
      var avgDev = Math.abs(avgActual - avgTarget);

      setText("trk-target-angle", (avgTarget >= 0 ? "+" : "") + avgTarget.toFixed(1) + "°");
      setText("trk-actual-angle", (avgActual >= 0 ? "+" : "") + avgActual.toFixed(1) + "°");
      setText("trk-avg-deviation", (avgActual - avgTarget >= 0 ? "+" : "") + (avgActual - avgTarget).toFixed(1) + "°");

      var needle = document.getElementById("tracker-dial-needle");
      if (needle) {
        needle.style.transform = "rotate(" + avgActual.toFixed(0) + "deg)";
      }

      var badge = document.getElementById("trk-angle-deviation-badge");
      if (badge) {
        if (avgDev < 2.0) {
          badge.className = "badge-ok";
          badge.textContent = "SCARTO OTTIMALE (<2°)";
        } else {
          badge.className = "badge-warn";
          badge.textContent = "ATTENZIONE SCARTO (" + avgDev.toFixed(1) + "°)";
        }
      }
    }

    // NCUs counts (stable)
    setText("ncu-val-1", ncu[1].ok + " / " + (ncu[1].tot || 123));
    setText("ncu-val-2", ncu[2].ok + " / " + (ncu[2].tot || 123));
    setText("ncu-val-3", ncu[3].ok + " / " + (ncu[3].tot || 124));

    // Watchlist list with Tracker - NCU - TCU values
    var wList = document.getElementById("trk-watchlist-items");
    if (wList) {
      if (deviatedList.length === 0) {
        wList.innerHTML = '<div class="watchlist-empty">Tutti i 370 tracker allineati correttamente al raggio solare.</div>';
      } else {
        wList.innerHTML = "";
        deviatedList.slice(0, 15).forEach(function (d) {
          var row = document.createElement("div");
          row.className = "watchlist-item " + (d.status === "red" ? "red" : "amber");
          row.title = "Clicca per localizzare " + d.id + " sulla mappa (" + (d.ncu || 'NCU') + (d.tcu ? ' • ' + d.tcu : '') + ")";
          row.innerHTML =
            '<div style="display:flex; flex-direction:column; gap:0.15rem;">' +
              '<span class="watchlist-id">' + d.id + '</span>' +
              '<span style="font-size:0.64rem; color:var(--text-secondary); font-family:var(--font-mono); font-weight:600;">' +
                (d.ncu || 'NCU') + (d.tcu ? ' &bull; ' + d.tcu : '') +
              '</span>' +
            '</div>' +
            '<span class="watchlist-tag">Scarto: ' + (d.dev >= 0 ? "+" : "") + d.dev + '° (Mis: ' + d.actual + '°)</span>' +
            '<i data-lucide="map-pin" class="pill-icon text-cyan"></i>';
          row.addEventListener("click", function () {
            focusElementOnMap("tracker", d.id);
          });
          wList.appendChild(row);
        });
        if (window.lucide) window.lucide.createIcons();
      }
    }
  }

  /* -------------------------------------------------------------------------
   * 5. STRING PERFORMANCE PANEL & OBSERVATION DIAGNOSTICS
   * ----------------------------------------------------------------------- */
  function updateStringPanel(stringsData, problems) {
    if (!stringsData) return;

    var viewMode = state.deckDcView || "string";
    var btnStr = document.getElementById("deck-view-btn-string");
    var btnMppt = document.getElementById("deck-view-btn-mppt");
    if (btnStr && btnMppt) {
      if (viewMode === "string") {
        btnStr.classList.add("active");
        btnMppt.classList.remove("active");
      } else {
        btnStr.classList.remove("active");
        btnMppt.classList.add("active");
      }
    }

    setText("deck-section-title", viewMode === "string" ? "PRESTAZIONI STRINGHE DC (808 STRINGHE ATTIVE)" : "PRESTAZIONI CANALI MPPT (432 CANALI CONNESSI)");

    var surveyed = state.surveyedState || {};
    var inverters = surveyed.inverters || {};

    if (viewMode === "string") {
      // -------------------------------------------------------------------
      // 1. PHYSICAL STRING VIEW (DEFAULT: 808 active strings)
      // -------------------------------------------------------------------
      var green = 0, yellow = 0, red = 0, grey = 0;
      var problemStrings = [];

      Object.keys(stringsData).forEach(function (sId) {
        var s = stringsData[sId] || {};
        var st = s.status || "green";
        if (st === "green") green++;
        else if (st === "yellow") yellow++;
        else if (st === "red") red++;
        else grey++;
      });

      if (surveyed.strings_under_observation && surveyed.strings_under_observation.length > 0) {
        problemStrings = surveyed.strings_under_observation.map(function (obs) {
          return {
            id: obs.string_id || (obs.inverter_id + "-STR " + obs.string_code),
            code: obs.string_code,
            invId: obs.inverter_id,
            current: obs.current != null ? obs.current.toFixed(1) + " A" : "--",
            invDcAvg: obs.inv_avg != null ? obs.inv_avg.toFixed(1) : null,
            ratio: obs.ratio,
            mppt: "MPPT " + (obs.mppt < 10 ? "0" + obs.mppt : obs.mppt) + "-" + obs.input_letter,
            fullMppt: "MPPT " + obs.mppt + " (" + obs.input_letter + ")",
            status: obs.severity === "critical" ? "red" : "yellow",
            reason: obs.reason
          };
        });

        var critCount = problemStrings.filter(function (p) { return p.status === "red"; }).length;
        var warnCount = problemStrings.filter(function (p) { return p.status === "yellow"; }).length;
        yellow = Math.max(yellow, warnCount);
        red = Math.max(red, critCount);
      } else {
        Object.keys(stringsData).forEach(function (sId) {
          var s = stringsData[sId] || {};
          var st = s.status || "green";
          if (st === "yellow" || st === "red") {
            var invIdMatch = sId.match(/TX\d+-(?:INV)?\d+/);
            var invId = invIdMatch ? invIdMatch[0] : "";
            var invObj = inverters[invId] || inverters[invId.replace("-INV", "-")] || {};
            problemStrings.push({
              id: sId,
              code: s.string_code || sId.replace(/TX\d+-(?:INV)?\d+-STR/, ""),
              invId: invId,
              current: s.per_string_a != null ? s.per_string_a.toFixed(1) + " A" : "--",
              invDcAvg: invObj.dc_v != null ? invObj.dc_v.toFixed(1) : null,
              ratio: null,
              mppt: s.mppt ? s.mppt.split("-").pop() : "--",
              fullMppt: s.mppt || "--",
              status: st,
              reason: s.note || (st === "red" ? "Corrente nulla o circuito aperto" : "Corrente sotto soglia")
            });
          }
        });
      }

      var onlineActive = (surveyed.string_telemetry && surveyed.string_telemetry.online_active_strings != null)
        ? surveyed.string_telemetry.online_active_strings
        : Math.max(0, 808 - grey);

      setText("kpi-str-active", onlineActive);
      setText("kpi-str-breakdown", grey > 0
        ? (grey + " Stringhe senza dati (Inverter Offline)")
        : "432 Canali MPPT bilanciati");

      setText("str-count-green", green);
      var strGreenEl = document.getElementById("str-count-green");
      var strGreenPct = strGreenEl && strGreenEl.parentElement ? strGreenEl.parentElement.querySelector(".str-pct") : null;
      if (strGreenPct) {
        strGreenPct.textContent = grey > 0
          ? (onlineActive + " online \u2022 " + grey + " offline")
          : "100% della flotta";
      }
      setText("str-count-yellow", yellow);
      setText("str-count-red", red);

      // Calculate plant-wide average active string current
      var totalPlantCurrent = 0, countPlantStrings = 0;
      if (surveyed.string_telemetry && surveyed.string_telemetry.inverters) {
        Object.keys(surveyed.string_telemetry.inverters).forEach(function (invK) {
          var arr = surveyed.string_telemetry.inverters[invK] || [];
          arr.forEach(function (st) {
            if (!st.is_reserve && st.current != null && st.current > 0) {
              totalPlantCurrent += st.current;
              countPlantStrings++;
            }
          });
        });
      }
      if (countPlantStrings > 0) {
        setText("str-avg-current", (totalPlantCurrent / countPlantStrings).toFixed(2) + " A");
      }

      setText("str-watchlist-count", problemStrings.length);
      var strList = document.getElementById("str-watchlist-items");
      if (strList) {
        if (problemStrings.length === 0) {
          strList.innerHTML = '<div class="watchlist-empty">Nessuna stringa scollegata o in circuito aperto. Erogazione omogenea.</div>';
        } else {
          strList.innerHTML = "";
          problemStrings.slice(0, 15).forEach(function (ps) {
            var item = document.createElement("div");
            item.className = "watchlist-item " + ps.status;
            
            var ratioStr = ps.ratio != null ? (" (" + (ps.ratio >= 1 ? "+" : "") + Math.round((ps.ratio - 1) * 100) + "%)") : "";
            item.title = "Stringa " + (ps.code ? ("STR " + ps.code) : ps.id) + " (" + ps.invId + ") — SOTTO OSSERVAZIONE\n" +
                         "• Corrente di questa Stringa: " + ps.current + "\n" +
                         (ps.invDcAvg ? "• Corrente Media di questo Inverter: " + ps.invDcAvg + " A" + ratioStr + "\n" : "") +
                         "• Canale MPPT: " + ps.fullMppt + "\n" +
                         "• Diagnosi: " + ps.reason + "\n" +
                         "[Clicca per localizzare sulla mappa]";

            item.innerHTML =
              '<div style="display:flex; flex-direction:column; gap:0.15rem;">' +
                '<span class="watchlist-id">' + (ps.invId ? ps.invId + ' &bull; ' : '') + 'STR ' + (ps.code || ps.id) + '</span>' +
                '<span style="font-size:0.64rem; color:var(--text-secondary);">' +
                  'Stringa: <b style="color:#fff;">' + ps.current + '</b>' +
                  (ps.invDcAvg ? ' &bull; Media Inv: <b style="color:var(--cyan);">' + ps.invDcAvg + ' A</b>' + ratioStr : '') +
                '</span>' +
              '</div>' +
              '<div style="display:flex; align-items:center; gap:0.4rem;">' +
                '<span class="watchlist-tag">' + ps.mppt + '</span>' +
                '<i data-lucide="map-pin" class="pill-icon text-cyan"></i>' +
              '</div>';

            item.addEventListener("click", function () {
              focusElementOnMap("string", ps.id);
            });
            strList.appendChild(item);
          });
          if (window.lucide) window.lucide.createIcons();
        }
      }
    } else {
      // -------------------------------------------------------------------
      // 2. MPPT CHANNELS VIEW (432 channels)
      // -------------------------------------------------------------------
      var mpptsMap = surveyed.mppts || {};
      var mGreen = 0, mYellow = 0, mRed = 0, mSum = 0, mCount = 0;
      var problemMppts = [];

      Object.keys(mpptsMap).forEach(function (k) {
        var m = mpptsMap[k] || {};
        var st = m.status || "green";
        if (st === "green") mGreen++;
        else if (st === "yellow") mYellow++;
        else if (st === "red") mRed++;

        if (m.v != null && m.v > 0) {
          mSum += m.v;
          mCount++;
        }

        if (st === "yellow" || st === "red") {
          var invIdMatch = k.match(/TX\d+-(?:INV)?\d+/);
          var invId = invIdMatch ? invIdMatch[0] : "";
          var invObj = inverters[invId] || inverters[invId.replace("-INV", "-")] || {};
          var reason = m.openCircuit ? "Circuito Aperto (0A)" : (m.singleStringLoss ? "Sbilanciamento singola stringa" : (m.note || "Corrente MPPT anomala"));

          problemMppts.push({
            id: k,
            invId: invId,
            current: m.v != null ? m.v.toFixed(1) + " A" : "--",
            invDcAvg: invObj.dc_v != null ? invObj.dc_v.toFixed(1) : null,
            mppt: k.split("-MPPT")[1] ? ("MPPT " + k.split("-MPPT")[1]) : k,
            fullMppt: k,
            status: st,
            reason: reason
          });
        }
      });

      setText("str-count-green", mGreen);
      setText("str-count-yellow", mYellow);
      setText("str-count-red", mRed);

      if (mCount > 0) {
        setText("str-avg-current", (mSum / mCount).toFixed(2) + " A");
      }

      setText("str-watchlist-count", problemMppts.length);
      var strList = document.getElementById("str-watchlist-items");
      if (strList) {
        if (problemMppts.length === 0) {
          strList.innerHTML = '<div class="watchlist-empty">Tutti i 432 canali MPPT operano regolarmente con erogazione bilanciata.</div>';
        } else {
          strList.innerHTML = "";
          problemMppts.slice(0, 15).forEach(function (pm) {
            var item = document.createElement("div");
            item.className = "watchlist-item " + pm.status;
            item.title = pm.id + " — ATTENZIONE CANALE MPPT\n" +
                         "• Corrente Canale: " + pm.current + "\n" +
                         (pm.invDcAvg ? "• Corrente Media Inverter: " + pm.invDcAvg + " A\n" : "") +
                         "• Causa: " + pm.reason + "\n" +
                         "[Clicca per localizzare sulla mappa]";

            item.innerHTML =
              '<div style="display:flex; flex-direction:column; gap:0.15rem;">' +
                '<span class="watchlist-id">' + pm.id + '</span>' +
                '<span style="font-size:0.64rem; color:var(--text-secondary);">' +
                  'MPPT: <b style="color:#fff;">' + pm.current + '</b>' +
                  (pm.invDcAvg ? ' &bull; Media Inv: <b style="color:var(--cyan);">' + pm.invDcAvg + ' A</b>' : '') +
                '</span>' +
              '</div>' +
              '<div style="display:flex; align-items:center; gap:0.4rem;">' +
                '<span class="watchlist-tag">' + pm.reason.split(" ")[0] + '</span>' +
                '<i data-lucide="map-pin" class="pill-icon text-cyan"></i>' +
              '</div>';

            item.addEventListener("click", function () {
              focusElementOnMap("mppt", pm.id);
            });
            strList.appendChild(item);
          });
          if (window.lucide) window.lucide.createIcons();
        }
      }
    }
  }

  /* -------------------------------------------------------------------------
   * 6. ACTIVE ISSUES TICKER & SPOT PROBLEM NAVIGATOR
   * ----------------------------------------------------------------------- */
  function updateActiveIssues(problems) {
    var probs = problems || [];
    var count = probs.length;

    // KPI ribbon card
    setText("kpi-alarm-count", count);
    var alarmHint = document.getElementById("kpi-alarm-hint");
    var alarmSub = document.getElementById("kpi-alarm-sub");
    var alarmIcon = document.getElementById("kpi-alarm-icon");

    if (count === 0) {
      if (alarmSub) { alarmSub.textContent = "REGOLARE"; alarmSub.className = "kpi-sub-badge green"; }
      if (alarmHint) alarmHint.textContent = "Nessun fermo o guasto critico";
      if (alarmIcon) { alarmIcon.className = "kpi-icon text-emerald"; alarmIcon.setAttribute("data-lucide", "check-circle"); }
    } else {
      if (alarmSub) { alarmSub.textContent = count + " ATTIVI"; alarmSub.className = "kpi-sub-badge red"; }
      if (alarmHint) alarmHint.textContent = "Clicca per localizzare sul posto";
      if (alarmIcon) { alarmIcon.className = "kpi-icon text-red"; alarmIcon.setAttribute("data-lucide", "alert-triangle"); }
    }

    // Ticker in overview
    var tickerBar = document.getElementById("noc-issues-bar");
    var tickerBadge = document.getElementById("ticker-badge");
    var tickerMsg = document.getElementById("ticker-message");

    if (tickerBar) {
      if (count === 0) {
        if (tickerBadge) {
          tickerBadge.textContent = "STATO DI SISTEMA: OTTIMALE";
          tickerBadge.style.background = "rgba(16, 185, 129, 0.15)";
          tickerBadge.style.color = "var(--green)";
        }
        if (tickerMsg) tickerMsg.textContent = "Tutti i 36 inverter, 370 tracker e 808 stringhe sono allineati ed operativi senza anomalie.";
      } else {
        if (tickerBadge) {
          tickerBadge.textContent = count + " ANOMALIE RILEVATE";
          tickerBadge.style.background = "rgba(239, 68, 68, 0.2)";
          tickerBadge.style.color = "var(--red)";
        }
        var first = probs[0];
        if (tickerMsg) {
          tickerMsg.textContent = (first.element || first.key || "Anomalia") + ": " + (first.message || "Scostamento o avviso rilevato.") + (count > 1 ? " (+" + (count - 1) + " altri)" : "");
        }
      }
    }

    // Map Problem Count Button
    setText("map-issues-btn-count", count);

    // Floating Spot Problem Navigator on Map View
    setText("spot-active-badge", count + " EVENTI");
    var spotList = document.getElementById("spot-problem-list");
    if (spotList) {
      if (count === 0) {
        spotList.innerHTML = '<div class="spot-empty">Nessun problema attivo. L\'impianto funziona a pieno regime.</div>';
      } else {
        spotList.innerHTML = "";
        probs.forEach(function (p) {
          var item = document.createElement("div");
          var sev = p.severity || "yellow";
          item.className = "spot-problem-item " + (sev === "red" ? "red" : "yellow");
          
          var targetEl = p.element || (p.trackers && p.trackers[0]) || (p.inverters && p.inverters[0]) || (p.mppts && p.mppts[0]) || "Campo";
          
          item.innerHTML =
            '<div class="spot-prob-top">' +
              '<span class="spot-prob-name">' + targetEl + '</span>' +
              '<span class="spot-prob-btn-tag"><i data-lucide="crosshair" style="width:12px;height:12px;"></i> VAI SUL POSTO</span>' +
            '</div>' +
            '<div class="spot-prob-desc">' + (p.message || "Anomalia rilevata") + '</div>';

          item.addEventListener("click", function () {
            flyToProblemSpot(p);
          });

          spotList.appendChild(item);
        });
        if (window.lucide) window.lucide.createIcons();
      }
    }
  }

  /* -------------------------------------------------------------------------
   * 7. SURVEYED PLANT MAP & SPOT PROBLEM RADAR BEACONS
   * ----------------------------------------------------------------------- */
  function initMap() {
    var root = document.getElementById("surveyed-map-root");
    if (!root) return;

    if (window.PlantMapSurveyed) {
      state.mapInstance = window.__plantMapSurveyed || new window.PlantMapSurveyed(root);
      
      // When map finishes initial draw, attach spot problem beacons
      setTimeout(function () {
        drawMapSpotBeacons();
      }, 500);
    }
  }

  window.__v2DrawBeacons = function () { drawMapSpotBeacons(); };   // redrawn after every map draw (plant_live_map.js)

  function drawMapSpotBeacons() {
    var m = state.mapInstance;
    if (!m || !m.svg || !state.surveyedState) return;

    var problems = state.surveyedState.problems || [];
    
    // Find or create beacon SVG layer
    var host = m.scene || m.svg;
    var beaconGroup = host.querySelector(".svm-beacon-layer");
    if (!beaconGroup) {
      beaconGroup = document.createElementNS("http://www.w3.org/2000/svg", "g");
      beaconGroup.setAttribute("class", "svm-beacon-layer");
      host.appendChild(beaconGroup);
    }
    beaconGroup.innerHTML = "";

    if (!problems.length) return;

    problems.forEach(function (p) {
      var cx = null, cy = null, ringR = "18";
      var elId = p.element || (p.trackers && p.trackers[0]);

      if (p.scope === "tx" && elId && m.txShapes && m.txShapes.length) {
        var txItem = m.txShapes.find(function (s) {
          return s.hit && s.hit.dataset && s.hit.dataset.tx === elId;
        });
        if (txItem) {
          cx = txItem.cx;
          cy = txItem.cy;
          ringR = "26";
        }
      } else if (elId && m.trkRects && m.trkRects[elId]) {
        var rect = m.trkRects[elId];
        cx = (+rect.getAttribute("x")) + (+rect.getAttribute("width")) / 2;
        cy = (+rect.getAttribute("y")) + (+rect.getAttribute("height")) / 2;
      } else if (elId && m.rects && m.rects[elId]) {
        var strRect = m.rects[elId];
        cx = (+strRect.getAttribute("x")) + (+strRect.getAttribute("width")) / 2;
        cy = (+strRect.getAttribute("y")) + (+strRect.getAttribute("height")) / 2;
      } else if (elId && m.invShapes && m.invShapes.length) {
        var invItem = m.invShapes.find(function (s) { return s.id === elId; });
        if (invItem) {
          cx = invItem.cx;
          cy = invItem.cy;
          ringR = "20";
        }
      }

      if (cx != null && cy != null) {
        var isRed = p.severity === "red";

        // Animated Expanding Radar Ring
        var pulse = document.createElementNS("http://www.w3.org/2000/svg", "circle");
        pulse.setAttribute("class", "svm-radar-beacon" + (isRed ? "" : " yellow"));
        pulse.setAttribute("cx", cx);
        pulse.setAttribute("cy", cy);
        pulse.setAttribute("r", ringR);

        // Solid Center Beacon Dot
        var center = document.createElementNS("http://www.w3.org/2000/svg", "circle");
        center.setAttribute("class", "svm-beacon-center" + (isRed ? "" : " yellow"));
        center.setAttribute("cx", cx);
        center.setAttribute("cy", cy);
        center.setAttribute("r", "4.5");

        beaconGroup.appendChild(pulse);
        beaconGroup.appendChild(center);
      }
    });
    if (window.PlantLive_scaleBeacons) window.PlantLive_scaleBeacons(m);
  }

  function flyToProblemSpot(p) {
    toggleKioskPause(true); // pause so operator can inspect problem
    var m = state.mapInstance;
    if (!m) return;

    if (p.scope === "tx" && p.element) {
      m.select({ kind: "tx", id: p.element });
      return;
    }

    if (p.mppts && p.mppts.length) {
      m.select({ kind: "mppt", id: p.mppts[0] });
    } else if (p.trackers && p.trackers.length) {
      m.select({ kind: "tracker", id: p.trackers[0] });
    } else if (p.inverters && p.inverters.length) {
      m.select({ kind: "inverter", id: p.inverters[0] });
    } else if (p.element) {
      if (p.element.includes("STR")) m.select({ kind: "string", id: p.element });
      else if (p.element.includes("TRACKER")) m.select({ kind: "tracker", id: p.element });
      else if (p.element.includes("INV")) m.select({ kind: "inverter", id: p.element });
    }
  }

  function focusElementOnMap(kind, id) {
    toggleKioskPause(true);
    var mapSec = document.getElementById("overview-map-section");
    if (mapSec && !document.body.classList.contains("view-map-only")) {
      mapSec.scrollIntoView({ behavior: "smooth", block: "start" });
    }
    setTimeout(function () {
      if (state.mapInstance) {
        state.mapInstance.select({ kind: kind, id: id });
      }
    }, 120);
  }

  window.mapPresetZoom = function (preset) {
    var m = state.mapInstance;
    if (!m) return;

    var btns = document.querySelectorAll(".hud-presets .hud-btn");
    btns.forEach(function (b) { b.classList.remove("active"); });

    if (preset === "all") {
      var bAll = document.getElementById("btn-zoom-all");
      if (bAll) bAll.classList.add("active");
      m.select(null);
      m.fitAll();
    } else if (preset === "TX1" || preset === "TX2" || preset === "TX3") {
      var bTx = document.getElementById("btn-zoom-" + preset.toLowerCase());
      if (bTx) bTx.classList.add("active");
      m.select({ kind: "tx", id: preset });
    } else if (preset === "issues") {
      var bIssues = document.getElementById("btn-zoom-issues");
      if (bIssues) bIssues.classList.add("active");

      var probs = (state.surveyedState && state.surveyedState.problems) || [];
      if (probs.length > 0) {
        flyToProblemSpot(probs[0]);
      } else {
        m.fitAll();
      }
    }
  };

  /* -------------------------------------------------------------------------
   * 8. INVERTER MODAL (DIAGNOSTIC ALERTS & MPPT STRING BREAKDOWN)
   * ----------------------------------------------------------------------- */
  function getInverterWarningReasons(invId, invData) {
    var reasons = [];
    var normId = invId.replace("TX1-", "TX1-INV").replace("TX2-", "TX2-INV").replace("TX3-", "TX3-INV");
    var surveyed = state.surveyedState || {};

    // 1. Temperature Check
    if (invData.temp === "red") {
      var val = invData.temp_v != null ? invData.temp_v.toFixed(1) + " °C" : "--";
      reasons.push({
        type: "temp",
        severity: "red",
        icon: "thermometer",
        title: "Temperatura Inverter CRITICA: " + val,
        desc: "Temperatura superiore alla soglia critica di allarme. Possibile surriscaldamento interno o ostruzione del flusso d'aria."
      });
    } else if (invData.temp === "yellow") {
      var val = invData.temp_v != null ? invData.temp_v.toFixed(1) + " °C" : "--";
      reasons.push({
        type: "temp",
        severity: "yellow",
        icon: "thermometer",
        title: "Temperatura Inverter ELEVATA: " + val,
        desc: "Temperatura oltre la soglia di attenzione configurata. Monitorare la dissipazione termica."
      });
    }

    // 2. DC Current Check
    if (invData.dc === "red" || (invData.dc_v != null && invData.dc_v <= 0.5 && isDaylight())) {
      var val = invData.dc_v != null ? invData.dc_v.toFixed(1) + " A" : "--";
      reasons.push({
        type: "dc",
        severity: "red",
        icon: "zap-off",
        title: "Corrente DC CRITICA: " + val,
        desc: "Produzione DC quasi azzerata durante le ore di sole. Possibile apertura sezionatori o guasto generale stringhe."
      });
    } else if (invData.dc === "yellow") {
      var val = invData.dc_v != null ? invData.dc_v.toFixed(1) + " A" : "--";
      reasons.push({
        type: "dc",
        severity: "yellow",
        icon: "zap",
        title: "Corrente DC SOTTO SOGLIA: media " + val,
        desc: "La corrente media dei canali MPPT è inferiore alla soglia nominale attesa per l'irraggiamento attuale."
      });
    }

    // 3. AC Power Check
    var matchingAcProb = null;
    if (surveyed.problems && Array.isArray(surveyed.problems)) {
      matchingAcProb = surveyed.problems.find(function (p) {
        return ((p.inverters && p.inverters.indexOf(normId) !== -1) || p.element === normId || p.element === invId) &&
          ((p.type && p.type.indexOf("AC") !== -1) || (p.key && p.key.indexOf("LOW_AC") !== -1));
      });
    }
    if (invData.ac === "red" || (invData.ac_v != null && invData.ac_v <= 1000 && isDaylight())) {
      var kw = invData.ac_v != null ? (invData.ac_v / 1000).toFixed(1) + " kW" : "0 kW";
      var isDeratedAc = invData.ac_v != null && invData.ac_v > 5000;
      reasons.push({
        type: "ac",
        severity: "red",
        icon: isDeratedAc ? "alert-octagon" : "power-off",
        title: (isDeratedAc ? "Potenza AC CRITICA (Limitata/Derating): " : "Produzione AC ASSENTE: ") + kw,
        desc: isDeratedAc
          ? ((matchingAcProb && matchingAcProb.message) || "Potenza erogata criticamente inferiore alla mediana degli altri inverter. Possibile derating, limitazione o guasto parziale.")
          : ((matchingAcProb && matchingAcProb.message) || "L'inverter non sta immettendo potenza in rete (sgancio protezione di interfaccia o blocco inverter).")
      });
    } else if (invData.ac === "yellow") {
      var kw = invData.ac_v != null ? (invData.ac_v / 1000).toFixed(1) + " kW" : "--";
      reasons.push({
        type: "ac",
        severity: "yellow",
        icon: "power",
        title: "Potenza AC RIDOTTA: " + kw,
        desc: (matchingAcProb && matchingAcProb.message) || "Potenza prodotta al di sotto della media degli inverter adiacenti della stessa cabina."
      });
    }

    // 4. Performance Ratio Check
    var prThresholds = (surveyed.thresholds && surveyed.thresholds.pr) || {};
    var prRedMin = prThresholds.yellow != null ? prThresholds.yellow : 75;
    var prYellowMin = prThresholds.green != null ? prThresholds.green : 85;
    if (invData.pr === "red") {
      var pr = invData.pr_v != null ? invData.pr_v.toFixed(1) + "%" : "--";
      reasons.push({
        type: "pr",
        severity: "red",
        icon: "trending-down",
        title: "Performance Ratio CRITICO: " + pr,
        desc: "Rendimento dell'inverter crollato sotto la soglia minima (<" + prRedMin + "%)."
      });
    } else if (invData.pr === "yellow") {
      var pr = invData.pr_v != null ? invData.pr_v.toFixed(1) + "%" : "--";
      reasons.push({
        type: "pr",
        severity: "yellow",
        icon: "trending-down",
        title: "Performance Ratio BASSO: " + pr,
        desc: "Rendimento inferiore al valore standard atteso (<" + prYellowMin + "%)."
      });
    }

    // 5. Insulation Check
    if (invData.iso === "red") {
      var iso = invData.iso_v != null ? invData.iso_v.toFixed(0) + " kΩ" : "--";
      reasons.push({
        type: "iso",
        severity: "red",
        icon: "shield-alert",
        title: "Isolamento CRITICO (Guasto verso terra): " + iso,
        desc: "Resistenza verso terra inferiore a 50 kΩ. Pericolo dispersione o umidità critica nei connettori."
      });
    } else if (invData.iso === "yellow") {
      var iso = invData.iso_v != null ? invData.iso_v.toFixed(0) + " kΩ" : "--";
      reasons.push({
        type: "iso",
        severity: "yellow",
        icon: "shield-alert",
        title: "Isolamento BASSO: " + iso,
        desc: "Resistenza d'isolamento degradata (<100 kΩ). Possibile infiltrazione o deterioramento cavi."
      });
    }

    // 6. Communication Loss
    if (invData.comms_lost) {
      reasons.push({
        type: "comms",
        severity: "red",
        icon: "wifi-off",
        title: "Comunicazione VCOM Interrotta",
        desc: "Nessun pacchetto dati telemetrico ricevuto dal portale VCOM nell'ultimo ciclo."
      });
    }

    // 7. Active Problems list from surveyedState
    if (surveyed.problems && Array.isArray(surveyed.problems)) {
      surveyed.problems.forEach(function (p) {
        if ((p.inverters && p.inverters.indexOf(normId) !== -1) || p.element === normId || p.element === invId) {
          var msg = p.message || p.key || "";
          var isAcProb = (p.type && p.type.indexOf("AC") !== -1) || (p.key && p.key.indexOf("LOW_AC") !== -1);
          var isPrProb = (p.type && p.type.indexOf("PR ") === 0) || (p.key && p.key.indexOf("LOW_PR") !== -1);
          var exists = reasons.some(function (r) {
            return r.title.indexOf(p.type) !== -1 || r.desc.indexOf(msg) !== -1 || (isAcProb && r.type === "ac") || (isPrProb && r.type === "pr");
          });
          if (!exists && msg) {
            reasons.push({
              type: "problem",
              severity: p.severity || "yellow",
              icon: "alert-triangle",
              title: (p.type || "ANOMALIA") + ": " + p.element,
              desc: msg
            });
          }
        }
      });
    }

    // 8. MPPT Specific Anomalies (Open circuit, single string loss)
    var dc = getInverterDcTelemetry(invId);
    if (dc.mppts) {
      dc.mppts.forEach(function (m) {
        if (m.openCircuit) {
          reasons.push({
            type: "mppt_open",
            severity: "red",
            icon: "alert-circle",
            title: m.label + ": Circuito Aperto (0 A)",
            desc: "Nessuna corrente registrata su " + m.label + ". Tutte le stringhe connesse risultano a zero."
          });
        } else if (m.singleStringLoss) {
          reasons.push({
            type: "mppt_loss",
            severity: "yellow",
            icon: "alert-triangle",
            title: m.label + ": Sbilanciamento / Perdita Singola Stringa",
            desc: "Forte asimmetria di corrente su " + m.label + ". Possibile fusibile interrotto o stringa staccata."
          });
        }
      });
    }

    // 9. Physical strings under observation for this inverter
    if (surveyed.strings_under_observation && Array.isArray(surveyed.strings_under_observation)) {
      var normInvShort = invId.replace("TX1-INV", "TX1-").replace("TX2-INV", "TX2-").replace("TX3-INV", "TX3-");
      surveyed.strings_under_observation.forEach(function (obs) {
        if (obs.inverter_id === invId || obs.inverter_id === normId || obs.inverter_id === normInvShort) {
          reasons.push({
            type: "string_obs",
            severity: obs.severity === "critical" ? "red" : "yellow",
            icon: "activity",
            title: "Stringa " + obs.string_code + " (MPPT " + (obs.mppt < 10 ? "0" + obs.mppt : obs.mppt) + "-" + obs.input_letter + ") SOTTO OSSERVAZIONE",
            desc: obs.reason || ("Corrente " + obs.current + "A vs media inverter " + obs.inv_avg + "A")
          });
        }
      });
    }

    return reasons;
  }

  function renderInverterModalContent(invId, invData, enrichedDetail) {
    var body = document.getElementById("modal-inv-body");
    if (!body) return;

    state.lastModalInvData = invData;
    if (enrichedDetail) state.lastModalDetail = enrichedDetail;

    var prVal = invData.pr_v != null ? invData.pr_v.toFixed(1) + "%" : "--";
    var tempVal = invData.temp_v != null ? invData.temp_v.toFixed(1) + " °C" : "--";
    var dcVal = invData.dc_v != null ? invData.dc_v.toFixed(1) + " A" : "--";
    var acVal = invData.ac_v != null ? (invData.ac_v / 1000).toFixed(1) + " kW" : "--";
    var isoVal = invData.iso_v != null ? invData.iso_v.toFixed(0) + " kΩ" : "--";

    var tx = invId.split("-")[0];
    var subMap = { TX1: "Cabina Est", TX2: "Cabina Centro", TX3: "Cabina Ovest" };
    var subName = subMap[tx] || tx;

    var reasons = getInverterWarningReasons(invId, invData);
    var overallStatus = invData.status || (reasons.some(function (r) { return r.severity === "red"; }) ? "red" : (reasons.length > 0 ? "yellow" : "green"));

    // 1. Diagnostic Alert Banner
    var bannerHtml = "";
    if (overallStatus === "red") {
      bannerHtml =
        '<div class="inverter-alert-banner alert-red">' +
          '<div class="alert-title">' +
            '<i data-lucide="alert-octagon" class="alert-icon"></i>' +
            '<span>STATO CRITICO: ' + invId + ' (' + reasons.length + ' Anomalie Bloccanti)</span>' +
          '</div>' +
          '<ul class="alert-reasons-list">' +
            reasons.map(function (r) {
              return '<li class="alert-reason-item"><b>' + r.title + '</b> &bull; ' + r.desc + '</li>';
            }).join('') +
          '</ul>' +
        '</div>';
    } else if (overallStatus === "yellow") {
      bannerHtml =
        '<div class="inverter-alert-banner alert-yellow">' +
          '<div class="alert-title">' +
            '<i data-lucide="alert-triangle" class="alert-icon"></i>' +
            '<span>STATO DI ATTENZIONE: ' + invId + ' (' + reasons.length + ' Parametri Fuori Norma)</span>' +
          '</div>' +
          '<ul class="alert-reasons-list">' +
            reasons.map(function (r) {
              return '<li class="alert-reason-item"><b>' + r.title + '</b> &bull; ' + r.desc + '</li>';
            }).join('') +
          '</ul>' +
        '</div>';
    } else {
      bannerHtml =
        '<div class="inverter-alert-banner alert-green">' +
          '<div class="alert-title">' +
            '<i data-lucide="check-circle-2" class="alert-icon"></i>' +
            '<span>STATO OPERATIVO REGOLARE (' + invId + ')</span>' +
          '</div>' +
          '<div class="alert-reasons-desc">Tutti i parametri (PR, Temperatura, Corrente DC, Potenza AC, Isolamento) sono entro le soglie nominali.</div>' +
        '</div>';
    }

    // 2. 5 KPI Cards (color-coded individually)
    var prCol = invData.pr === "red" ? "text-red" : (invData.pr === "yellow" ? "text-amber" : "text-cyan");
    var tempCol = invData.temp === "red" ? "text-red" : (invData.temp === "yellow" ? "text-amber" : "text-emerald");
    var dcCol = invData.dc === "red" ? "text-red" : (invData.dc === "yellow" ? "text-amber" : "text-blue");
    var acCol = invData.ac === "red" ? "text-red" : (invData.ac === "yellow" ? "text-amber" : "text-emerald");
    var isoCol = invData.iso === "red" ? "text-red" : (invData.iso === "yellow" ? "text-amber" : "text-purple");

    var kpiHtml =
      '<div style="display:grid; grid-template-columns: repeat(5, 1fr); gap: 0.75rem;">' +
        '<div class="kpi-card ' + (invData.pr || 'green') + '">' +
          '<span class="kpi-label">PR EFFETTIVO</span>' +
          '<span class="kpi-val ' + prCol + '">' + prVal + '</span>' +
        '</div>' +
        '<div class="kpi-card ' + (invData.temp || 'green') + '">' +
          '<span class="kpi-label">TEMPERATURA</span>' +
          '<span class="kpi-val ' + tempCol + '">' + tempVal + '</span>' +
        '</div>' +
        '<div class="kpi-card ' + (invData.dc || 'green') + '">' +
          '<span class="kpi-label">CORRENTE DC</span>' +
          '<span class="kpi-val ' + dcCol + '">' + dcVal + '</span>' +
        '</div>' +
        '<div class="kpi-card ' + (invData.ac || 'green') + '">' +
          '<span class="kpi-label">POTENZA AC</span>' +
          '<span class="kpi-val ' + acCol + '">' + acVal + '</span>' +
        '</div>' +
        '<div class="kpi-card ' + (invData.iso || 'green') + '">' +
          '<span class="kpi-label">ISOLAMENTO</span>' +
          '<span class="kpi-val ' + isoCol + '">' + isoVal + '</span>' +
        '</div>' +
      '</div>';

    // 3. DC Telemetry Section (Physical Strings View DEFAULT vs MPPT View)
    var viewMode = state.modalDcView || "string";
    var dc = getInverterDcTelemetry(invId);

    // Build tracker map if available
    var stringTrackerMap = {};
    if (enrichedDetail && enrichedDetail.trackers) {
      enrichedDetail.trackers.forEach(function (trk) {
        if (trk.strings) {
          trk.strings.forEach(function (st) {
            stringTrackerMap[st.string] = {
              tracker: trk.tracker,
              tcu: trk.tcu
            };
          });
        }
      });
    }

    var stringsList = (enrichedDetail && enrichedDetail.string_currents && enrichedDetail.string_currents.length > 0)
      ? enrichedDetail.string_currents
      : (dc.strings || []);

    var activeStringsCount = stringsList.filter(function (s) { return !s.is_reserve; }).length || dc.activeStringsCount || 24;

    var dcGridHtml = "";

    if (viewMode === "string") {
      // 24 Physical Strings View (DEFAULT)
      if (stringsList.length > 0) {
        dcGridHtml = '<div class="string-cards-grid">' +
          stringsList.map(function (s) {
            var sCode = s.is_reserve ? "RISERVA" : ("STR " + s.string_code);
            var sInp = "MPPT " + (s.mppt < 10 ? "0" + s.mppt : s.mppt) + "-" + s.input_letter;
            var sVal = s.is_reserve ? "0.0 A" : (s.current != null ? s.current.toFixed(1) + " A" : "--");
            var cardStatus = (s.is_reserve || s.status === "offline") ? "grey" : (s.status === "disconnected" ? "red" : (s.status === "under_observation" ? "yellow" : "green"));
            var valClass = cardStatus;
            var ratioPct = (s.ratio != null && !s.is_reserve) ? (" (" + (s.ratio >= 1 ? "+" : "") + Math.round((s.ratio - 1) * 100) + "%)") : "";
            var metaLeft = s.is_reserve ? "Non connesso" : (s.inverter_avg != null ? "Media Inv: " + s.inverter_avg.toFixed(1) + " A" + ratioPct : "");
            
            var sPosKey = s.inverter_id + "-STR" + (s.position < 10 ? "0" + s.position : s.position);
            var trkInfo = stringTrackerMap[sPosKey] || stringTrackerMap[s.string_code];
            var trkBadge = trkInfo ? '<span class="str-extra" style="font-size:0.63rem; color:var(--cyan);">' + trkInfo.tracker.replace("TRACKER ", "T") + '</span>' : '';
            var diagText = s.diagnosis || (s.is_reserve ? "Ingresso di riserva non cablato" : "Produzione nominale");

            return '<div class="string-input-card status-' + cardStatus + '" title="' + diagText + '">' +
              '<div class="string-card-top">' +
                '<div style="display:flex; align-items:center; gap:0.35rem;">' +
                  '<span class="string-code-badge">' + sCode + '</span>' +
                  '<span style="font-size:0.65rem; color:var(--text-secondary); font-family:var(--font-mono);">' + sInp + '</span>' +
                '</div>' +
                '<span class="string-amp-val ' + valClass + '">' + sVal + '</span>' +
              '</div>' +
              '<div class="string-card-meta">' +
                '<span>' + metaLeft + '</span>' +
                '<span>' + trkBadge + '</span>' +
              '</div>' +
              '<div class="string-card-diag">' + diagText + '</div>' +
            '</div>';
          }).join('') +
        '</div>';
      } else {
        dcGridHtml = '<div style="grid-column:1/-1; text-align:center; padding:1.5rem; color:var(--text-muted);">Caricamento dati stringhe in corso...</div>';
      }
    } else {
      // 12 MPPT Channels View
      if (enrichedDetail && enrichedDetail.mppt_channels && enrichedDetail.mppt_channels.length > 0) {
        dcGridHtml = '<div class="mppt-cards-grid">' +
          enrichedDetail.mppt_channels.map(function (m) {
            var mVal = m.total_current != null ? m.total_current.toFixed(1) + " A" : "--";
            var strA = m.string_a;
            var strB = m.string_b;
            var strListHtml = "";

            [strA, strB].filter(Boolean).forEach(function (s) {
              var sPosKey = s.inverter_id + "-STR" + (s.position < 10 ? "0" + s.position : s.position);
              var trkInfo = stringTrackerMap[sPosKey];
              var trkBadge = trkInfo ? '<span class="str-extra">' + trkInfo.tracker.replace("TRACKER ", "T") + '</span>' : '';
              var sVal = s.is_reserve ? "Riserva" : (s.current != null ? s.current.toFixed(1) + " A" : "--");
              var pillCls = (s.is_reserve || s.status === "offline") ? "grey" : (s.status === "normal" ? "green" : (s.status === "disconnected" ? "red" : "yellow"));
              var sLabel = s.is_reserve ? ("RISERVA (" + s.input_letter + ")") : ("STR " + s.string_code + " [" + s.input_letter + "]");
              strListHtml += '<div class="str-mini-pill ' + pillCls + '" title="' + (s.diagnosis || '') + '">' +
                '<span class="str-id">' + sLabel + trkBadge + '</span>' +
                '<span class="str-val">' + sVal + '</span>' +
              '</div>';
            });

            var mpptStatus = "green";
            if ((strA && strA.status === "disconnected") || (strB && strB.status === "disconnected")) mpptStatus = "red";
            else if ((strA && strA.status === "under_observation") || (strB && strB.status === "under_observation")) mpptStatus = "yellow";
            else if ((strA && strA.status === "offline") || (strB && strB.status === "offline")) mpptStatus = "grey";

            return '<div class="mppt-channel-card status-' + mpptStatus + '">' +
              '<div class="mppt-channel-head">' +
                '<span class="mppt-name-pill ' + mpptStatus + '">MPPT ' + (m.mppt < 10 ? '0' + m.mppt : m.mppt) + '</span>' +
                '<span class="mppt-amp-val ' + mpptStatus + '">' + mVal + '</span>' +
              '</div>' +
              '<div class="mppt-sub-meta">' +
                '<span>2 Ingressi (A / B)</span>' +
                '<span>Totale: ' + mVal + '</span>' +
              '</div>' +
              '<div class="mppt-string-pills">' + strListHtml + '</div>' +
            '</div>';
          }).join('') +
        '</div>';
      } else if (dc.mppts && dc.mppts.length > 0) {
        dcGridHtml = '<div class="mppt-cards-grid">' +
          dc.mppts.map(function (m) {
            var mVal = m.v != null ? m.v.toFixed(1) + " A" : "--";
            var strListHtml = m.strings.map(function (s) {
              var trkInfo = stringTrackerMap[s.key];
              var trkBadge = trkInfo ? '<span class="str-extra">' + trkInfo.tracker.replace("TRACKER ", "T") + '</span>' : '';
              var sVal = s.perStringA != null ? s.perStringA.toFixed(1) + " A" : "--";
              return '<div class="str-mini-pill ' + s.status + '">' +
                '<span class="str-id">' + s.label + trkBadge + '</span>' +
                '<span class="str-val">' + sVal + '</span>' +
              '</div>';
            }).join('');

            return '<div class="mppt-channel-card status-' + m.status + '">' +
              '<div class="mppt-channel-head">' +
                '<span class="mppt-name-pill ' + m.status + '">' + m.label + '</span>' +
                '<span class="mppt-amp-val ' + m.status + '">' + mVal + '</span>' +
              '</div>' +
              '<div class="mppt-sub-meta">' +
                '<span>' + m.stringsCount + ' Stringh' + (m.stringsCount === 1 ? 'a' : 'e') + '</span>' +
                '<span>~' + (m.perStringA != null ? m.perStringA.toFixed(1) + ' A/str' : '--') + '</span>' +
              '</div>' +
              '<div class="mppt-string-pills">' + strListHtml + '</div>' +
              (m.openCircuit ? '<div class="mppt-flag-warn">⚠️ Circuito Aperto (0A)</div>' : '') +
              (m.singleStringLoss ? '<div class="mppt-flag-warn">⚠️ Sbilanciamento Stringa</div>' : '') +
              (!m.openCircuit && !m.singleStringLoss && m.status === 'yellow' ? '<div class="mppt-flag-warn">⚠️ Sotto soglia (' + mVal + ')</div>' : '') +
            '</div>';
          }).join('') +
        '</div>';
      } else {
        dcGridHtml = '<div style="grid-column: 1/-1; text-align:center; padding:1.5rem; color:var(--text-muted);">Caricamento dati stringhe in corso...</div>';
      }
    }

    var mpptSectionHtml =
      '<div class="inverter-mppt-section">' +
        '<div class="mppt-section-header">' +
          '<div class="mppt-header-title">' +
            '<i data-lucide="' + (viewMode === 'string' ? 'cpu' : 'layers') + '" style="width:16px; height:16px; color:var(--cyan);"></i>' +
            '<span>QUADRO DC &bull; ' + (viewMode === 'string' ? '24 INGRESSI STRINGHE (Default)' : '12 CANALI MPPT') + '</span>' +
          '</div>' +
          '<div class="dc-view-toggle">' +
            '<button class="dc-toggle-btn ' + (viewMode === 'string' ? 'active' : '') + '" onclick="switchModalDcView(\'string\')">' +
              '<i data-lucide="cpu" style="width:13px; height:13px;"></i>' +
              '<span>STRINGHE (' + activeStringsCount + ')</span>' +
            '</button>' +
            '<button class="dc-toggle-btn ' + (viewMode === 'mppt' ? 'active' : '') + '" onclick="switchModalDcView(\'mppt\')">' +
              '<i data-lucide="layers" style="width:13px; height:13px;"></i>' +
              '<span>MPPT (12)</span>' +
            '</button>' +
          '</div>' +
        '</div>' +
        '<div class="mppt-header-stats" style="margin-bottom:0.6rem;">' +
          '<span>Totale DC: <b style="color:var(--cyan);">' + (dc.totalDcA != null ? dc.totalDcA.toFixed(1) + ' A' : '--') + '</b></span>' +
          '<span>&bull;</span>' +
          '<span>Media Inverter: <b style="color:var(--cyan);">' + (dc.avgDcA != null ? dc.avgDcA.toFixed(1) + ' A' : '--') + '</b></span>' +
          '<span>&bull;</span>' +
          '<span>Stringhe Attive: <b style="color:#fff;">' + activeStringsCount + ' / 24</b></span>' +
          '<span>&bull;</span>' +
          '<span>Riserve: <b style="color:var(--text-muted);">' + (24 - activeStringsCount) + '</b></span>' +
        '</div>' +
        dcGridHtml +
      '</div>';

    // 4. Operational & Cabin Status
    var primaryReason = reasons.length > 0 ? reasons[0].title : "Tutti i parametri entro i limiti operativi";
    var statusHtml =
      '<div style="background: rgba(255,255,255,0.03); border: 1px solid rgba(255,255,255,0.06); border-radius: 8px; padding: 0.85rem;">' +
        '<h4 style="font-size:0.82rem; margin-bottom:0.5rem; color:#fff;">Stato Operativo &amp; Cabina</h4>' +
        '<div style="font-size:0.75rem; color:var(--text-secondary); line-height: 1.6;">' +
          'Modello: <b>Huawei SUN2000-185KTL-H1</b> &bull; Tensione MPPT nominale 1500V<br>' +
          'Sottocampo: <b>' + tx + ' — ' + subName + '</b> &bull; Connessione PLC/Modbus: <b>Attiva</b><br>' +
          'Ultimo pacchetto VCOM: <b>' + (invData.data_time || "--:--") + '</b><br>' +
          'Stato generale: <b style="color:var(--' + overallStatus + ')">' + overallStatus.toUpperCase() + '</b>' +
          ' &bull; <span style="color:var(--' + overallStatus + ')">' + primaryReason + '</span>' +
        '</div>' +
      '</div>';

    body.innerHTML = bannerHtml + kpiHtml + mpptSectionHtml + statusHtml;
    if (window.lucide) window.lucide.createIcons();
  }

  function openInverterModal(invId) {
    toggleKioskPause(true); // pause auto-rotation when modal opened
    state.selectedInverter = invId;

    var modal = document.getElementById("inverter-modal");
    var badge = document.getElementById("modal-inv-badge");
    var title = document.getElementById("modal-inv-title");

    if (badge) badge.textContent = invId;
    if (title) title.textContent = "Telemetria Dettagliata " + invId;

    var invData = (state.surveyedState && state.surveyedState.inverters && (state.surveyedState.inverters[invId] || state.surveyedState.inverters[invId.replace("TX1-", "TX1-INV").replace("TX2-", "TX2-INV").replace("TX3-", "TX3-INV")])) || {};

    state.lastModalInvData = invData;
    state.lastModalDetail = null;

    // Immediate render with in-memory state
    renderInverterModalContent(invId, invData, null);

    if (modal) modal.style.display = "flex";
    if (window.lucide) window.lucide.createIcons();

    // Async enrichment from backend surveyed inverter route
    var normId = invId.replace("TX1-", "TX1-INV").replace("TX2-", "TX2-INV").replace("TX3-", "TX3-INV");
    fetch("/api/plant/surveyed/inverter?id=" + encodeURIComponent(normId), { credentials: "same-origin" })
      .then(function (r) { return r.ok ? r.json() : null; })
      .then(function (detail) {
        if (detail && !detail.error && state.selectedInverter === invId) {
          state.lastModalDetail = detail;
          renderInverterModalContent(invId, invData, detail);
        }
      })
      .catch(function () {});
  }

  window.closeInverterModal = function () {
    var modal = document.getElementById("inverter-modal");
    if (modal) modal.style.display = "none";
  };

  window.locateCurrentInverterOnMap = function () {
    closeInverterModal();
    if (state.selectedInverter) {
      focusElementOnMap("inverter", state.selectedInverter);
    }
  };

  window.focusElementOnMap = focusElementOnMap;
  window.v2State = state;

  window.switchModalDcView = function (view) {
    state.modalDcView = view;
    if (state.selectedInverter) {
      renderInverterModalContent(state.selectedInverter, state.lastModalInvData || {}, state.lastModalDetail);
    }
  };

  window.switchDeckView = function (view) {
    state.deckDcView = view;
    if (state.surveyedState) {
      updateStringPanel(state.surveyedState.strings, state.surveyedState.problems);
    }
  };

  window.switchTooltipDcView = function (view, invId, ev) {
    if (ev) {
      ev.stopPropagation();
      ev.preventDefault();
    }
    state.tooltipDcView = view;
    showInverterTooltip(ev, invId, "dc");
  };

  /* -------------------------------------------------------------------------
   * 8B. NOC AC CRITICAL ALERT SETTINGS MODAL
   * ----------------------------------------------------------------------- */
  function readV2AcInputs() {
    var dropEl = document.getElementById("v2-cfg-ac-drop-pct");
    var passEl = document.getElementById("v2-cfg-ac-crit-passes");
    var tgEl = document.getElementById("v2-cfg-ac-tg");
    var rawDrop = dropEl ? parseFloat(dropEl.value) : 45;
    var rawPass = passEl ? parseInt(passEl.value, 10) : 2;
    return {
      drop: Number.isFinite(rawDrop) ? Math.min(94, Math.max(5, rawDrop)) : 45,
      passes: Number.isFinite(rawPass) ? Math.min(10, Math.max(1, rawPass)) : 2,
      tg: tgEl ? !!tgEl.checked : true
    };
  }

  function updateV2AcPreview() {
    var preview = document.getElementById("v2-cfg-ac-preview");
    if (!preview) return;
    var v = readV2AcInputs();
    var remain = Math.round((100 - v.drop) * 10) / 10;
    var tgNote = v.tg
      ? ("Invio Telegram immediato dopo <b>" + v.passes + "</b> " + (v.passes === 1 ? "passaggio" : "passaggi consecutivi") + ".")
      : "Notifica Telegram <b>disabilitata</b> (solo allarme su dashboard/mappa).";
    preview.innerHTML =
      "Soglia attiva: inverter in rosso (<b>POTENZA AC CRITICA</b>) se eroga <b>&gt;" + v.drop + "% sotto la mediana</b> " +
      "(&lt; <b>" + remain + "%</b> della mediana impianto). " + tgNote;
  }

  function openNocSettingsModal() {
    var modal = document.getElementById("noc-settings-modal");
    var statusEl = document.getElementById("v2-cfg-status");
    if (!modal) return;
    if (statusEl) {
      statusEl.textContent = "Caricamento...";
      statusEl.style.color = "#94a3b8";
    }
    modal.style.display = "flex";
    if (window.lucide) window.lucide.createIcons();

    fetch("/api/settings", { credentials: "same-origin" })
      .then(function (r) { return r.ok ? r.json() : null; })
      .then(function (cfg) {
        if (!cfg) return;
        state.userSettings = cfg;
        var th = cfg.thresholds || {};
        var ap = cfg.alert_preferences || {};
        var dropEl = document.getElementById("v2-cfg-ac-drop-pct");
        var passEl = document.getElementById("v2-cfg-ac-crit-passes");
        var tgEl = document.getElementById("v2-cfg-ac-tg");
        if (dropEl) dropEl.value = th.ac_drop_below_pct !== undefined ? th.ac_drop_below_pct : 45;
        if (passEl) passEl.value = th.ac_crit_passes !== undefined ? th.ac_crit_passes : 2;
        if (tgEl) tgEl.checked = ap.ac_drop ? !!ap.ac_drop.telegram : true;
        if (statusEl) statusEl.textContent = "";
        updateV2AcPreview();
      })
      .catch(function () {
        if (statusEl) {
          statusEl.textContent = "Errore caricamento impostazioni.";
          statusEl.style.color = "#f87171";
        }
        updateV2AcPreview();
      });
  }

  function closeNocSettingsModal() {
    var modal = document.getElementById("noc-settings-modal");
    if (modal) modal.style.display = "none";
  }

  function saveNocSettings() {
    var btn = document.getElementById("v2-btn-save-settings");
    var statusEl = document.getElementById("v2-cfg-status");
    var v = readV2AcInputs();
    if (btn) btn.disabled = true;
    if (statusEl) {
      statusEl.textContent = "Salvataggio...";
      statusEl.style.color = "#38bdf8";
    }

    var baseAcDb = state.userSettings && state.userSettings.alert_preferences && state.userSettings.alert_preferences.ac_drop
      ? !!state.userSettings.alert_preferences.ac_drop.dashboard
      : true;

    fetch("/api/settings", {
      method: "POST",
      credentials: "same-origin",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({
        thresholds: {
          ac_drop_below_pct: v.drop,
          ac_crit_passes: v.passes
        },
        alert_preferences: {
          ac_drop: {
            dashboard: baseAcDb,
            telegram: v.tg
          }
        }
      })
    })
      .then(function (r) {
        return r.json().then(function (data) { return { ok: r.ok, data: data }; });
      })
      .then(function (res) {
        if (res.ok && res.data && res.data.status === "success") {
          if (res.data.settings) state.userSettings = res.data.settings;
          if (statusEl) {
            statusEl.textContent = "Salvato! Rianalisi avviata.";
            statusEl.style.color = "#34d399";
          }
          setTimeout(closeNocSettingsModal, 750);
        } else {
          if (statusEl) {
            statusEl.textContent = (res.data && res.data.message) ? res.data.message : "Errore salvataggio.";
            statusEl.style.color = "#f87171";
          }
        }
      })
      .catch(function () {
        if (statusEl) {
          statusEl.textContent = "Errore di rete durante il salvataggio.";
          statusEl.style.color = "#f87171";
        }
      })
      .finally(function () {
        if (btn) btn.disabled = false;
      });
  }

  window.openNocSettingsModal = openNocSettingsModal;
  window.closeNocSettingsModal = closeNocSettingsModal;

  /* -------------------------------------------------------------------------
   * 9. WEBSOCKET & REST DATA SYNC
   * ----------------------------------------------------------------------- */
  function connectWebSocket() {
    var loc = window.location;
    var wsProto = loc.protocol === "https:" ? "wss:" : "ws:";
    var wsUrl = wsProto + "//" + loc.host + "/ws";

    var ws = new WebSocket(wsUrl);

    ws.onopen = function () {
      var linkPill = document.getElementById("noc-link-pill");
      var linkText = document.getElementById("noc-link-text");
      if (linkPill) linkPill.className = "noc-status-pill link-ok";
      if (linkText) linkText.textContent = "LINK: ATTIVO";
    };

    ws.onmessage = function (event) {
      try {
        var msg = JSON.parse(event.data);
        if (msg.type === "data_update" && msg.data) {
          applyDataUpdate(msg.data, msg.trackers);
        } else if (msg.type === "config_update" && msg.data) {
          state.userSettings = msg.data;
        }
      } catch (e) {}
    };

    ws.onclose = function () {
      var linkPill = document.getElementById("noc-link-pill");
      var linkText = document.getElementById("noc-link-text");
      if (linkPill) linkPill.className = "noc-status-pill offline";
      if (linkText) linkText.textContent = "LINK: OFFLINE";
      setTimeout(connectWebSocket, 5000);
    };

    ws.onerror = function () {
      ws.close();
    };
  }

  function fetchInitialData() {
    // 1. Fetch surveyed state (inverters, strings, trackers, problems)
    fetch("/api/plant/surveyed/state", { credentials: "same-origin" })
      .then(function (r) { return r.ok ? r.json() : null; })
      .then(function (data) {
        if (!data) return;
        state.surveyedState = data;
        if (data.inverters) updateInverterTowers(data.inverters);
        if (data.trackers) updateTrackerPanel(data.trackers, data);
        if (data.strings) updateStringPanel(data.strings, data.problems);
        updateActiveIssues(data.problems);
        drawMapSpotBeacons();
      })
      .catch(function () {});

    // 2. Fetch plants summary (macro KPIs)
    fetch("/api/plants/summary", { credentials: "same-origin" })
      .then(function (r) { return r.ok ? r.json() : null; })
      .then(function (data) {
        if (!data) return;
        if (data.active_power != null) {
          var mw = (data.active_power / 1000).toFixed(2);
          setText("kpi-total-power", mw);
          setText("kpi-total-power-kw", data.active_power.toLocaleString() + " kW erogati");
          var fill = document.getElementById("kpi-power-fill");
          if (fill) fill.style.width = Math.min(100, Math.round((data.active_power / 7500) * 100)) + "%";
        }
        if (data.daily_energy != null) {
          var mwh = (data.daily_energy / 1000).toFixed(2);
          setText("kpi-daily-energy", mwh);
          setText("kpi-daily-energy-kwh", data.daily_energy.toLocaleString() + " kWh cumulati");
        }
        if (data.inverters_online != null) {
          setText("kpi-inv-online", data.inverters_online);
        }
      })
      .catch(function () {});

    // 3. Fallback polling every 8s
    setInterval(function () {
      fetch("/api/plant/surveyed/state", { credentials: "same-origin" })
        .then(function (r) { return r.ok ? r.json() : null; })
        .then(function (data) {
          if (!data) return;
          state.surveyedState = data;
          if (data.inverters) updateInverterTowers(data.inverters);
          if (data.trackers) updateTrackerPanel(data.trackers, data);
          if (data.strings) updateStringPanel(data.strings, data.problems);
          updateActiveIssues(data.problems);
          drawMapSpotBeacons();
        })
        .catch(function () {});
    }, 8000);
  }

  function applyDataUpdate(data, trackers) {
    if (!data) return;

    var macro = data.macro_health || {};
    var sensors = data.sensor_data || {};

    if (macro.total_ac_power_mw != null) {
      var mw = macro.total_ac_power_mw.toFixed(2);
      setText("kpi-total-power", mw);
      setText("kpi-total-power-kw", (macro.total_ac_power_mw * 1000).toFixed(0) + " kW erogati");
      var pFill = document.getElementById("kpi-power-fill");
      if (pFill) pFill.style.width = Math.min(100, Math.round((macro.total_ac_power_mw / 7.5) * 100)) + "%";
    }

    if (macro.total_energy_mwh != null) {
      var mwh = macro.total_energy_mwh.toFixed(2);
      setText("kpi-daily-energy", mwh);
      setText("kpi-daily-energy-kwh", (macro.total_energy_mwh * 1000).toFixed(0) + " kWh cumulati");
    }

    if (macro.avg_pr != null) {
      setText("kpi-avg-pr", macro.avg_pr.toFixed(1));
      var prFill = document.getElementById("kpi-pr-fill");
      if (prFill) prFill.style.width = Math.min(100, Math.round(macro.avg_pr)) + "%";
    }

    if (macro.poa != null || sensors["Irraggiamento (JB1_POA-1) [W/m]"] != null) {
      var poaVal = macro.poa || sensors["Irraggiamento (JB1_POA-1) [W/m]"] || 0;
      setText("kpi-poa", poaVal.toFixed(0));
      var poaFill = document.getElementById("kpi-poa-fill");
      if (poaFill) poaFill.style.width = Math.min(100, Math.round((poaVal / 1000) * 100)) + "%";
    }

    if (macro.online != null) {
      setText("kpi-inv-online", macro.online);
    }

    if (data.system_id) {
      setText("noc-plant-id", data.system_id);
    }

    if (trackers) {
      updateTrackerPanel(trackers, null);
    }
  }

  function setText(id, val) {
    var el = document.getElementById(id);
    if (el) el.textContent = val;
  }
})();
