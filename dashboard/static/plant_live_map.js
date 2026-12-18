/*
 * plant_live_map.js - live electrical layer for the surveyed plant map + "Sala controllo".
 *
 * Map overlay (patches PlantMapSurveyed, no change to the map itself):
 *   MV cables  TX -> Cabina Centrale (Area 6, on the road), label = TX kW, cabin = plant kW
 *   AC cables  inverter -> its TX, label = inverter kW            (from zoom LOD_AC)
 *   DC cables  string -> its inverter, label = string current A   (from zoom LOD_STR, on-screen only)
 * Data: GET /api/plant/live (Logger4000, every minute).
 *
 * Sala controllo (v2): full-screen map, one-line KPI bar (plant MW, per-TX MW,
 * inverters running, alarms, LIM), compact problem list; when nobody touches
 * the screen it cycles through the problems on the map.
 */
(function () {
  "use strict";

  var NS = "http://www.w3.org/2000/svg";
  var CABIN = { x: 291684, y: 4183136 };   // Cabina Centrale: Area 6, main road / entrance junction
  var LOD_AC = 3;     // px per metre: inverter kW labels
  var LOD_STR = 6;    // px per metre: string cables + currents
  var MAX_STR = 900;
  var POLL_MS = 30000;
  var LIVE = null, LIVE_ERR = null;
  var maps = [];
  var listeners = [];

  function sv(t, a) {
    var e = document.createElementNS(NS, t);
    for (var k in a) if (a[k] != null) e.setAttribute(k, a[k]);
    return e;
  }
  function kwTxt(kw) {
    if (kw == null || isNaN(kw)) return "—";
    return Math.abs(kw) >= 1000 ? (kw / 1000).toFixed(2) + " MW" : Math.round(kw) + " kW";
  }
  function aTxt(a) { return a == null ? "—" : (a < 10 ? a.toFixed(1) : String(Math.round(a))); }
  function median(arr) {
    var v = arr.filter(function (x) { return x != null && !isNaN(x); }).sort(function (a, b) { return a - b; });
    if (!v.length) return null;
    var h = v.length >> 1;
    return v.length % 2 ? v[h] : (v[h - 1] + v[h]) / 2;
  }

  /* ------------------------------------------------------------ live states */
  function producing() { return !!(LIVE && !LIVE.stale && (LIVE.total_kw || 0) > 50); }

  function invState(id) {
    var i = LIVE && LIVE.inverters && LIVE.inverters[id];
    if (!LIVE || LIVE.stale || !i) return "nd";
    if (!i.online) return "bad";
    if (!i.run) return producing() ? "bad" : "idle";
    if ((i.kw || 0) <= 0.5 && producing()) return "bad";
    if ((i.kw || 0) <= 0.5) return "idle";
    return "ok";
  }
  var invMedCache = {};
  function invStrMedian(invId) {
    if (invMedCache[invId] !== undefined) return invMedCache[invId];
    var i = LIVE && LIVE.inverters && LIVE.inverters[invId];
    return (invMedCache[invId] = i && i.a ? median(i.a.filter(function (x) { return x > 0.05; })) : null);
  }
  function strState(sid) {
    if (!LIVE || LIVE.stale) return "nd";
    var a = LIVE.strings ? LIVE.strings[sid] : null;
    var inv = sid.split("-STR")[0];
    var st = invState(inv);
    if (st === "bad") return "bad";
    var med = invStrMedian(inv);
    if (a == null) return "nd";
    if (!med || med < 0.5) return "idle";
    if (a < 0.05) return "bad";
    if (a < 0.6 * med) return "warn";
    return "ok";
  }

  /* ------------------------------------------------------------ geometry */
  function label(g, cls, x, y, dx, dy, anchor) {
    var grp = sv("g", { class: "pln-l " + cls });
    grp._x = x; grp._y = y;
    var bg = sv("rect", { class: "pln-lbg", rx: 3, ry: 3, height: 15 });
    var t = sv("text", { class: "pln-lt", x: 0, y: 0 });
    grp.appendChild(bg); grp.appendChild(t);
    grp._bg = bg; grp._t = t; grp._dx = dx || 0; grp._dy = dy || 0; grp._anchor = anchor || "start";
    g.appendChild(grp);
    return grp;
  }
  function setLabel(grp, text, state) {
    if (grp._text !== text) {
      grp._text = text;
      grp._t.textContent = text;
      var w = text.length * 6.3 + 8;
      var x0 = grp._anchor === "middle" ? -w / 2 : (grp._anchor === "end" ? -w : 0);
      grp._bg.setAttribute("x", grp._dx + x0); grp._bg.setAttribute("y", grp._dy - 11);
      grp._bg.setAttribute("width", w);
      grp._t.setAttribute("x", grp._dx + x0 + 4); grp._t.setAttribute("y", grp._dy);
    }
    grp.setAttribute("class", grp.getAttribute("class").replace(/ s-\w+/g, "") + (state ? " s-" + state : ""));
  }
  function quad(a, b, bend) {
    // quadratic curve a -> b bent sideways by `bend` metres; returns path + midpoint
    var mx = (a.x + b.x) / 2, my = (a.y + b.y) / 2, dx = b.x - a.x, dy = b.y - a.y;
    var len = Math.sqrt(dx * dx + dy * dy) || 1;
    var cx = mx - dy / len * bend, cy = my + dx / len * bend;
    return { d: "M" + a.x + " " + a.y + " Q" + cx + " " + cy + " " + b.x + " " + b.y,
             x: 0.25 * a.x + 0.5 * cx + 0.25 * b.x, y: 0.25 * a.y + 0.5 * cy + 0.25 * b.y };
  }

  function netBuild(m) {
    var L = m.layout;
    if (!L || !m.scene) return;
    if (maps.indexOf(m) < 0) maps.push(m);
    var kids = m.scene.childNodes, gDev = kids[5] || null;
    var gStr = sv("g", { class: "pln-str" }), gNet = sv("g", { class: "pln-net" });
    var gLab = sv("g", { class: "pln-lab" }), gStrLab = sv("g", { class: "pln-strlab" });
    m.scene.insertBefore(gStr, gDev);
    m.scene.insertBefore(gNet, gDev);
    m.scene.appendChild(gStrLab);
    m.scene.appendChild(gLab);

    var tx = {}, inv = {};
    (m.txShapes || []).forEach(function (o) { tx[o.hit.dataset.tx] = { x: o.cx, y: o.cy }; });
    (m.invShapes || []).forEach(function (o) { inv[o.id] = { x: o.cx, y: o.cy }; });
    var cab = { x: m.px(CABIN.x), y: m.py(CABIN.y) };
    var net = m.net = { gStr: gStr, gStrLab: gStrLab, inv: inv, ac: {}, mv: {}, labels: [], strs: [] };

    // MV: each TX -> Cabina Centrale. TX2 crosses the field next to TX1, so it bends south.
    var BEND = { TX1: 0, TX2: -45, TX3: 25 };
    Object.keys(tx).sort().forEach(function (id) {
      var q = quad(tx[id], cab, BEND[id] || 0);
      var p = sv("path", { class: "pln-mv", d: q.d });
      p.dataset.tx = id;
      gNet.appendChild(p);
      var lb = label(gLab, "pln-mvl", q.x, q.y, 0, 4, "middle");
      net.mv[id] = { path: p, label: lb };
      net.labels.push(lb);
    });
    // AC: inverter -> its TX
    Object.keys(inv).forEach(function (id) {
      var t = tx[id.slice(0, 3)];
      if (!t) return;
      var p = sv("path", { class: "pln-ac", d: "M" + inv[id].x + " " + inv[id].y + " L" + t.x + " " + t.y });
      p.dataset.inv = id;
      gNet.appendChild(p);
      var lb = label(gLab, "pln-acl", inv[id].x, inv[id].y, 7, -6, "start");
      net.ac[id] = { path: p, label: lb };
      net.labels.push(lb);
    });
    // Cabina Centrale node + plant total
    var node = sv("g", { class: "pln-l pln-cab" });
    node._x = cab.x; node._y = cab.y;
    node.appendChild(sv("rect", { class: "pln-cabbox", x: -7, y: -7, width: 14, height: 14, rx: 2 }));
    gLab.appendChild(node);
    net.labels.push(node);
    net.cab = label(gLab, "pln-cabl", cab.x, cab.y, -12, 4, "end");
    net.labels.push(net.cab);
    // strings (drawn on demand)
    L.trackers.forEach(function (t) {
      var n = t.strings.length || 1, top = m.py(t.y0), span = (t.y0 - t.y1) / n;
      t.strings.forEach(function (sid, i) {
        net.strs.push({ id: sid, trk: t.id, inv: sid.split("-STR")[0], x: m.px(t.x), y: top + (i + 0.5) * span });
      });
    });
    netPaint(m);
    netApply(m);
    if (window.__v2DrawBeacons) setTimeout(window.__v2DrawBeacons, 0);   // draw() wiped the problem beacons
  }

  function netPaint(m) {
    var net = m.net;
    if (!net) return;
    var on = !!(LIVE && !LIVE.stale);
    Object.keys(net.ac).forEach(function (id) {
      var st = invState(id), i = on && LIVE.inverters[id];
      net.ac[id].path.setAttribute("class", "pln-ac s-" + st);
      setLabel(net.ac[id].label, i ? (i.online ? kwTxt(i.kw) : "OFF") : "—", st);
    });
    Object.keys(net.mv).forEach(function (id) {
      var t = on && LIVE.tx[id];
      var st = !on ? "nd" : (!t || t.error ? "bad" : ((t.kw || 0) > 1 ? "ok" : "idle"));
      net.mv[id].path.setAttribute("class", "pln-mv s-" + st);
      setLabel(net.mv[id].label, id + " " + (t ? (t.error ? "N/D" : kwTxt(t.kw)) : "—"), st);
    });
    setLabel(net.cab, "CABINA CENTRALE " + (on ? kwTxt(LIVE.total_kw) : "—"), on ? (producing() ? "ok" : "idle") : "nd");
    net.strKey = null;
    netStrings(m);
  }

  function netApply(m) {
    var net = m.net;
    if (!net || !m.svg) return;
    var pxm = m.fit * m.k;
    if (!pxm || !isFinite(pxm)) return;
    var s = 1 / pxm;
    m.svg.classList.add("pln-on");
    m.svg.classList.toggle("pln-lod-ac", pxm >= LOD_AC);
    m.svg.classList.toggle("pln-lod-str", pxm >= LOD_STR);
    net.labels.forEach(function (l) {
      l.setAttribute("transform", "translate(" + l._x + " " + l._y + ") scale(" + s + ")");
    });
    scaleBeacons(m);
    netStrings(m);
  }

  // v2 problem beacons are drawn in metres for the full-plant view: keep that screen size
  function scaleBeacons(m) {
    var pxm = m.fit * m.k;
    var f = Math.min(1, 2 / pxm);    // the pulse animates r in CSS, so scale with a transform
    Array.prototype.forEach.call(m.scene.querySelectorAll(".svm-beacon-layer circle"), function (c) {
      var x = +c.getAttribute("cx"), y = +c.getAttribute("cy");
      c.setAttribute("transform", "translate(" + x + " " + y + ") scale(" + f + ") translate(" + -x + " " + -y + ")");
    });
  }
  window.PlantLive_scaleBeacons = function (m) { try { scaleBeacons(m); } catch (e) {} };

  // string cables + currents for the strings on screen
  function netStrings(m) {
    var net = m.net;
    if (!net) return;
    cancelAnimationFrame(net.frame);
    net.frame = requestAnimationFrame(function () {
      var pxm = m.fit * m.k;
      var r = m.svg.getBoundingClientRect();
      var x0 = (-m.ox * m.fit - (r.width - m.VW * m.fit) / 2) / pxm;
      var y0 = (-m.oy * m.fit - (r.height - m.VH * m.fit) / 2) / pxm;
      var x1 = x0 + r.width / pxm, y1 = y0 + r.height / pxm;
      var key = pxm >= LOD_STR ? [x0, y0, x1, y1].map(Math.round).join(",") + "|" + (LIVE && LIVE.timestamp) : "off";
      if (key === net.strKey) {
        net.strLabels && net.strLabels.forEach(function (l) {
          l.setAttribute("transform", "translate(" + l._x + " " + l._y + ") scale(" + 1 / pxm + ")");
        });
        return;
      }
      net.strKey = key;
      while (net.gStr.firstChild) net.gStr.removeChild(net.gStr.firstChild);
      while (net.gStrLab.firstChild) net.gStrLab.removeChild(net.gStrLab.firstChild);
      net.strLabels = [];
      if (pxm < LOD_STR) return;
      var fl = document.createDocumentFragment(), fb = document.createDocumentFragment(), n = 0, s = 1 / pxm;
      for (var i = 0; i < net.strs.length && n < MAX_STR; i++) {
        var o = net.strs[i];
        if (o.x < x0 - 2 || o.x > x1 + 2 || o.y < y0 - 2 || o.y > y1 + 2) continue;
        var to = net.inv[o.inv];
        if (!to) continue;
        var st = strState(o.id);
        var ln = sv("line", { class: "pln-dc s-" + st, x1: o.x, y1: o.y, x2: to.x, y2: to.y });
        ln.dataset.str = o.id; ln.dataset.trk = o.trk;
        fl.appendChild(ln);
        var a = LIVE && LIVE.strings ? LIVE.strings[o.id] : null;
        var lb = label(fb, "pln-dcl", o.x, o.y, 0, 4, "middle");
        setLabel(lb, aTxt(a), st);
        lb.setAttribute("transform", "translate(" + o.x + " " + o.y + ") scale(" + s + ")");
        net.strLabels.push(lb);
        n++;
      }
      net.gStr.appendChild(fl);
      net.gStrLab.appendChild(fb);
    });
  }

  function netTip(m, e) {
    if (!LIVE || !m.tip || !m.tip.classList.contains("on")) return;
    var d = e.target.dataset || {};
    var extra = "";
    if (d.inv && LIVE.inverters[d.inv]) {
      var i = LIVE.inverters[d.inv];
      extra = " · AC " + kwTxt(i.kw) + " · DC " + kwTxt(i.pdc) + (i.st ? " · " + i.st : "");
    } else if (d.str && LIVE.strings[d.str] != null) {
      var med = invStrMedian(d.str.split("-STR")[0]);
      extra = " · " + aTxt(LIVE.strings[d.str]) + " A live" + (med ? " (mediana " + aTxt(med) + " A)" : "");
    } else if (d.tx && LIVE.tx[d.tx]) {
      extra = " · " + kwTxt(LIVE.tx[d.tx].kw) + " · " + LIVE.tx[d.tx].running + "/" + LIVE.tx[d.tx].inverters + " in marcia";
    }
    if (extra) m.tip.textContent += extra;
  }

  /* ------------------------------------------------------------ patch map */
  function patch() {
    var P = window.PlantMapSurveyed && window.PlantMapSurveyed.prototype;
    if (!P || P._plnPatched) return !!P;
    P._plnPatched = true;
    var oDraw = P.draw, oApply = P.apply, oMove = P.onMove;
    P.draw = function () {
      oDraw.apply(this, arguments);
      try { netBuild(this); } catch (err) { console.error("plant_live_map", err); }
    };
    P.apply = function () {
      oApply.apply(this, arguments);
      try { netApply(this); } catch (err) { /* first apply runs before netBuild */ }
    };
    P.onMove = function (e) {
      oMove.apply(this, arguments);
      try { netTip(this, e); } catch (err) {}
    };
    return true;
  }
  patch();

  /* ------------------------------------------------------------ data */
  function poll() {
    fetch("/api/plant/live", { credentials: "same-origin" })
      .then(function (r) { if (!r.ok) throw new Error("HTTP " + r.status); return r.json(); })
      .then(function (j) { LIVE = j; LIVE_ERR = null; })
      .catch(function (e) { LIVE_ERR = e.message; })
      .then(function () {
        invMedCache = {};
        maps.forEach(function (m) { if (m.svg && m.svg.isConnected) netPaint(m); });
        listeners.forEach(function (f) { try { f(LIVE); } catch (e) {} });
      });
  }
  window.PlantLive = {
    get data() { return LIVE; },
    onUpdate: function (f) { listeners.push(f); if (LIVE) f(LIVE); },
    invState: invState, strState: strState, kwTxt: kwTxt, aTxt: aTxt, invStrMedian: invStrMedian,
  };

  /* ------------------------------------------------------------ CSS */
  var css = [
    ".svm-svg .pln-net path,.svm-svg .pln-str line{fill:none;vector-effect:non-scaling-stroke;stroke-linecap:round}",
    ".pln-mv{stroke:#f59e0b;stroke-width:3.2px;opacity:.9}",
    ".pln-mv.s-idle,.pln-mv.s-nd{stroke:#94a3b8;opacity:.45}",
    ".pln-mv.s-bad{stroke:#ef4444;stroke-dasharray:6 4}",
    ".pln-ac{stroke:#22d3ee;stroke-width:1.6px;opacity:.75}",
    ".pln-ac.s-idle,.pln-ac.s-nd{stroke:#64748b;opacity:.4}",
    ".pln-ac.s-bad{stroke:#ef4444;opacity:1;stroke-width:2.2px;stroke-dasharray:5 3}",
    ".pln-dc{stroke-width:1px;opacity:.55}",
    ".pln-dc.s-ok{stroke:#34d399}.pln-dc.s-warn{stroke:#fbbf24;opacity:.9}.pln-dc.s-bad{stroke:#ef4444;opacity:1;stroke-width:1.6px}",
    ".pln-dc.s-idle,.pln-dc.s-nd{stroke:#64748b;opacity:.35}",
    ".pln-l{pointer-events:none}",
    ".pln-lbg{fill:rgba(6,10,18,.86);stroke:rgba(148,163,184,.35);stroke-width:.6}",
    ".pln-lt{font:600 10.5px 'JetBrains Mono',ui-monospace,monospace;fill:#e2e8f0}",
    ".pln-l.s-ok .pln-lt{fill:#a5f3fc}.pln-l.s-bad .pln-lt{fill:#fca5a5}.pln-l.s-warn .pln-lt{fill:#fde68a}",
    ".pln-l.s-idle .pln-lt,.pln-l.s-nd .pln-lt{fill:#94a3b8}",
    ".pln-l.s-bad .pln-lbg{stroke:#ef4444}",
    ".pln-mvl .pln-lt{fill:#fcd34d}.pln-mvl .pln-lbg{stroke:rgba(245,158,11,.7)}",
    ".pln-dcl .pln-lt{font-size:9.5px}.pln-dcl.s-ok .pln-lt{fill:#86efac}",
    ".pln-cabbox{fill:#f59e0b;stroke:#0b0f17;stroke-width:2}",
    ".pln-cabl .pln-lt{fill:#fde68a;font-size:11.5px}.pln-cabl .pln-lbg{stroke:#f59e0b}",
    /* level of detail: inverter kW from LOD_AC, strings from LOD_STR */
    ".svm-svg .pln-acl{display:none}.svm-svg.pln-lod-ac .pln-acl{display:inline}",
    ".svm-svg.pln-lod-str .pln-acl .pln-lt{font-size:11.5px}",
  ].join("\n");
  var st = document.createElement("style");
  st.textContent = css;
  document.head.appendChild(st);

  /* ============================================================ SALA CONTROLLO (v2) */
  function initWall() {
    var header = document.querySelector(".noc-header");
    var fsBtn = document.getElementById("noc-btn-fullscreen");
    var section = document.getElementById("overview-map-section");
    if (!header || !fsBtn || !section) return;          // not the v2 page

    var btn = document.createElement("button");
    btn.id = "noc-btn-wall";
    btn.className = "noc-btn";
    btn.title = "Sala controllo: mappa live a schermo intero (Esc per uscire)";
    btn.innerHTML = '<i data-lucide="monitor" style="width:15px;height:15px"></i><span>SALA CONTROLLO</span>';
    fsBtn.parentNode.insertBefore(btn, fsBtn);
    if (window.lucide) window.lucide.createIcons();

    var bar = document.createElement("div");
    bar.id = "plw-bar";
    bar.innerHTML =
      '<div class="plw-total"><b id="plw-total">--</b><span>MW</span></div>' +
      '<div class="plw-tx" id="plw-tx"></div>' +
      '<div class="plw-kpi"><b id="plw-run">--</b><span>inverter in marcia</span></div>' +
      '<div class="plw-kpi plw-red"><b id="plw-red">0</b><span>critici</span></div>' +
      '<div class="plw-kpi plw-yel"><b id="plw-yel">0</b><span>avvisi</span></div>' +
      '<div class="plw-chip" id="plw-lim">LIM --</div>' +
      '<div class="plw-spacer"></div>' +
      '<div class="plw-auto" id="plw-auto" title="Giro automatico sui problemi quando nessuno usa lo schermo">AUTO</div>' +
      '<div class="plw-age" id="plw-age">--</div>' +
      '<div class="plw-clock" id="plw-clock">--:--</div>' +
      '<button class="plw-exit" id="plw-exit" title="Esci (Esc)">✕</button>';
    var list = document.createElement("aside");
    list.id = "plw-list";
    document.body.appendChild(bar);
    document.body.appendChild(list);

    var W = { on: false, items: [], idx: -1, lastTouch: 0, surveyed: null, limit: null, pausedKiosk: false, timer: null };

    function mapInst() {
      return maps.filter(function (m) { return m.root && m.root.id === "surveyed-map-root" && m.svg && m.svg.isConnected; }).pop();
    }
    function refit() {
      var m = mapInst();
      if (!m) return;
      setTimeout(function () { m.measure(); m.fitAll(); }, 80);
    }
    function enter() {
      if (W.on) return;
      W.on = true;
      document.body.classList.add("pl-wall");
      var pause = document.getElementById("noc-btn-toggle-rotate");
      if (pause && !pause.classList.contains("paused")) { pause.click(); W.pausedKiosk = true; }
      if (!document.fullscreenElement && document.documentElement.requestFullscreen) {
        document.documentElement.requestFullscreen().catch(function () {});
      }
      W.lastTouch = 0; W.idx = -1;
      refit(); fetchExtra(); render();
      W.timer = setInterval(tick, 1000);
    }
    function exit() {
      if (!W.on) return;
      W.on = false;
      document.body.classList.remove("pl-wall");
      clearInterval(W.timer);
      if (W.pausedKiosk) {
        var pause = document.getElementById("noc-btn-toggle-rotate");
        if (pause && pause.classList.contains("paused")) pause.click();
        W.pausedKiosk = false;
      }
      if (document.fullscreenElement) document.exitFullscreen().catch(function () {});
      refit();
    }
    btn.addEventListener("click", function () { W.on ? exit() : enter(); });
    document.getElementById("plw-exit").addEventListener("click", exit);
    document.addEventListener("keydown", function (e) { if (e.key === "Escape") exit(); });
    document.addEventListener("fullscreenchange", function () {
      if (!document.fullscreenElement && W.on) exit();
    });
    ["pointerdown", "wheel", "keydown"].forEach(function (ev) {
      section.addEventListener(ev, function () { W.lastTouch = Date.now(); }, { passive: true });
    });

    function fetchExtra() {
      fetch("/api/plant/surveyed/state", { credentials: "same-origin" })
        .then(function (r) { return r.ok ? r.json() : null; })
        .then(function (j) { if (j && !j.error) { W.surveyed = j; render(); } }).catch(function () {});
      fetch("/api/power_limit", { credentials: "same-origin" })
        .then(function (r) { return r.ok ? r.json() : null; })
        .then(function (j) { if (j) { W.limit = j; render(); } }).catch(function () {});
    }
    setInterval(function () { if (W.on) fetchExtra(); }, 30000);
    window.PlantLive.onUpdate(function () { if (W.on) render(); });

    /* --- problems: live (1 min) first, then limit, then VCOM/watchdog (15 min) --- */
    function shortEl(id) {
      return String(id || "").replace(/^TRACKER\s*/i, "TRK ").replace(/-INV(\d+)-STR(\d+)$/, "-$1 S$2")
        .replace(/-INV(\d+)-MPPT(\d+)$/, "-$1 M$2").replace(/-INV(\d+)$/, "-$1");
    }
    var TYPE_SHORT = { "CORRENTE DC": "DC", "TRACKER": "Tracker", "STRINGA": "Stringa", "AC": "AC",
                       "ISOLAMENTO": "ISO", "TEMPERATURA": "Temp", "COMUNICAZIONE": "Com" };
    function shortMsg(p, id) {
      var msg = String(p.message || "").replace(id + ": ", "").replace(/^[^:]{0,40}\): /, "");
      var type = TYPE_SHORT[p.type || p.key] || p.type || p.key || "";
      var m;
      if ((m = /([\d.]+) A,? sotto la soglia di ([\d.]+) A/i.exec(msg))) return type + " " + m[1] + " A < " + m[2] + " A";
      if ((m = /PR al ([\d.]+) ?%/i.exec(msg))) return "PR " + m[1] + " %";
      if ((m = /([\d.]+) A vs media ([\d.]+) A/i.exec(msg))) return type + " " + m[1] + " A / " + m[2] + " A";
      if (/scollegat|circuito aperto/i.test(msg)) return type + " 0 A scollegata";
      return (type ? type + " · " : "") + msg;
    }
    function collect() {
      var out = [], seen = {};
      function add(o) {
        var k = o.kind + "|" + o.id;
        if (seen[k]) return;
        seen[k] = 1; out.push(o);
      }
      var L = LIVE && !LIVE.stale ? LIVE : null;
      if (L) {
        Object.keys(L.tx || {}).forEach(function (t) {
          if (L.tx[t].error) add({ sev: "red", kind: "tx", id: t, el: t, what: "Logger non raggiungibile", src: "LIVE" });
        });
        Object.keys(L.inverters || {}).sort().forEach(function (id) {
          var i = L.inverters[id], st = invState(id);
          if (st !== "bad" || (L.tx[id.slice(0, 3)] || {}).error) return;
          add({ sev: "red", kind: "inverter", id: id, el: shortEl(id),
                what: !i.online ? "OFFLINE" : (!i.run ? "Fermo · " + (i.st || "") : "0 kW"), src: "LIVE" });
        });
        if (producing()) {
          Object.keys(L.strings || {}).sort().forEach(function (sid) {
            var s = strState(sid);
            if (s !== "bad" && s !== "warn") return;
            if (invState(sid.split("-STR")[0]) === "bad") return;
            var med = invStrMedian(sid.split("-STR")[0]);
            add({ sev: s === "bad" ? "red" : "yellow", kind: "string", id: sid, el: shortEl(sid),
                  what: aTxt(L.strings[sid]) + " A / " + aTxt(med) + " A", src: "LIVE" });
          });
        }
      }
      var lim = W.limit && !W.limit.stale && W.limit.latest;
      if (lim) {
        (lim.problems || []).forEach(function (p) {
          var inv = (lim.inverters || []).filter(function (i) { return i.tx === p.tx && i.inverter === p.inverter; })[0];
          var id = inv ? p.tx + "-INV" + String(inv.num).padStart(2, "0") : p.tx;
          add({ sev: p.level === "critical" ? "red" : "yellow", kind: inv ? "inverter" : "tx", id: id,
                el: inv ? shortEl(id) : p.tx, what: "LIM · " + (p.detail || p.status), src: "LIM" });
        });
        if (lim.curtailment_active) {
          add({ sev: "yellow", kind: "plant", id: "curt", el: "IMPIANTO",
                what: "Limitazione esterna " + lim.ppc_limit_pct + " %", src: "LIM" });
        }
      }
      ((W.surveyed && W.surveyed.problems) || []).forEach(function (p) {
        var id = p.element || (p.mppts && p.mppts[0]) || (p.trackers && p.trackers[0]) || (p.inverters && p.inverters[0]) || "";
        var kind = p.scope === "tx" ? "tx" : /STR/.test(id) ? "string" : /MPPT/.test(id) ? "mppt"
          : /TRACKER/i.test(id) ? "tracker" : /INV/.test(id) ? "inverter" : "plant";
        add({ sev: p.severity === "red" ? "red" : "yellow", kind: kind, id: id, el: shortEl(id) || "IMPIANTO",
              what: shortMsg(p, id), full: p.message, src: "VCOM" });
      });
      out.sort(function (a, b) { return (a.sev === "red" ? 0 : 1) - (b.sev === "red" ? 0 : 1); });
      return out;
    }

    function fly(it) {
      var m = mapInst();
      if (!m) return;
      if (!it) { m.select(null); m.fitAll(); return; }
      if (it.kind === "plant") { m.select(null); m.fitAll(); return; }
      try { m.select({ kind: it.kind, id: it.id }); } catch (e) { m.fitAll(); }
    }

    function render() {
      if (!W.on) return;
      var L = LIVE && !LIVE.stale ? LIVE : null;
      document.getElementById("plw-total").textContent = L ? (L.total_kw / 1000).toFixed(2) : "--";
      document.getElementById("plw-tx").innerHTML = ["TX1", "TX2", "TX3"].map(function (t) {
        var x = L && L.tx[t];
        var cls = !x ? "nd" : x.error ? "bad" : "";
        return '<span class="plw-txi ' + cls + '"><i>' + t + "</i>" + (x ? (x.error ? "N/D" : kwTxt(x.kw)) : "--") + "</span>";
      }).join("");
      var run = 0, tot = 0;
      if (L) Object.keys(L.inverters).forEach(function (k) { tot++; if (L.inverters[k].run) run++; });
      document.getElementById("plw-run").textContent = L ? run + "/" + tot : "--";
      var lim = W.limit && W.limit.latest;
      var limEl = document.getElementById("plw-lim");
      if (lim) {
        limEl.textContent = "LIM " + (lim.ppc_limit_pct != null ? lim.ppc_limit_pct.toFixed(1) + "%" : "--");
        limEl.className = "plw-chip " + (lim.critical ? "bad" : lim.curtailment_active ? "warn" : "ok");
        limEl.title = lim.curtailment_active ? "Limitazione esterna attiva" : "Limite standard " + (lim.standard_limit_pct || 87.6) + "%";
      }
      var age = document.getElementById("plw-age");
      age.textContent = LIVE && LIVE.age_s != null ? "dati " + (LIVE.age_s < 90 ? LIVE.age_s + " s" : Math.round(LIVE.age_s / 60) + " min") : (LIVE_ERR || "--");
      age.className = "plw-age" + (!LIVE || LIVE.stale ? " bad" : "");

      W.items = collect();
      var red = W.items.filter(function (i) { return i.sev === "red"; }).length;
      document.getElementById("plw-red").textContent = red;
      document.getElementById("plw-yel").textContent = W.items.length - red;
      bar.classList.toggle("alarm", red > 0);

      list.innerHTML = W.items.length ? "" : '<div class="plw-empty">✓ Nessun problema</div>';
      W.items.slice(0, 60).forEach(function (it, n) {
        var row = document.createElement("div");
        row.className = "plw-it " + it.sev + (n === W.idx ? " cur" : "");
        row.title = (it.full || it.what) + " · fonte " + it.src;
        row.innerHTML = '<i></i><b>' + it.el + '</b><span>' + it.what + '</span><em>' + it.src + "</em>";
        row.addEventListener("click", function () { W.lastTouch = Date.now(); W.idx = n; fly(it); render(); });
        list.appendChild(row);
      });
      if (W.items.length > 60) {
        var more = document.createElement("div");
        more.className = "plw-empty"; more.textContent = "+" + (W.items.length - 60) + " altri";
        list.appendChild(more);
      }
    }

    var CYCLE_S = 10, IDLE_S = 45, tickN = 0;
    function tick() {
      var d = new Date();
      document.getElementById("plw-clock").textContent =
        String(d.getHours()).padStart(2, "0") + ":" + String(d.getMinutes()).padStart(2, "0");
      var idle = Date.now() - W.lastTouch > IDLE_S * 1000;
      document.getElementById("plw-auto").classList.toggle("on", idle && W.items.length > 0);
      if (!idle || !W.items.length) return;
      if (++tickN % CYCLE_S) return;
      // problems one by one, then one slot on the whole plant
      W.idx = W.idx + 1 >= Math.min(W.items.length, 60) ? -1 : W.idx + 1;
      fly(W.idx < 0 ? null : W.items[W.idx]);
      render();
    }

    var wcss = [
      "#plw-bar,#plw-list{display:none}",
      "body.pl-wall{overflow:hidden}",
      "body.pl-wall .noc-header,body.pl-wall main>section:not(#overview-map-section),body.pl-wall .noc-kpi-ribbon{display:none!important}",
      "body.pl-wall #overview-map-section{position:fixed;top:52px;left:0;right:310px;bottom:0;z-index:60;padding:0!important;height:auto!important;margin:0;background:#04070e}",
      "body.pl-wall #overview-map-section .map-hud-bar,body.pl-wall .spot-problem-navigator{display:none!important}",
      "body.pl-wall #overview-map-section .map-stage-wrapper{height:100%!important;min-height:0!important;border:0;border-radius:0}",
      "body.pl-wall #surveyed-map-root .svm-header,body.pl-wall #surveyed-map-root .svm-subbar,body.pl-wall #surveyed-map-root .svm-side,body.pl-wall #surveyed-map-root .svm-foot,body.pl-wall #surveyed-map-root .svm-results{display:none!important}",
      "body.pl-wall #surveyed-map-root,body.pl-wall #surveyed-map-root .svm-grid,body.pl-wall #surveyed-map-root .svm-mapwrap{display:block;height:100%!important;min-height:0!important;border:0;border-radius:0;box-shadow:none;margin:0}",
      "body.pl-wall #surveyed-map-root .svm-svg{height:100%!important;min-height:0!important}",
      "body.pl-wall #plw-bar{display:flex;position:fixed;top:0;left:0;right:0;height:52px;z-index:61;align-items:center;gap:18px;padding:0 16px;background:#070b14;border-bottom:1px solid rgba(148,163,184,.18);font-family:Outfit,system-ui,sans-serif;color:#e2e8f0}",
      "#plw-bar.alarm{border-bottom-color:#ef4444;box-shadow:inset 0 -2px 0 #ef4444}",
      "#plw-bar b{font-family:'JetBrains Mono',ui-monospace,monospace;font-weight:700}",
      ".plw-total b{font-size:30px;color:#22d3ee}.plw-total span{margin-left:4px;color:#94a3b8;font-weight:600}",
      ".plw-tx{display:flex;gap:8px}.plw-txi{font:600 13px 'JetBrains Mono',monospace;padding:4px 8px;border-radius:6px;background:rgba(245,158,11,.1);color:#fcd34d}",
      ".plw-txi i{font-style:normal;color:#94a3b8;margin-right:6px}.plw-txi.bad{background:rgba(239,68,68,.18);color:#fca5a5}.plw-txi.nd{color:#64748b}",
      ".plw-kpi{display:flex;align-items:baseline;gap:5px}.plw-kpi b{font-size:18px}.plw-kpi span{font-size:11px;color:#94a3b8;text-transform:uppercase;letter-spacing:.04em}",
      ".plw-red b{color:#f87171}.plw-yel b{color:#fbbf24}",
      ".plw-chip{font:600 12px 'JetBrains Mono',monospace;padding:4px 9px;border-radius:999px;border:1px solid #334155;color:#94a3b8}",
      ".plw-chip.ok{border-color:#10b981;color:#6ee7b7}.plw-chip.warn{border-color:#f97316;color:#fdba74}.plw-chip.bad{border-color:#ef4444;color:#fca5a5}",
      ".plw-spacer{flex:1}.plw-age{font:12px 'JetBrains Mono',monospace;color:#64748b}.plw-age.bad{color:#f87171}",
      ".plw-auto{font:700 10px Outfit,sans-serif;letter-spacing:.1em;color:#334155;border:1px solid #1e293b;border-radius:4px;padding:2px 6px}.plw-auto.on{color:#22d3ee;border-color:#22d3ee}",
      ".plw-clock{font:700 20px 'JetBrains Mono',monospace;color:#cbd5e1}",
      ".plw-exit{background:none;border:1px solid #334155;color:#94a3b8;border-radius:6px;width:30px;height:30px;cursor:pointer;font-size:14px}.plw-exit:hover{color:#fff;border-color:#64748b}",
      "body.pl-wall #plw-list{display:block;position:fixed;top:52px;right:0;bottom:0;width:310px;z-index:61;overflow-y:auto;background:#060a12;border-left:1px solid rgba(148,163,184,.14);padding:6px 0;font-family:Outfit,system-ui,sans-serif}",
      ".plw-it{display:grid;grid-template-columns:10px auto 1fr auto;align-items:center;gap:8px;padding:6px 12px;cursor:pointer;border-left:3px solid transparent;font-size:12.5px;color:#cbd5e1}",
      ".plw-it:hover{background:rgba(148,163,184,.07)}.plw-it.cur{background:rgba(34,211,238,.1);border-left-color:#22d3ee}",
      ".plw-it i{width:8px;height:8px;border-radius:50%;background:#fbbf24}.plw-it.red i{background:#ef4444;box-shadow:0 0 6px #ef4444}",
      ".plw-it b{font:700 12px 'JetBrains Mono',monospace;color:#f1f5f9;white-space:nowrap}",
      ".plw-it span{white-space:nowrap;overflow:hidden;text-overflow:ellipsis;color:#94a3b8}",
      ".plw-it em{font:600 9px Outfit,sans-serif;font-style:normal;color:#475569;letter-spacing:.06em}",
      ".plw-empty{padding:18px;color:#6ee7b7;text-align:center;font-size:13px}",
      "#noc-btn-wall{display:inline-flex;align-items:center;gap:6px}",
    ].join("\n");
    var ws = document.createElement("style");
    ws.textContent = wcss;
    document.head.appendChild(ws);
    window.PlantWall = { enter: enter, exit: exit };
  }

  function start() {
    patch();
    poll();
    setInterval(poll, POLL_MS);
    initWall();
  }
  if (document.readyState === "loading") document.addEventListener("DOMContentLoaded", start);
  else start();
})();
