/* Dabba dispatch board.
 *
 * Talks to bridge/server.py over WebSocket /ws:
 *   {"type":"snapshot", meta, fleet[], plans[], alerts[], kpi, kpiHistory[], traffic[], decisions[]}
 *   {"type":"batch", items:[{"type":"fleet"|"plan"|"alert"|"kpi"|"traffic"|"decision", data}]}
 * Every field is treated as optional: topics may be empty and producers may lag the contract.
 */
(function () {
  "use strict";

  // ------------------------------------------------------------------ constants
  var HUB_FALLBACK = { lat: 12.9116, lon: 77.6446, label: "HSR-1" };
  var STYLE_URL = "https://basemaps.cartocdn.com/gl/dark-matter-gl-style/style.json";
  var C = { saffron: "#FF9F1C", teal: "#2EC4B6", amber: "#FFBF00", red: "#FF4D6D", naive: "#7D88A8" };
  var STALE_MS = 10000;          // pipeline pill turns red after this long without a message
  var TL_BEFORE_MIN = 5;         // timeline window: [now - 5, now + 55] sim minutes
  var TL_SPAN_MIN = 60;
  var STAGES = {
    gen: { name: "gen", block: "Custom Input Connector" },
    fleetstate: { name: "fleetstate", block: "Custom Transform" },
    dispatcher: { name: "dispatcher", block: "Custom Transform" },
    slaguard: { name: "slaguard", block: "Custom Transform" },
    bridge: { name: "bridge", block: "Output · WebSocket" }
  };
  var MINUS = "−";
  var ARROW = "→";

  // ---------------------------------------------------------------------- state
  var S = {
    meta: {},
    fleet: {},          // vanId -> fleet.state
    plans: {},          // vanId -> dispatch.plan
    alerts: {},         // alertId -> alert (with _rx order)
    kpi: null,
    kpiHistory: [],
    traffic: [],
    decisions: [],      // newest first
    selected: null,
    lastMsgAt: 0,       // performance.now() of last pipeline message
    lastSim: null,      // Date of latest simTs seen
    lastSimAt: 0,       // performance.now() when lastSim was received
    simSpeed: 4,
    connected: false,
    rx: 0
  };

  // --------------------------------------------------------------------- utils
  function $(id) { return document.getElementById(id); }
  function num(v, d) { return typeof v === "number" && isFinite(v) ? v : (d === undefined ? null : d); }
  function str(v, d) { return typeof v === "string" && v ? v : (d === undefined ? "" : d); }
  function arr(v) { return Array.isArray(v) ? v : []; }
  function obj(v) { return v && typeof v === "object" && !Array.isArray(v) ? v : {}; }
  function esc(v) {
    return String(v == null ? "" : v).replace(/[&<>"']/g, function (c) {
      return { "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c];
    });
  }
  function parseTs(v) {
    if (typeof v !== "string") return null;
    var t = Date.parse(v);
    return isNaN(t) ? null : new Date(t);
  }
  function signed(v, digits) {
    var n = num(v);
    if (n === null) return "–";
    var s = Math.abs(n).toFixed(digits === undefined ? 1 : digits);
    return (n < 0 ? MINUS : "+") + s;
  }
  function fmtNum(v, digits) {
    var n = num(v);
    if (n === null) return "–";
    var s = Math.abs(n).toFixed(digits || 0);
    return (n < 0 ? MINUS : "") + s;
  }
  var istFmt = (function () {
    try {
      return new Intl.DateTimeFormat("en-GB", { timeZone: "Asia/Kolkata", hour: "2-digit", minute: "2-digit", second: "2-digit", hour12: false });
    } catch (e) { return null; }
  })();
  var istShort = (function () {
    try {
      return new Intl.DateTimeFormat("en-GB", { timeZone: "Asia/Kolkata", hour: "2-digit", minute: "2-digit", hour12: false });
    } catch (e) { return null; }
  })();
  function ist(d, short) {
    if (!d) return "--:--";
    var f = short ? istShort : istFmt;
    if (f) return f.format(d);
    // fixed +05:30 fallback
    var x = new Date(d.getTime() + 330 * 60000);
    var p = function (n) { return (n < 10 ? "0" : "") + n; };
    return p(x.getUTCHours()) + ":" + p(x.getUTCMinutes()) + (short ? "" : ":" + p(x.getUTCSeconds()));
  }
  function simNow() {
    if (!S.lastSim) return null;
    // extrapolate between messages, but never more than 10 wall seconds
    var dt = Math.min(performance.now() - S.lastSimAt, 10000);
    return new Date(S.lastSim.getTime() + dt * S.simSpeed);
  }
  function noteSim(simTs) {
    var d = parseTs(simTs);
    if (!d) return;
    if (!S.lastSim || d.getTime() >= S.lastSim.getTime()) {
      S.lastSim = d;
      S.lastSimAt = performance.now();
    }
  }
  function slackClass(slack) {
    var s = num(slack);
    if (s === null) return "ok";
    if (s < 0) return "crit";
    if (s < 5) return "risk";
    return "ok";
  }
  function riskClass(risk) {
    var r = num(risk);
    if (r === null) return "ok";
    if (r >= 70) return "crit";
    if (r >= 40) return "risk";
    return "ok";
  }
  function classColor(c) { return c === "crit" ? C.red : c === "risk" ? C.amber : C.teal; }
  function vanShort(id) { var m = /(\d+)$/.exec(str(id)); return m ? m[1] : str(id, "?"); }
  function validLngLat(lat, lon) { return num(lat) !== null && num(lon) !== null && Math.abs(lat) <= 90 && Math.abs(lon) <= 180; }

  /** Worst slack / risk across a van's planned stops. */
  function vanWorst(vanId) {
    var stops = arr(obj(S.plans[vanId]).stops);
    var slack = null, risk = null;
    stops.forEach(function (s) {
      var sl = num(obj(s).slackMin), rk = num(obj(s).riskPct);
      if (sl !== null && (slack === null || sl < slack)) slack = sl;
      if (rk !== null && (risk === null || rk > risk)) risk = rk;
    });
    return { slack: slack, risk: risk, stops: stops.length };
  }
  function vanClass(vanId) {
    var f = obj(S.fleet[vanId]);
    if (f.status === "breakdown") return "crit";
    var w = vanWorst(vanId);
    var a = riskClass(w.risk), b = slackClass(w.slack);
    var rank = { ok: 0, risk: 1, crit: 2 };
    return rank[a] >= rank[b] ? a : b;
  }

  // ------------------------------------------------------------ count-up numbers
  function countTo(el, value, digits) {
    if (!el) return;
    var to = num(value);
    if (to === null) { el.textContent = "–"; el._v = null; return; }
    var from = num(el._v, to);
    el._v = to;
    if (from === to) { el.textContent = fmtNum(to, digits); return; }
    if (Math.abs(to - from) >= Math.pow(10, -(digits || 0))) {
      el.classList.remove("bump"); void el.offsetWidth; el.classList.add("bump");
    }
    var t0 = performance.now(), dur = 700;
    cancelAnimationFrame(el._raf);
    (function step(t) {
      var p = Math.min(1, (t - t0) / dur);
      var e = 1 - Math.pow(1 - p, 3);
      el.textContent = fmtNum(from + (to - from) * e, digits);
      if (p < 1) el._raf = requestAnimationFrame(step);
    })(t0);
  }

  // ======================================================================== MAP
  var map = null, mapReady = false;
  var vanMarkers = {};      // vanId -> {marker, el, arrow, chip, from, to, t0, dur, lastPing, heading}
  var stopMarkers = [];
  var trafficMarkers = {};  // eventId -> marker
  var seenTraffic = {};
  var suppressMapClick = 0;
  var hub = HUB_FALLBACK;
  var hotspots = [];

  function initMap() {
    if (typeof maplibregl === "undefined") { $("map-fallback").hidden = false; return; }
    try {
      map = new maplibregl.Map({
        container: "map",
        style: STYLE_URL,
        center: [hub.lon, hub.lat],
        zoom: 13.1,
        minZoom: 10,
        maxZoom: 17.5,
        attributionControl: { compact: true },
        dragRotate: false,
        pitchWithRotate: false
      });
    } catch (e) {
      console.warn("map init failed", e);
      $("map-fallback").hidden = false;
      map = null;
      return;
    }
    map.addControl(new maplibregl.NavigationControl({ showCompass: false }), "top-right");
    map.on("error", function (e) { console.warn("map error", e && e.error ? e.error.message : e); });
    map.on("load", function () {
      var empty = { type: "FeatureCollection", features: [] };
      ["traffic", "orders", "route", "ghost"].forEach(function (id) { map.addSource(id, { type: "geojson", data: empty }); });
      map.addLayer({ id: "traffic-fill", type: "fill", source: "traffic", paint: { "fill-color": C.red, "fill-opacity": 0.2 } });
      map.addLayer({ id: "traffic-line", type: "line", source: "traffic", paint: { "line-color": C.red, "line-opacity": 0.75, "line-width": 1.5 } });
      map.addLayer({ id: "ghost-line", type: "line", source: "ghost", layout: { "line-cap": "round", "line-join": "round" },
        paint: { "line-color": C.naive, "line-width": 2, "line-opacity": 0.75, "line-dasharray": [2, 2] } });
      map.addLayer({ id: "route-casing", type: "line", source: "route", layout: { "line-cap": "round", "line-join": "round" },
        paint: { "line-color": "#0B1020", "line-width": 6, "line-opacity": 0.8 } });
      map.addLayer({ id: "route-line", type: "line", source: "route", layout: { "line-cap": "round", "line-join": "round" },
        paint: { "line-color": C.saffron, "line-width": 3 } });
      map.addLayer({ id: "orders", type: "circle", source: "orders", paint: {
        "circle-radius": ["case", ["==", ["get", "express"], 1], 5, 4],
        "circle-color": ["get", "color"],
        "circle-stroke-color": "#0B1020",
        "circle-stroke-width": 1.5,
        "circle-opacity": ["case", ["==", ["get", "selected"], 1], 0, 0.95],
        "circle-stroke-opacity": ["case", ["==", ["get", "selected"], 1], 0, 1]
      } });
      mapReady = true;
      addHubMarker();
      renderTraffic();
      renderOrders();
      renderSelection();
    });
    map.on("click", function () {
      if (performance.now() - suppressMapClick < 300) return;
      selectVan(null);
    });
    requestAnimationFrame(animateVans);
  }

  function addHubMarker() {
    if (!map) return;
    var el = document.createElement("div");
    el.className = "hub-marker";
    el.textContent = str(hub.label, "HSR-1").replace(/ hub$/i, "");
    el.title = "Dark store hub";
    new maplibregl.Marker({ element: el }).setLngLat([hub.lon, hub.lat]).addTo(map);
  }

  /** Bearing in degrees from a to b ([lon,lat]). */
  function bearing(a, b) {
    var toR = Math.PI / 180, la1 = a[1] * toR, la2 = b[1] * toR, dl = (b[0] - a[0]) * toR;
    var y = Math.sin(dl) * Math.cos(la2);
    var x = Math.cos(la1) * Math.sin(la2) - Math.sin(la1) * Math.cos(la2) * Math.cos(dl);
    return (Math.atan2(y, x) / toR + 360) % 360;
  }

  function ensureVanMarker(vanId) {
    var m = vanMarkers[vanId];
    if (m || !map) return m;
    var el = document.createElement("div");
    el.className = "van";
    el.innerHTML = '<div class="van-arrow"><svg viewBox="0 0 24 24" aria-hidden="true"><path d="M12 2.5 L19.5 20.5 L12 16.2 L4.5 20.5 Z"/></svg></div><div class="van-chip"></div>';
    el.title = vanId;
    el.addEventListener("click", function (ev) {
      ev.stopPropagation();
      suppressMapClick = performance.now();
      selectVan(S.selected === vanId ? null : vanId);
    });
    m = { el: el, arrow: el.firstChild, chip: el.lastChild, from: null, to: null, t0: 0, dur: 1000, lastPing: 0, heading: 0, rot: 0 };
    m.marker = new maplibregl.Marker({ element: el, anchor: "center" });
    vanMarkers[vanId] = m;
    return m;
  }

  function updateVanMarker(vanId) {
    var f = obj(S.fleet[vanId]);
    if (!map || !validLngLat(f.lat, f.lon)) return;
    var m = ensureVanMarker(vanId);
    var pos = [f.lon, f.lat];
    var now = performance.now();
    if (!m.to) {
      m.from = m.to = pos;
      m.marker.setLngLat(pos).addTo(map);
    } else {
      var cur = m.marker.getLngLat();
      m.from = [cur.lng, cur.lat];
      // heading: from the producer when present, else from movement
      var moved = Math.abs(pos[0] - m.to[0]) + Math.abs(pos[1] - m.to[1]) > 1e-6;
      if (num(f.headingDeg) !== null) m.heading = f.headingDeg;
      else if (moved) m.heading = bearing(m.to, pos);
      m.to = pos;
    }
    var interval = m.lastPing ? now - m.lastPing : 1000;
    m.dur = Math.max(250, Math.min(3000, interval * 1.05));
    m.t0 = now;
    m.lastPing = now;
    m._done = false;
    // rotate via the shortest path so CSS transitions never spin the long way round
    var target = m.heading - (map.getBearing ? map.getBearing() : 0);
    var delta = ((target - m.rot) % 360 + 540) % 360 - 180;
    m.rot += delta;
    m.arrow.style.transform = "rotate(" + m.rot.toFixed(1) + "deg)";
    styleVanMarker(vanId);
  }

  function styleVanMarker(vanId) {
    var m = vanMarkers[vanId];
    if (!m) return;
    var f = obj(S.fleet[vanId]);
    var w = vanWorst(vanId);
    m.el.dataset.risk = vanClass(vanId);
    m.el.classList.toggle("is-selected", S.selected === vanId);
    var tag;
    if (f.status === "breakdown") tag = "<b>DOWN</b>";
    else if (w.slack !== null) tag = "<b>" + esc(signed(w.slack, w.slack > -10 && w.slack < 10 ? 1 : 0)) + "m</b>";
    else tag = '<b style="opacity:.6">idle</b>';
    m.chip.innerHTML = esc(vanShort(vanId)) + " " + tag;
  }

  function animateVans(t) {
    for (var id in vanMarkers) {
      var m = vanMarkers[id];
      if (!m.from || !m.to) continue;
      var p = Math.min(1, (t - m.t0) / m.dur);
      if (p >= 1 && m._done) continue;
      m._done = p >= 1;
      m.marker.setLngLat([m.from[0] + (m.to[0] - m.from[0]) * p, m.from[1] + (m.to[1] - m.from[1]) * p]);
    }
    requestAnimationFrame(animateVans);
  }

  function vanPos(vanId) {
    var m = vanMarkers[vanId];
    if (m && m.marker && m.to) { var ll = m.marker.getLngLat(); return [ll.lng, ll.lat]; }
    var f = obj(S.fleet[vanId]);
    return validLngLat(f.lat, f.lon) ? [f.lon, f.lat] : null;
  }

  function setData(id, fc) {
    if (!mapReady) return;
    var src = map.getSource(id);
    if (src) src.setData(fc);
  }

  function renderOrders() {
    if (!mapReady) return;
    var feats = [];
    Object.keys(S.plans).forEach(function (vanId) {
      arr(obj(S.plans[vanId]).stops).forEach(function (s) {
        s = obj(s);
        if (!validLngLat(s.lat, s.lon)) return;
        feats.push({ type: "Feature", geometry: { type: "Point", coordinates: [s.lon, s.lat] },
          properties: { color: classColor(slackClass(s.slackMin)), express: s.priority === "express" ? 1 : 0,
            selected: vanId === S.selected ? 1 : 0 } });
      });
    });
    setData("orders", { type: "FeatureCollection", features: feats });
  }

  /** Naive arm's route for the selected van index: starts at the shadow van's own position (plan.naivePos). */
  function ghostCoords(plan, fallbackStart) {
    var np = obj(plan.naivePos);
    var start = validLngLat(np.lat, np.lon) ? [np.lon, np.lat] : fallbackStart;
    return (start ? [start] : []).concat(arr(plan.naiveStops).map(obj)
      .filter(function (s) { return validLngLat(s.lat, s.lon); }).map(function (s) { return [s.lon, s.lat]; }));
  }

  function line(coords) {
    return { type: "FeatureCollection", features: coords.length >= 2 ? [{ type: "Feature", properties: {},
      geometry: { type: "LineString", coordinates: coords } }] : [] };
  }

  function renderSelection() {
    stopMarkers.forEach(function (m) { m.remove(); });
    stopMarkers = [];
    var card = $("van-card");
    var vanId = S.selected;
    Object.keys(vanMarkers).forEach(styleVanMarker);
    if (!vanId) {
      setData("route", line([]));
      setData("ghost", line([]));
      card.hidden = true;
      renderOrders();
      highlightTimeline();
      return;
    }
    var plan = obj(S.plans[vanId]);
    var start = vanPos(vanId);
    var stops = arr(plan.stops).map(obj).filter(function (s) { return validLngLat(s.lat, s.lon); })
      .sort(function (a, b) { return num(a.seq, 0) - num(b.seq, 0); });
    var routeCoords = (start ? [start] : []).concat(stops.map(function (s) { return [s.lon, s.lat]; }));
    setData("route", line(routeCoords));
    setData("ghost", line(ghostCoords(plan, start)));
    if (map) {
      stops.forEach(function (s, i) {
        var el = document.createElement("div");
        el.className = "stop-pin " + slackClass(s.slackMin);
        el.textContent = num(s.seq) !== null ? s.seq : i + 1;
        el.title = str(s.orderId) + " · " + str(s.area) + " · ETA " + ist(parseTs(s.eta), true) +
          " · promise " + ist(parseTs(s.promiseBy), true) + " · slack " + signed(s.slackMin) + " min";
        stopMarkers.push(new maplibregl.Marker({ element: el }).setLngLat([s.lon, s.lat]).addTo(map));
      });
    }
    renderOrders();
    renderVanCard();
    highlightTimeline();
  }

  function renderVanCard() {
    var vanId = S.selected, card = $("van-card");
    if (!vanId) { card.hidden = true; return; }
    var f = obj(S.fleet[vanId]), plan = obj(S.plans[vanId]), w = vanWorst(vanId);
    var rows = [
      ["Status", str(f.status, "–")],
      ["Speed", num(f.speedKmh) !== null ? f.speedKmh.toFixed(0) + " km/h" : "–"],
      ["Stops", String(w.stops)],
      ["Route", num(plan.routeKm) !== null ? plan.routeKm.toFixed(1) + " km" : "–"],
      ["Worst slack", w.slack !== null ? signed(w.slack) + " min" : "–"],
      ["Worst risk", w.risk !== null ? Math.round(w.risk) + "%" : "–"],
      ["Traffic", num(f.trafficFactor) !== null && f.trafficFactor < 0.999 ? "×" + f.trafficFactor.toFixed(1) : "clear"],
      ["Plan", num(plan.planVersion) !== null ? "v" + plan.planVersion + (plan.reason ? " · " + plan.reason : "") : "–"]
    ];
    card.innerHTML = '<h3><span>' + esc(vanId) + '</span><button class="close" aria-label="Close" title="Close">×</button></h3><dl>' +
      rows.map(function (r) { return "<dt>" + esc(r[0]) + "</dt><dd>" + esc(r[1]) + "</dd>"; }).join("") + "</dl>";
    card.querySelector(".close").onclick = function () { selectVan(null); };
    card.hidden = false;
  }

  function selectVan(vanId, fly) {
    S.selected = vanId || null;
    renderSelection();
    if (fly && vanId && map) {
      var p = vanPos(vanId);
      if (p) map.flyTo({ center: p, zoom: Math.max(map.getZoom(), 13.8), speed: 1.2, essential: true });
    }
  }

  // ------------------------------------------------------------------- traffic
  function eventMinutesLeft(ev) {
    var until = parseTs(ev.until), now = simNow();
    if (until && now) return Math.max(0, Math.round((until - now) / 60000));
    return num(ev.durationMin);
  }
  function trafficName(ev) {
    var label = str(ev.label, str(ev.zoneId, "Zone"));
    return label.replace(/\s+junction$/i, "");
  }

  function centroid(ring) {
    var x = 0, y = 0, n = 0;
    ring.forEach(function (p, i) {
      if (i === ring.length - 1 && p[0] === ring[0][0] && p[1] === ring[0][1]) return;
      x += p[0]; y += p[1]; n++;
    });
    return n ? [x / n, y / n] : null;
  }
  function validRing(poly) {
    var ring = arr(poly).filter(function (p) { return Array.isArray(p) && num(p[0]) !== null && num(p[1]) !== null; });
    if (ring.length < 3) return null;
    var a = ring[0], z = ring[ring.length - 1];
    if (a[0] !== z[0] || a[1] !== z[1]) ring = ring.concat([a]);
    return ring;
  }

  function renderTraffic() {
    var feats = [], live = {}, banners = [];
    S.traffic.forEach(function (ev) {
      ev = obj(ev);
      var id = str(ev.eventId);
      if (!id) return;
      live[id] = true;
      var mins = eventMinutesLeft(ev);
      var factor = num(ev.speedFactor);
      var label = trafficName(ev) + (factor !== null ? " · ×" + factor.toFixed(1) : "") + (mins !== null ? " · " + mins + " min" : "");
      var ring = validRing(ev.polygon);
      if (ring && ev.kind === "jam") {
        feats.push({ type: "Feature", properties: { id: id }, geometry: { type: "Polygon", coordinates: [ring] } });
        if (map) {
          var tm = trafficMarkers[id];
          if (!tm) {
            var el = document.createElement("div");
            el.className = "traffic-label";
            tm = trafficMarkers[id] = new maplibregl.Marker({ element: el }).setLngLat(centroid(ring)).addTo(map);
          }
          tm.getElement().textContent = label;
          if (!seenTraffic[id]) { tm.getElement().classList.add("pulse"); pulseTraffic(); }
        }
      } else if (ev.kind === "rain") {
        banners.push('<div class="banner rain"><b>Rain · city-wide</b> <span class="mono">' +
          esc((factor !== null ? "×" + factor.toFixed(1) : "") + (mins !== null ? " · " + mins + " min left" : "")) + "</span></div>");
      } else if (ev.kind === "breakdown") {
        banners.push('<div class="banner"><b>' + esc(str(ev.vanId, "Van")) + ' breakdown</b> <span class="mono">' +
          esc(mins !== null ? mins + " min left · orders re-planned" : "orders re-planned") + "</span></div>");
      } else if (!ring) {
        banners.push('<div class="banner"><b>' + esc(trafficName(ev)) + '</b> <span class="mono">' + esc(label) + "</span></div>");
      }
      seenTraffic[id] = true;
    });
    Object.keys(trafficMarkers).forEach(function (id) {
      if (!live[id]) { trafficMarkers[id].remove(); delete trafficMarkers[id]; }
    });
    setData("traffic", { type: "FeatureCollection", features: feats });
    $("banners").innerHTML = banners.join("");
  }

  /** One gentle pulse of the jam polygons when a new event lands. */
  function pulseTraffic() {
    if (!mapReady) return;
    var t0 = performance.now();
    (function step(t) {
      var p = Math.min(1, (t - t0) / 1600);
      var k = Math.sin(p * Math.PI);
      try {
        map.setPaintProperty("traffic-fill", "fill-opacity", 0.2 + 0.25 * k);
        map.setPaintProperty("traffic-line", "line-width", 1.5 + 3 * k);
      } catch (e) { return; }
      if (p < 1) requestAnimationFrame(step);
    })(t0);
  }

  // ======================================================================= KPIs
  function renderKpi() {
    var k = obj(S.kpi), d = obj(k.dabba), n = obj(k.naive);
    countTo($("kpi-avoided"), num(k.breachesAvoided), 0);
    countTo($("kpi-ontime"), num(d.onTimePct), 1);
    countTo($("kpi-active"), num(d.activeOrders), 0);
    countTo($("kpi-slack"), num(d.avgSlackMin), 1);

    var deltaEl = $("kpi-ontime-delta");
    var dp = num(d.onTimePct), np = num(n.onTimePct);
    if (dp !== null && np !== null) {
      var diff = dp - np;
      deltaEl.textContent = signed(diff) + " pts vs naive";
      deltaEl.className = "kpi-sub mono " + (diff >= 0 ? "up" : "down");
    } else {
      deltaEl.textContent = "vs naive –";
      deltaEl.className = "kpi-sub mono";
    }
    // late = delivered after promise; at risk = open order whose traffic-aware ETA is
    // already past its promise (same ETA model for both arms)
    $("kpi-naive-late").textContent = fmtNum(num(n.late));
    $("kpi-naive-risk").textContent = fmtNum(num(n.predictedLate));
    $("kpi-dabba-late").textContent = fmtNum(num(d.late));
    $("kpi-dabba-risk").textContent = fmtNum(num(d.predictedLate));
    var vans = Object.keys(S.fleet).length || num(S.meta.vanCount, 0);
    $("kpi-active-sub").textContent = "across " + (vans || "–") + " vans";

    if (str(k.caption)) $("chart-caption").textContent = k.caption;
    var dk = num(d.km), nk = num(n.km);
    if (dk !== null || nk !== null) {
      var saved = dk !== null && nk ? Math.round((1 - dk / nk) * 100) : null;
      $("chart-km").innerHTML = "km driven <b>" + esc(fmtNum(dk, 1)) + "</b> vs " + esc(fmtNum(nk, 1)) +
        (saved !== null ? " (" + esc(signed(-saved, 0)) + "%)" : "");
    }
    renderHealth();
  }

  // ---------------------------------------------------------------- chart (SVG)
  function renderChart() {
    var box = $("chart");
    var pts = S.kpiHistory.filter(function (p) { return p && (num(p.dabba) !== null || num(p.naive) !== null); });
    if (pts.length < 2) {
      if (!box.querySelector(".empty")) box.innerHTML = '<div class="empty">Comparison starts with the first KPI ticks…</div>';
      return;
    }
    var W = Math.max(200, box.clientWidth - 12), H = Math.max(60, box.clientHeight);
    var padL = 28, padR = 74, padT = 8, padB = 6;
    var vals = [];
    pts.forEach(function (p) { if (num(p.dabba) !== null) vals.push(p.dabba); if (num(p.naive) !== null) vals.push(p.naive); });
    var lo = Math.min.apply(null, vals), hi = Math.max.apply(null, vals);
    lo = Math.max(0, Math.floor((lo - 3) / 5) * 5);
    hi = Math.min(100, Math.ceil((hi + 1) / 5) * 5);
    if (hi - lo < 10) lo = Math.max(0, hi - 10);
    var x = function (i) { return padL + (W - padL - padR) * (i / (pts.length - 1)); };
    var y = function (v) { return padT + (H - padT - padB) * (1 - (v - lo) / (hi - lo)); };
    var path = function (key) {
      var d = "", pen = false;
      pts.forEach(function (p, i) {
        var v = num(p[key]);
        if (v === null) { pen = false; return; }
        d += (pen ? "L" : "M") + x(i).toFixed(1) + " " + y(v).toFixed(1);
        pen = true;
      });
      return d;
    };
    // shaded band between the two arms = the advantage
    var band = "";
    var both = pts.map(function (p, i) { return { i: i, d: num(p.dabba), n: num(p.naive) }; })
      .filter(function (q) { return q.d !== null && q.n !== null; });
    if (both.length >= 2) {
      band = "M" + both.map(function (q) { return x(q.i).toFixed(1) + " " + y(q.d).toFixed(1); }).join("L") +
        "L" + both.slice().reverse().map(function (q) { return x(q.i).toFixed(1) + " " + y(q.n).toFixed(1); }).join("L") + "Z";
    }
    var step = (hi - lo) > 30 ? 10 : 5, grid = "";
    for (var g = lo; g <= hi; g += step) {
      grid += '<line x1="' + padL + '" x2="' + (W - padR) + '" y1="' + y(g).toFixed(1) + '" y2="' + y(g).toFixed(1) + '"/>' +
        '<text x="' + (padL - 5) + '" y="' + (y(g) + 3).toFixed(1) + '" text-anchor="end">' + g + "</text>";
    }
    var last = pts[pts.length - 1];
    var ld = num(last.dabba), ln = num(last.naive);
    var yd = ld !== null ? y(ld) : null, yn = ln !== null ? y(ln) : null;
    if (yd !== null && yn !== null && Math.abs(yd - yn) < 12) { // keep end labels from colliding
      var mid = (yd + yn) / 2;
      if (yd <= yn) { yd = mid - 6; yn = mid + 6; } else { yd = mid + 6; yn = mid - 6; }
    }
    var labels = "";
    if (yd !== null) labels += '<text class="end-label dabba" x="' + (W - padR + 6) + '" y="' + (yd + 3.5).toFixed(1) + '">Dabba ' + ld.toFixed(1) + "%</text>";
    if (yn !== null) labels += '<text class="end-label naive" x="' + (W - padR + 6) + '" y="' + (yn + 3.5).toFixed(1) + '">Naive ' + ln.toFixed(1) + "%</text>";
    box.innerHTML = '<svg viewBox="0 0 ' + W + " " + H + '" preserveAspectRatio="none" role="img" aria-label="On-time percentage over time, Dabba versus naive dispatch">' +
      '<g class="grid">' + grid + "</g>" +
      (band ? '<path class="gap-fill" d="' + band + '"/>' : "") +
      '<path class="line line-naive" d="' + path("naive") + '"/>' +
      '<path class="line line-dabba" d="' + path("dabba") + '"/>' + labels + "</svg>";
  }

  // ================================================================ decisions
  function decisionTitle(e) {
    var d = obj(e.decision);
    var from = str(d.fromVan), to = str(d.toVan, str(e.vanId));
    var fromS = num(e.fromSeq) !== null ? " stop " + e.fromSeq : "";
    var toS = num(e.toSeq) !== null ? " stop " + e.toSeq : "";
    if (d.action === "move" && from) return from + fromS + " " + ARROW + " " + to + toS;
    if (d.action === "assign") return str(d.orderId, "order") + " " + ARROW + " " + to + toS;
    if (d.action === "resequence") return to + " resequenced" + (toS ? " · " + str(d.orderId) + " to" + toS : "");
    return (from ? from + " " + ARROW + " " : "") + to;
  }

  function decisionCard(e, fresh) {
    var d = obj(e.decision);
    var rb = num(d.riskBefore), ra = num(d.riskAfter);
    var delta = num(d.deltaMin);
    // assign: deltaMin = extra drive minutes for the van; move/resequence: change in
    // the order's predicted arrival (negative = sooner)
    var deltaLbl = delta === null ? "" :
      (d.action === "assign" ? "detour " : "ETA ") + signed(delta) + " min";
    var deltaTip = d.action === "assign" ? "Extra drive minutes for the receiving van"
      : "Change in this order's predicted arrival time";
    var el = document.createElement("article");
    el.className = "decision" + (fresh ? " fresh" : "");
    el.dataset.id = e.id;
    el.innerHTML =
      '<div class="decision-top"><span class="route">' + esc(decisionTitle(e)) + "</span>" +
      (deltaLbl ? '<span class="delta' + (d.action !== "assign" && delta > 0 ? " later" : "") +
        '" title="' + esc(deltaTip) + '">' + esc(deltaLbl) + "</span>" : "") + "</div>" +
      (rb !== null || ra !== null
        ? '<div class="risk-row"><span>risk <span class="before">' + esc(rb !== null ? Math.round(rb) + "%" : "–") + "</span> " + ARROW +
          ' <span class="after">' + esc(ra !== null ? Math.round(ra) + "%" : "–") + '</span></span><div class="riskbar"><i></i></div></div>'
        : "") +
      (str(d.explain) ? '<p class="explain">' + esc(d.explain) + "</p>" : "") +
      '<div class="meta"><span>' + esc(ist(parseTs(e.simTs), true)) + " sim</span>" +
      (str(d.orderId) ? "<span>" + esc(d.orderId) + "</span>" : "") +
      (str(e.reason) ? "<span>" + esc(e.reason) + "</span>" : "") + "</div>";
    var bar = el.querySelector(".riskbar i");
    if (bar) {
      if (fresh && rb !== null) {
        bar.style.width = Math.max(0, Math.min(100, rb)) + "%";
        requestAnimationFrame(function () { requestAnimationFrame(function () {
          bar.style.width = Math.max(0, Math.min(100, num(ra, rb))) + "%";
          bar.classList.add("settled");
        }); });
      } else {
        bar.style.width = Math.max(0, Math.min(100, num(ra, num(rb, 0)))) + "%";
        bar.classList.add("settled");
      }
    }
    el.addEventListener("click", function () {
      var target = str(d.toVan, str(e.vanId));
      if (S.fleet[target] || S.plans[target]) selectVan(target, true);
    });
    return el;
  }

  function renderDecisions(freshIds) {
    var box = $("decisions");
    $("decision-count").textContent = String(S.decisions.length);
    if (!S.decisions.length) {
      box.innerHTML = '<div class="empty">No re-plans yet. Dabba acts when a promise is at risk.</div>';
      return;
    }
    var frag = document.createDocumentFragment();
    S.decisions.forEach(function (e) { frag.appendChild(decisionCard(e, freshIds && freshIds[e.id])); });
    box.innerHTML = "";
    box.appendChild(frag);
  }

  function upsertDecision(e) {
    e = obj(e);
    if (!str(e.id)) e.id = "D" + (S.rx++);
    for (var i = 0; i < S.decisions.length; i++) {
      if (S.decisions[i].id === e.id) { S.decisions[i] = e; return false; }
    }
    S.decisions.unshift(e);
    if (S.decisions.length > 40) S.decisions.length = 40;
    return true;
  }

  // -------------------------------------------------------------------- alerts
  var SEV_RANK = { critical: 0, warning: 1, info: 2 };
  var KIND_LABEL = { sla_risk: "SLA risk", breach_avoided: "Breach avoided", late_delivered: "Late delivery", breakdown: "Breakdown", stalled: "Stalled" };

  function renderAlerts(freshIds) {
    var box = $("alerts");
    var list = Object.keys(S.alerts).map(function (k) { return S.alerts[k]; });
    $("alert-count").textContent = String(list.length);
    if (!list.length) { box.innerHTML = '<div class="empty">All promises on track.</div>'; return; }
    list.sort(function (a, b) {
      var ra = a.kind === "breach_avoided" ? 1.5 : num(SEV_RANK[a.severity], 2);
      var rb = b.kind === "breach_avoided" ? 1.5 : num(SEV_RANK[b.severity], 2);
      return ra - rb || b._rx - a._rx;
    });
    box.innerHTML = list.slice(0, 60).map(function (a) {
      var avoided = a.kind === "breach_avoided";
      var cls = "alert " + (avoided ? "avoided" : esc(str(a.severity, "info"))) + (freshIds && freshIds[a.alertId] ? " fresh" : "");
      var msg = esc(str(a.message, (KIND_LABEL[a.kind] || "Alert") + " " + str(a.orderId)));
      if (avoided) {
        var before = num(a.prevRiskPct, num(a.riskBefore));
        var after = num(a.riskPct);
        if (before !== null || after !== null) {
          msg = '<span class="mono">' + (before !== null ? "risk <s>" + Math.round(before) + "%</s> " : "risk ") +
            (after !== null ? '<span class="after">' + Math.round(after) + "%</span>" : "") + "</span> · " + msg;
        }
      }
      var who = [str(a.vanId), str(a.orderId)].filter(Boolean).join(" · ");
      return '<div class="' + cls + '"><div class="alert-top"><span><span class="alert-kind">' +
        esc(KIND_LABEL[a.kind] || str(a.kind, "alert")) + "</span> " + esc(who) + '</span><span class="alert-time">' +
        esc(ist(parseTs(a.simTs), true)) + '</span></div><div class="alert-msg">' + msg + "</div></div>";
    }).join("");
  }

  function addAlert(a) {
    a = obj(a);
    var id = str(a.alertId);
    if (!id || S.alerts[id]) return false;
    a._rx = S.rx++;
    S.alerts[id] = a;
    var keys = Object.keys(S.alerts);
    if (keys.length > 60) {
      keys.sort(function (x, y) { return S.alerts[x]._rx - S.alerts[y]._rx; });
      keys.slice(0, keys.length - 60).forEach(function (k) { delete S.alerts[k]; });
    }
    return true;
  }

  // ----------------------------------------------------------------- waterfall
  function renderWaterfall() {
    var box = $("waterfall");
    var latest = S.decisions[0];
    var hops = arr(latest && latest.trace).map(obj).filter(function (h) { return str(h.stage) && num(h.ts_ms) !== null; });
    if (hops.length < 2) {
      box.innerHTML = '<div class="empty">Trace appears with the first decision.</div>';
      $("wf-total").textContent = "–";
      return;
    }
    var t0 = hops[0].ts_ms;
    var total = Math.max(1, hops[hops.length - 1].ts_ms - t0);
    $("wf-total").textContent = Math.round(total) + " ms end-to-end";
    var rows = hops.map(function (h, i) {
      var st = STAGES[h.stage] || { name: h.stage, block: "Condense block" };
      var prev = i ? hops[i - 1].ts_ms : t0;
      var dt = Math.max(0, h.ts_ms - prev);              // clock skew between containers can go negative
      var left = Math.max(0, Math.min(100, (prev - t0) / total * 100));
      var width = i ? Math.max(0.8, Math.min(100 - left, dt / total * 100)) : 0.8;
      return '<div class="wf-row stage-' + esc(h.stage) + '"><div class="wf-name"><b>' + esc(st.name) + "</b><span>" + esc(st.block) +
        '</span></div><div class="wf-track"><div class="wf-bar" style="left:' + left.toFixed(2) + "%;width:" + width.toFixed(2) +
        '%"></div></div><div class="wf-ms">' + (i ? Math.round(dt) + " ms" : "origin") + "</div></div>";
    });
    box.innerHTML = rows.join("");
  }

  // ------------------------------------------------------------- van timeline
  var tlRowEls = {};

  function renderTimeline() {
    var rowsBox = $("tl-rows");
    var now = simNow();
    var vans = Object.keys(S.plans).concat(Object.keys(S.fleet))
      .filter(function (v, i, a) { return a.indexOf(v) === i; }).sort();
    if (!vans.length || !now) return;
    var empty = rowsBox.querySelector(".empty");
    if (empty) empty.remove();
    var start = now.getTime() - TL_BEFORE_MIN * 60000;
    var spanMs = TL_SPAN_MIN * 60000;
    var pct = function (t) { return (t - start) / spanMs * 100; };

    var added = false;
    vans.forEach(function (vanId) {
      var row = tlRowEls[vanId];
      if (!row) {
        added = true;
        row = document.createElement("div");
        row.className = "tl-row";
        row.innerHTML = '<div class="tl-label"></div><div class="tl-track"></div>';
        row.firstChild.textContent = vanId;
        row.addEventListener("click", function () { selectVan(S.selected === vanId ? null : vanId, true); });
        tlRowEls[vanId] = row;
        row._blocks = {};
      }
      row.classList.toggle("is-down", obj(S.fleet[vanId]).status === "breakdown");
      var track = row.lastChild, live = {};
      arr(obj(S.plans[vanId]).stops).forEach(function (s, i) {
        s = obj(s);
        var eta = parseTs(s.eta);
        var id = str(s.orderId, vanId + "-" + i);
        if (!eta) return;
        var svc = num(s.serviceMin, 3);
        var l = pct(eta.getTime()), w = svc * 60000 / spanMs * 100;
        if (l > 100 || l + w < 0) return;
        live[id] = true;
        var b = row._blocks[id];
        if (!b) {
          b = document.createElement("div");
          b.className = "tl-block";
          b.style.left = Math.min(100, l).toFixed(2) + "%";
          track.appendChild(b);
          row._blocks[id] = b;
        }
        b.className = "tl-block " + slackClass(s.slackMin) + (s.priority === "express" ? " express" : "");
        b.style.left = l.toFixed(2) + "%";
        b.style.width = Math.max(w, 1).toFixed(2) + "%";
        b.textContent = num(s.seq) !== null ? s.seq : "";
        b.title = id + " · " + str(s.area) + "\nETA " + ist(eta, true) + " · promise " + ist(parseTs(s.promiseBy), true) +
          "\nslack " + signed(s.slackMin) + " min · risk " + (num(s.riskPct) !== null ? Math.round(s.riskPct) + "%" : "–");
      });
      Object.keys(row._blocks).forEach(function (id) {
        if (!live[id]) { row._blocks[id].remove(); delete row._blocks[id]; }
      });
    });

    if (added) vans.forEach(function (v) { rowsBox.appendChild(tlRowEls[v]); });  // keep rows sorted

    // axis ticks every 10 sim-min on clock boundaries
    var axis = $("tl-axis"), ticks = "";
    var first = Math.ceil(start / 600000) * 600000;
    for (var t = first; t <= start + spanMs; t += 600000) {
      var p = pct(t);
      if (p < 3 || p > 97) continue;
      ticks += '<span class="tl-tick" style="left:' + p.toFixed(2) + '%">' + esc(ist(new Date(t), true)) + "</span>";
    }
    axis.innerHTML = ticks;
    // now line sits over the track area (label column offset)
    var label = 62 + 12;
    var trackW = $("timeline").clientWidth - label - 12;
    $("tl-now").style.left = (label + trackW * (TL_BEFORE_MIN / TL_SPAN_MIN)).toFixed(1) + "px";
    highlightTimeline();
  }

  function highlightTimeline() {
    Object.keys(tlRowEls).forEach(function (v) { tlRowEls[v].classList.toggle("is-selected", v === S.selected); });
  }

  // ----------------------------------------------------------------- top bar
  function renderClocks() {
    $("clock-ist").textContent = ist(new Date());
    var sn = simNow();
    $("clock-sim").textContent = sn ? ist(sn) : "--:--:--";
    $("sim-speed").textContent = "SIM ×" + (Number.isInteger(S.simSpeed) ? S.simSpeed : S.simSpeed.toFixed(1));
  }

  function renderHealth() {
    var pill = $("health"), text = $("health-text");
    var age = S.lastMsgAt ? performance.now() - S.lastMsgAt : Infinity;
    var k = obj(S.kpi);
    if (!S.connected) {
      pill.classList.add("is-down");
      text.textContent = "bridge offline · reconnecting";
      return;
    }
    if (age > STALE_MS) {
      pill.classList.add("is-down");
      text.textContent = isFinite(age) ? "no events for " + Math.round(age / 1000) + " s" : "waiting for events";
      return;
    }
    pill.classList.remove("is-down");
    var eps = num(k.eventsPerSec, num(S.meta.bridgeEventsPerSec));
    var p50 = num(k.p50LatencyMs);
    text.textContent = (eps !== null ? eps.toFixed(1) + " ev/s" : "live") + (p50 !== null ? " · p50 " + Math.round(p50) + " ms" : "");
  }

  // ------------------------------------------------------------------ inject
  var COOLDOWN_S = 20;
  function toast(msg, isError) {
    var t = $("toast");
    t.textContent = msg;
    t.classList.toggle("is-error", !!isError);
    t.hidden = false;
    clearTimeout(t._h);
    t._h = setTimeout(function () { t.hidden = true; }, msg.length > 90 ? 7000 : 4200);
  }

  function startCooldown(btn, seconds) {
    var ring = btn.querySelector(".ring-fg");
    btn.disabled = true;
    btn.classList.add("is-cooling");
    ring.style.transition = "none";
    ring.style.strokeDashoffset = "0";
    void ring.getBoundingClientRect();
    ring.style.transition = "stroke-dashoffset " + seconds + "s linear";
    ring.style.strokeDashoffset = "50.27";
    clearTimeout(btn._cool);
    btn._cool = setTimeout(function () {
      btn.disabled = false;
      btn.classList.remove("is-cooling");
      ring.style.transition = "none";
      ring.style.strokeDashoffset = "0";
    }, seconds * 1000);
  }

  function getToken() { try { return sessionStorage.getItem("dabba.injectToken") || ""; } catch (e) { return ""; } }
  function setToken(v) { try { sessionStorage.setItem("dabba.injectToken", v); } catch (e) { /* private mode */ } }

  function inject(btn, retried) {
    var body = { kind: btn.dataset.kind };
    if (btn.dataset.zone) body.zoneId = btn.dataset.zone;
    if (btn.dataset.van) body.vanId = btn.dataset.van;
    var headers = { "Content-Type": "application/json" };
    var token = getToken();
    if (token) headers["X-Inject-Token"] = token;
    btn.classList.remove("is-error");
    fetch("api/inject", { method: "POST", headers: headers, body: JSON.stringify(body) })
      .then(function (r) { return r.json().catch(function () { return {}; }).then(function (j) { return { status: r.status, body: j }; }); })
      .then(function (res) {
        var label = btn.textContent.trim();
        if (res.status === 200 && res.body.ok) {
          startCooldown(btn, num(res.body.cooldownSec, COOLDOWN_S));
          var ev = obj(res.body.event);
          var what = str(ev.label, label);
          toast(what + " injected into traffic.raw · " + str(ev.eventId) +
            (str(res.body.note) ? " · " + res.body.note : "") + " · watch the re-plan");
        } else if (res.status === 429) {
          startCooldown(btn, num(res.body.retryAfterSec, COOLDOWN_S));
          toast(label + " cooling down · " + num(res.body.retryAfterSec, COOLDOWN_S) + " s", true);
        } else if (res.status === 401 && !retried) {
          var t = window.prompt("Inject token for this board");
          if (t) { setToken(t.trim()); inject(btn, true); }
        } else {
          btn.classList.add("is-error");
          toast("Inject failed: " + str(res.body.error, "HTTP " + res.status), true);
        }
      })
      .catch(function () { btn.classList.add("is-error"); toast("Inject failed: bridge unreachable", true); });
  }

  // =============================================================== data intake
  function applySnapshot(m) {
    S.meta = obj(m.meta);
    S.simSpeed = num(S.meta.simSpeed, S.simSpeed) || 4;
    COOLDOWN_S = num(S.meta.injectCooldownSec, COOLDOWN_S);
    S.fleet = {}; S.plans = {}; S.alerts = {};
    arr(m.plans).forEach(function (p) { if (str(obj(p).vanId)) S.plans[p.vanId] = p; });
    arr(m.fleet).forEach(function (f) { if (str(obj(f).vanId)) { S.fleet[f.vanId] = f; noteSim(f.simTs); } });
    arr(m.alerts).forEach(addAlert);
    S.kpi = m.kpi && typeof m.kpi === "object" ? m.kpi : null;
    S.kpiHistory = arr(m.kpiHistory).slice(-240);
    S.traffic = arr(m.traffic);
    S.decisions = [];
    arr(m.decisions).forEach(function (d) { upsertDecision(d); });   // server sends oldest first
    noteSim(str(S.meta.latestSimTs) || (S.kpi && S.kpi.simTs));
    var age = num(S.meta.lastMsgAgeMs);
    S.lastMsgAt = age !== null ? performance.now() - age : 0;

    // drop markers for vans that disappeared
    Object.keys(vanMarkers).forEach(function (v) {
      if (!S.fleet[v]) { vanMarkers[v].marker.remove(); delete vanMarkers[v]; }
    });
    Object.keys(S.fleet).forEach(updateVanMarker);
    if (S.selected && !S.fleet[S.selected] && !S.plans[S.selected]) S.selected = null;
    renderAll();
  }

  function applyItems(items) {
    var dirty = {}, freshDecisions = {}, freshAlerts = {}, fleetChanged = [];
    items.forEach(function (it) {
      it = obj(it);
      var d = it.data;
      switch (it.type) {
        case "fleet":
          if (!str(obj(d).vanId)) return;
          S.fleet[d.vanId] = d; noteSim(d.simTs); fleetChanged.push(d.vanId);
          break;
        case "plan":
          if (!str(obj(d).vanId)) return;
          S.plans[d.vanId] = d; noteSim(d.simTs); dirty.plans = true;
          break;
        case "decision":
          if (!d || typeof d !== "object") return;
          if (upsertDecision(d)) freshDecisions[d.id] = true;
          dirty.decisions = true;
          break;
        case "alert":
          if (addAlert(d)) { freshAlerts[d.alertId] = true; dirty.alerts = true; }
          break;
        case "kpi":
          if (!d || typeof d !== "object") return;
          S.kpi = d; noteSim(d.simTs); dirty.kpi = true;
          var pt = obj(d._point);
          if (num(pt.dabba) !== null || num(pt.naive) !== null) {
            var lastPt = S.kpiHistory[S.kpiHistory.length - 1];
            if (lastPt && pt.simTs && lastPt.simTs === pt.simTs) S.kpiHistory[S.kpiHistory.length - 1] = pt;
            else S.kpiHistory.push(pt);
            if (S.kpiHistory.length > 240) S.kpiHistory.shift();
          }
          break;
        case "traffic":
          S.traffic = arr(d); dirty.traffic = true;
          break;
        default:
          return;
      }
      S.lastMsgAt = performance.now();
    });
    fleetChanged.forEach(updateVanMarker);
    if (dirty.plans) {
      Object.keys(vanMarkers).forEach(styleVanMarker);
      renderOrders();
      renderTimeline();
    }
    if (dirty.plans || (S.selected && fleetChanged.indexOf(S.selected) >= 0)) {
      if (S.selected) refreshSelectedRoute(dirty.plans);
    }
    if (dirty.traffic) renderTraffic();
    if (dirty.kpi) { renderKpi(); renderChart(); }
    if (dirty.decisions) { renderDecisions(freshDecisions); renderWaterfall(); }
    if (dirty.alerts) renderAlerts(freshAlerts);
  }

  /** Cheap update for the selected van: re-anchor the route on its live position; rebuild pins if the plan changed. */
  function refreshSelectedRoute(planChanged) {
    if (planChanged) { renderSelection(); return; }
    var plan = obj(S.plans[S.selected]), start = vanPos(S.selected);
    if (!start) return;
    var stops = arr(plan.stops).map(obj).filter(function (s) { return validLngLat(s.lat, s.lon); })
      .sort(function (a, b) { return num(a.seq, 0) - num(b.seq, 0); });
    setData("route", line([start].concat(stops.map(function (s) { return [s.lon, s.lat]; }))));
    setData("ghost", line(ghostCoords(plan, start)));
    renderVanCard();
  }

  function renderAll() {
    renderTraffic();
    renderOrders();
    renderSelection();
    renderKpi();
    renderChart();
    renderDecisions();
    renderWaterfall();
    renderAlerts();
    renderTimeline();
    renderHealth();
  }

  // ------------------------------------------------------------------ socket
  var ws = null, attempt = 0;
  function connect() {
    if (location.protocol === "file:") { renderHealth(); return; }
    var url = (location.protocol === "https:" ? "wss://" : "ws://") + location.host +
      location.pathname.replace(/[^/]*$/, "") + "ws";
    try { ws = new WebSocket(url); } catch (e) { scheduleReconnect(); return; }
    ws.onopen = function () { attempt = 0; S.connected = true; renderHealth(); };
    ws.onmessage = function (ev) {
      var m;
      try { m = JSON.parse(ev.data); } catch (e) { console.warn("bad frame", e); return; }
      try {
        if (m.type === "snapshot") applySnapshot(m);
        else if (m.type === "batch") applyItems(arr(m.items));
        else if (m.type) applyItems([m]);
      } catch (e) {
        console.error("failed to apply update", e);   // never let one bad message freeze the board
      }
    };
    ws.onclose = function () { S.connected = false; renderHealth(); scheduleReconnect(); };
    ws.onerror = function () { try { ws.close(); } catch (e) { /* ignore */ } };
  }
  function scheduleReconnect() {
    var delay = Math.min(10000, 500 * Math.pow(2, attempt++)) * (0.75 + Math.random() * 0.5);
    setTimeout(connect, delay);
  }

  // -------------------------------------------------------------------- boot
  function loadZones() {
    return fetch("api/zones").then(function (r) { return r.ok ? r.json() : {}; }).then(function (z) {
      z = obj(z);
      var h = obj(z.hub);
      if (validLngLat(h.lat, h.lon)) hub = { lat: h.lat, lon: h.lon, label: str(h.label, "HSR-1") };
      hotspots = arr(z.hotspots);
    }).catch(function () { /* fallback hub is fine */ });
  }

  function boot() {
    document.querySelectorAll(".inject").forEach(function (btn) {
      btn.addEventListener("click", function () { if (!btn.disabled) inject(btn); });
    });
    $("drawer-toggle").addEventListener("click", function () {
      var d = $("drawer"), collapsed = d.classList.toggle("is-collapsed");
      this.textContent = collapsed ? "Show" : "Hide";
      this.setAttribute("aria-expanded", String(!collapsed));
      if (map) setTimeout(function () { map.resize(); }, 50);
      try { localStorage.setItem("dabba.drawer", collapsed ? "0" : "1"); } catch (e) { /* ignore */ }
    });
    try {
      if (localStorage.getItem("dabba.drawer") === "0") $("drawer-toggle").click();
    } catch (e) { /* ignore */ }
    document.addEventListener("keydown", function (e) { if (e.key === "Escape") selectVan(null); });
    window.addEventListener("resize", function () { renderChart(); renderTimeline(); });

    renderClocks();
    setInterval(function () {
      renderClocks();
      renderHealth();
    }, 1000);
    setInterval(function () {
      renderTimeline();          // now-line drift + countdowns
      renderTraffic();
    }, 2000);

    loadZones().then(function () { initMap(); connect(); });
  }

  if (document.readyState === "loading") document.addEventListener("DOMContentLoaded", boot);
  else boot();
})();
