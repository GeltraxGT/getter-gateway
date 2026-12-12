/* Getter Gateway dashboard — vanilla JS, no external resources.
 *
 * Live mode: poll GET /__getter/stats (same origin) every 1 second and
 * render exactly the contract schema:
 *   requests, hits, stale, misses, coalesced, bypass, breaker_rejects,
 *   upstream_fetches, upstream_errors, prefetches, prefetch_hits,
 *   invalidations, cache_entries, cache_bytes, breaker_state
 *   ("closed" | "open" | "half_open"), hit_ratio (0..1), uptime_s,
 *   recent: [{ts, path, outcome, latency_ms}] (last <= 50 events)
 *
 * Demo mode: if the stats fetch fails (e.g. this page is hosted on
 * GitHub Pages with no gateway behind it), simulate data with the
 * identical schema and label it as simulated everywhere it matters.
 */
(function () {
  "use strict";

  var POLL_MS = 1000;
  var LIVE_RETRY_MS = 10000;
  var reducedMotion = window.matchMedia("(prefers-reduced-motion: reduce)");

  var mode = "connecting"; // "connecting" | "live" | "demo"
  var displayed = {};      // last rendered numeric values, for tweening
  var demo = null;         // simulated stats object (same schema)
  var demoTimer = null;
  var burstRunning = false;

  /* ---------------- stats endpoint ---------------- */

  function statsUrl() {
    var path = window.location.pathname;
    if (path.indexOf("/__getter/") !== -1 || /\/__getter$/.test(path)) {
      // Dashboard served by the gateway itself: stats is a sibling.
      return new URL("stats", window.location.href).toString();
    }
    return "/__getter/stats";
  }

  function looksLikeStats(data) {
    return data !== null && typeof data === "object" &&
      typeof data.requests === "number" &&
      typeof data.hits === "number" &&
      typeof data.upstream_fetches === "number" &&
      typeof data.breaker_state === "string" &&
      Array.isArray(data.recent);
  }

  function fetchStats() {
    var controller = ("AbortController" in window) ? new AbortController() : null;
    var timer = controller ? setTimeout(function () { controller.abort(); }, 2500) : null;
    var options = { cache: "no-store", headers: { "Accept": "application/json" } };
    if (controller) options.signal = controller.signal;
    return fetch(statsUrl(), options).then(function (res) {
      if (timer) clearTimeout(timer);
      if (!res.ok) throw new Error("stats HTTP " + res.status);
      return res.json();
    }).then(function (data) {
      if (!looksLikeStats(data)) throw new Error("stats payload did not match schema");
      return data;
    });
  }

  /* ---------------- formatting ---------------- */

  function fmtInt(n) {
    return Math.round(Number(n) || 0).toLocaleString("en-GB");
  }
  function fmtBytes(n) {
    n = Number(n) || 0;
    if (n < 1024) return fmtInt(n) + " B";
    if (n < 1024 * 1024) return (n / 1024).toFixed(1) + " KiB";
    return (n / (1024 * 1024)).toFixed(2) + " MiB";
  }
  function fmtUptime(s) {
    s = Math.max(0, Math.floor(Number(s) || 0));
    var h = Math.floor(s / 3600), m = Math.floor((s % 3600) / 60), sec = s % 60;
    if (h > 0) return h + "h " + m + "m";
    if (m > 0) return m + "m " + sec + "s";
    return sec + "s";
  }
  function fmtTime(ts) {
    var d;
    if (typeof ts === "number") {
      d = new Date(ts > 1e12 ? ts : ts * 1000);
    } else {
      d = new Date(ts);
    }
    if (isNaN(d.getTime())) return String(ts);
    return d.toLocaleTimeString("en-GB");
  }

  /* Animated counter: tween from the last displayed value to the target.
     Instant under prefers-reduced-motion. */
  function setCounter(el, key, target, formatter) {
    formatter = formatter || fmtInt;
    var from = (typeof displayed[key] === "number") ? displayed[key] : target;
    displayed[key] = target;
    if (reducedMotion.matches || from === target) {
      el.textContent = formatter(target);
      return;
    }
    var start = null, duration = 550;
    function step(now) {
      if (start === null) start = now;
      var t = Math.min(1, (now - start) / duration);
      var eased = 1 - Math.pow(1 - t, 3);
      el.textContent = formatter(from + (target - from) * eased);
      if (t < 1 && displayed[key] === target) requestAnimationFrame(step);
      else el.textContent = formatter(target);
    }
    requestAnimationFrame(step);
  }

  /* ---------------- DOM scaffolding (replaces skeletons) ---------------- */

  var els = {};
  function buildScaffolding() {
    var grid = document.getElementById("headline-grid");
    grid.innerHTML =
      '<div class="stat"><span class="stat-label">Requests</span>' +
      '<span class="stat-value" id="stat-requests">0</span>' +
      '<span class="stat-sub" id="stat-requests-sub"></span></div>' +
      '<div class="stat"><span class="stat-label">Hit ratio</span>' +
      '<span class="stat-value" id="stat-hit-ratio">0%</span>' +
      '<span class="stat-sub">hits + stale, of cacheable</span></div>' +
      '<div class="stat"><span class="stat-label">Upstream fetches</span>' +
      '<span class="stat-value" id="stat-upstream">0</span>' +
      '<span class="stat-sub" id="stat-upstream-sub"></span></div>' +
      '<div class="stat"><span class="stat-label">Requests saved</span>' +
      '<span class="stat-value" id="stat-saved">0</span>' +
      '<span class="stat-sub">answered without upstream</span></div>';

    var outcomes = [
      ["hits", "Hits"], ["stale", "Stale"], ["misses", "Misses"],
      ["coalesced", "Coalesced"], ["bypass", "Bypass"],
      ["breaker_rejects", "Breaker rejects"]
    ];
    var bars = document.getElementById("outcome-bars");
    bars.innerHTML = "";
    outcomes.forEach(function (pair) {
      var row = document.createElement("div");
      row.className = "outcome-row";
      var name = document.createElement("span");
      name.className = "outcome-name";
      name.textContent = pair[1];
      var track = document.createElement("div");
      track.className = "outcome-track";
      track.setAttribute("role", "img");
      var fill = document.createElement("div");
      fill.className = "outcome-fill fill-" + pair[0];
      fill.id = "fill-" + pair[0];
      track.appendChild(fill);
      var count = document.createElement("span");
      count.className = "outcome-count";
      count.id = "count-" + pair[0];
      count.textContent = "0";
      row.appendChild(name); row.appendChild(track); row.appendChild(count);
      bars.appendChild(row);
      els["fill_" + pair[0]] = fill;
      els["count_" + pair[0]] = count;
      els["track_" + pair[0]] = track;
    });

    document.getElementById("cache-kv").innerHTML =
      '<div><dt>Circuit breaker</dt><dd id="kv-breaker">—</dd></div>' +
      '<div><dt>Cache entries</dt><dd id="kv-entries">0</dd></div>' +
      '<div><dt>Cache size</dt><dd id="kv-bytes">0 B</dd></div>' +
      '<div><dt>Uptime</dt><dd id="kv-uptime">0s</dd></div>';
    document.getElementById("prefetch-kv").innerHTML =
      '<div><dt>Prefetches</dt><dd id="kv-prefetches">0</dd></div>' +
      '<div><dt>Prefetch hits</dt><dd id="kv-prefetch-hits">0</dd></div>' +
      '<div><dt>Invalidations</dt><dd id="kv-invalidations">0</dd></div>' +
      '<div><dt>Upstream errors</dt><dd id="kv-upstream-errors">0</dd></div>';

    ["stat-requests", "stat-requests-sub", "stat-hit-ratio", "stat-upstream",
     "stat-upstream-sub", "stat-saved", "kv-breaker", "kv-entries", "kv-bytes",
     "kv-uptime", "kv-prefetches", "kv-prefetch-hits", "kv-invalidations",
     "kv-upstream-errors", "recent-body", "mode-badge", "mode-detail",
     "burst-button", "burst-caption", "burst-clients", "burst-gateway-sub",
     "burst-upstream-sub", "burst-mode-note"
    ].forEach(function (id) { els[id] = document.getElementById(id); });
  }

  /* ---------------- rendering ---------------- */

  function render(stats) {
    var requests = stats.requests || 0;
    var hits = stats.hits || 0;
    var stale = stats.stale || 0;
    var misses = stats.misses || 0;
    var coalesced = stats.coalesced || 0;
    var bypass = stats.bypass || 0;
    var breakerRejects = stats.breaker_rejects || 0;
    var upstreamFetches = stats.upstream_fetches || 0;
    var saved = hits + stale + coalesced;
    var cacheable = hits + stale + misses + coalesced;
    var ratio = (typeof stats.hit_ratio === "number")
      ? stats.hit_ratio
      : (cacheable > 0 ? (hits + stale) / cacheable : 0);

    setCounter(els["stat-requests"], "requests", requests);
    els["stat-requests-sub"].textContent =
      fmtInt(cacheable) + " cacheable · " + fmtInt(bypass) + " bypass";
    setCounter(els["stat-hit-ratio"], "hit_ratio", ratio * 100,
      function (v) { return v.toFixed(1) + "%"; });
    setCounter(els["stat-upstream"], "upstream_fetches", upstreamFetches);
    els["stat-upstream-sub"].textContent =
      requests > 0
        ? "for " + fmtInt(requests) + " requests (" +
          (upstreamFetches > 0 ? (requests / upstreamFetches).toFixed(1) : "∞") + "× fewer)"
        : "no requests yet";
    setCounter(els["stat-saved"], "saved", saved);

    var outcomeValues = {
      hits: hits, stale: stale, misses: misses, coalesced: coalesced,
      bypass: bypass, breaker_rejects: breakerRejects
    };
    var outcomeTotal = Math.max(1, hits + stale + misses + coalesced + bypass + breakerRejects);
    Object.keys(outcomeValues).forEach(function (key) {
      var value = outcomeValues[key];
      var pct = (value / outcomeTotal) * 100;
      els["fill_" + key].style.width = pct.toFixed(1) + "%";
      els["count_" + key].textContent = fmtInt(value) + " · " + pct.toFixed(0) + "%";
      els["track_" + key].setAttribute("aria-label",
        key.replace("_", " ") + ": " + fmtInt(value) + " (" + pct.toFixed(1) + "%)");
    });

    var breaker = String(stats.breaker_state || "closed");
    var breakerEl = els["kv-breaker"];
    breakerEl.textContent =
      breaker === "open" ? "OPEN — failing fast / serving stale" :
      breaker === "half_open" ? "HALF-OPEN — probing upstream" :
      "Closed — upstream healthy";
    breakerEl.className = "breaker-" + breaker;
    els["kv-entries"].textContent = fmtInt(stats.cache_entries || 0);
    els["kv-bytes"].textContent = fmtBytes(stats.cache_bytes || 0);
    els["kv-uptime"].textContent = fmtUptime(stats.uptime_s || 0);
    els["kv-prefetches"].textContent = fmtInt(stats.prefetches || 0);
    els["kv-prefetch-hits"].textContent = fmtInt(stats.prefetch_hits || 0);
    els["kv-invalidations"].textContent = fmtInt(stats.invalidations || 0);
    els["kv-upstream-errors"].textContent = fmtInt(stats.upstream_errors || 0);

    renderRecent(Array.isArray(stats.recent) ? stats.recent : []);
  }

  function renderRecent(recent) {
    var body = els["recent-body"];
    body.innerHTML = "";
    if (recent.length === 0) {
      var empty = document.createElement("tr");
      var cell = document.createElement("td");
      cell.colSpan = 4;
      cell.textContent = "No events yet — send a request through the gateway.";
      empty.appendChild(cell);
      body.appendChild(empty);
      return;
    }
    recent.slice(-15).reverse().forEach(function (event) {
      var row = document.createElement("tr");
      var time = document.createElement("td");
      time.textContent = fmtTime(event.ts);
      var path = document.createElement("td");
      path.className = "path";
      path.textContent = String(event.path || "");
      var outcome = document.createElement("td");
      var tag = document.createElement("span");
      var outcomeText = String(event.outcome || "").toUpperCase();
      tag.className = "outcome-tag tag-" + outcomeText;
      tag.textContent = outcomeText || "—";
      outcome.appendChild(tag);
      var latency = document.createElement("td");
      latency.className = "num";
      latency.textContent = (typeof event.latency_ms === "number")
        ? event.latency_ms.toFixed(1) + " ms" : "—";
      row.appendChild(time); row.appendChild(path);
      row.appendChild(outcome); row.appendChild(latency);
      body.appendChild(row);
    });
  }

  /* ---------------- mode handling ---------------- */

  function setMode(next, detail) {
    mode = next;
    var badge = els["mode-badge"];
    if (next === "live") {
      badge.textContent = "● Live gateway";
      badge.className = "mode-badge mode-live";
      els["mode-detail"].textContent =
        detail || "Polling /__getter/stats on this origin every second.";
      els["burst-mode-note"].textContent =
        "Live mode: the burst is a visualisation only and sends no traffic to your upstream.";
    } else if (next === "demo") {
      badge.textContent = "◐ Demo mode — simulated data";
      badge.className = "mode-badge mode-demo";
      els["mode-detail"].textContent =
        detail || "No gateway answered on this origin, so every number below is simulated (same schema as the real stats).";
      els["burst-mode-note"].textContent =
        "Demo mode: the burst advances the simulated counters (100 requests, 1 upstream fetch, 99 coalesced).";
    }
  }

  /* ---------------- demo simulation (identical schema) ---------------- */

  var DEMO_PATHS = [
    "/api/products", "/api/products/42", "/api/search?q=shoes",
    "/api/user/me", "/api/feed", "/api/prices", "/api/stock/42",
    "/api/recommendations", "/api/products/7", "/api/categories"
  ];

  function newDemoStats() {
    return {
      requests: 0, hits: 0, stale: 0, misses: 0, coalesced: 0,
      bypass: 0, breaker_rejects: 0, upstream_fetches: 0,
      upstream_errors: 0, prefetches: 0, prefetch_hits: 0,
      invalidations: 0, cache_entries: 0, cache_bytes: 0,
      breaker_state: "closed", hit_ratio: 0, uptime_s: 0, recent: []
    };
  }

  function demoEvent(stats, path, outcome, latencyMs) {
    stats.recent.push({
      ts: Date.now() / 1000, path: path, outcome: outcome,
      latency_ms: Math.round(latencyMs * 10) / 10
    });
    if (stats.recent.length > 50) stats.recent.splice(0, stats.recent.length - 50);
  }

  function demoTick() {
    if (!demo) demo = newDemoStats();
    var s = demo;
    s.uptime_s += 1;
    var batch = 4 + Math.floor(Math.random() * 9); // 4..12 requests/sec
    for (var i = 0; i < batch; i++) {
      var path = DEMO_PATHS[Math.floor(Math.random() * DEMO_PATHS.length)];
      var roll = Math.random();
      s.requests += 1;
      if (roll < 0.58) {
        s.hits += 1;
        if (Math.random() < 0.18) s.prefetch_hits += 1;
        demoEvent(s, path, "HIT", 0.4 + Math.random() * 2);
      } else if (roll < 0.68) {
        s.stale += 1;
        if (Math.random() < 0.5) s.upstream_fetches += 1; // background revalidation
        demoEvent(s, path, "STALE", 0.6 + Math.random() * 2);
      } else if (roll < 0.82) {
        s.coalesced += 1;
        demoEvent(s, path, "COALESCED", 38 + Math.random() * 30);
      } else if (roll < 0.95) {
        s.misses += 1;
        s.upstream_fetches += 1;
        if (s.cache_entries < 128) {
          s.cache_entries += 1;
          s.cache_bytes += 900 + Math.floor(Math.random() * 4200);
        }
        demoEvent(s, path, "MISS", 45 + Math.random() * 35);
      } else {
        s.bypass += 1;
        s.upstream_fetches += 1;
        if (Math.random() < 0.6) s.invalidations += 1;
        demoEvent(s, path, "BYPASS", 40 + Math.random() * 30);
      }
      if (Math.random() < 0.08) s.prefetches += 1;
    }
    var cacheable = s.hits + s.stale + s.misses + s.coalesced;
    s.hit_ratio = cacheable > 0 ? (s.hits + s.stale) / cacheable : 0;
    render(s);
  }

  function startDemo(detail) {
    if (mode !== "demo") setMode("demo", detail);
    if (!demoTimer) {
      demoTick();
      demoTimer = setInterval(demoTick, POLL_MS);
    }
  }
  function stopDemo() {
    if (demoTimer) { clearInterval(demoTimer); demoTimer = null; }
  }

  /* ---------------- burst visualisation ---------------- */

  var dots = [];
  function buildDots() {
    var stage = els["burst-clients"];
    stage.innerHTML = "";
    dots = [];
    for (var i = 0; i < 100; i++) {
      var dot = document.createElement("span");
      dot.className = "dot" + (i === 0 ? " leader-dot" : "");
      var col = i % 20, row = Math.floor(i / 20);
      dot.style.left = (2 + col * 4.8) + "%";
      dot.style.top = (8 + row * 19) + "%";
      stage.appendChild(dot);
      dots.push(dot);
    }
  }

  function resetBurst() {
    dots.forEach(function (dot) {
      dot.style.transform = "";
      dot.style.opacity = "1";
      dot.classList.remove("coalesced-dot");
    });
    els["burst-gateway-sub"].textContent = "idle";
    els["burst-upstream-sub"].textContent = "0 fetches";
  }

  function runBurst() {
    if (burstRunning) return;
    burstRunning = true;
    els["burst-button"].disabled = true;
    resetBurst();

    var stage = els["burst-clients"];
    var rect = stage.getBoundingClientRect();
    var targetX = rect.width - 14;
    var targetY = rect.height / 2;

    els["burst-caption"].textContent =
      "100 identical requests arrive at the gateway at the same moment…";
    els["burst-gateway-sub"].textContent = "100 in flight";

    // Force layout so the reset paints before dots converge.
    void stage.offsetWidth;

    dots.forEach(function (dot, i) {
      var dx = targetX - dot.offsetLeft;
      var dy = targetY - dot.offsetTop;
      if (i > 0) dot.classList.add("coalesced-dot");
      dot.style.transform = "translate(" + dx + "px," + dy + "px)" +
        (i === 0 ? " scale(1.6)" : " scale(0.55)");
      dot.style.opacity = i === 0 ? "1" : "0.35";
    });

    var settleMs = reducedMotion.matches ? 60 : 1000;
    setTimeout(function () {
      els["burst-gateway-sub"].textContent = "1 fetch · 99 coalesced";
      els["burst-upstream-sub"].textContent = "1 fetch";
      els["burst-caption"].textContent =
        "Result: 1 upstream fetch, 99 requests coalesced onto it, 100 identical responses. " +
        "A naive pass-through proxy would have made 100 upstream fetches.";
      if (mode === "demo") {
        if (!demo) demo = newDemoStats();
        demo.requests += 100;
        demo.misses += 1;
        demo.coalesced += 99;
        demo.upstream_fetches += 1;
        if (demo.cache_entries < 128) {
          demo.cache_entries += 1;
          demo.cache_bytes += 2048;
        }
        demoEvent(demo, "/api/products/42 (burst ×100)", "COALESCED", 52);
        var cacheable = demo.hits + demo.stale + demo.misses + demo.coalesced;
        demo.hit_ratio = cacheable > 0 ? (demo.hits + demo.stale) / cacheable : 0;
        render(demo);
      }
      setTimeout(function () {
        burstRunning = false;
        els["burst-button"].disabled = false;
        resetBurst();
        els["burst-caption"].textContent =
          "Burst complete: 100 requests → 1 upstream fetch. Press again to replay.";
      }, reducedMotion.matches ? 400 : 2200);
    }, settleMs);
  }

  /* ---------------- main loop ---------------- */

  function poll() {
    fetchStats().then(function (stats) {
      if (mode !== "live") { stopDemo(); setMode("live"); }
      render(stats);
    }).catch(function () {
      if (mode === "live") {
        startDemo("The gateway stopped answering, so this page fell back to simulated demo data (same schema).");
      } else {
        startDemo();
      }
    });
  }

  buildScaffolding();
  buildDots();
  els["burst-button"].addEventListener("click", runBurst);
  window.addEventListener("resize", function () { if (!burstRunning) resetBurst(); });

  poll();
  setInterval(function () {
    // Live: poll every second. Demo: the simulation ticks every second,
    // and we quietly re-check for a real gateway every 10 seconds.
    if (mode === "live" || mode === "connecting") poll();
  }, POLL_MS);
  setInterval(function () { if (mode === "demo") poll(); }, LIVE_RETRY_MS);
})();
