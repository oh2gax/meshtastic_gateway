/* Debug -> Telemetry: the nodes that send telemetry and line graphs of their values.
 *
 * Data: /telemetry/nodes.json (node list) and /telemetry/data.json (graph data of one
 * node and period, grouped into charts). Graphs are drawn with uPlot: one chart per
 * group (e.g. "Channel use" = channel utilization + air time), all charts share the
 * cursor. Over long periods the server sends means per time bucket with their min and
 * max, drawn as a faint band. Dragging across a graph zooms all graphs (the data of the
 * new period is fetched, so it gets finer); double-click or "Reset zoom" goes back.
 */
(function () {
  "use strict";
  var pane = document.getElementById("tmPane");
  if (!pane || typeof uPlot === "undefined") return;
  // On a node page the graphs of that one node are shown, without the node list.
  var single = pane.getAttribute("data-single") === "1";

  var RANGES = { "24h": "24 hours", "7d": "7 days", "30d": "30 days", "1y": "1 year" };
  var SECTIONS = { device: "Device", environment: "Environment", power: "Power", air: "Air quality",
                   local: "Radio stats", health: "Health", host: "Host", signal: "Signal" };
  var MONTHS = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"];
  var NODE_KEY = "mg-telem-node", RANGE_KEY = "mg-telem-range";

  var state = {
    started: false, nodes: [], node: null, range: "7d", zoom: null,
    data: null, dataKey: "", charts: [], timer: null
  };
  try { state.range = localStorage.getItem(RANGE_KEY) || "7d"; } catch (e) {}
  if (!RANGES[state.range]) state.range = "7d";
  if (single) state.node = pane.getAttribute("data-node");

  // ---------- helpers ----------
  function esc(s) {
    return String(s == null ? "" : s).replace(/[&<>"']/g, function (c) {
      return { "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c];
    });
  }
  function fmtNum(v) {
    if (v == null || isNaN(v)) return "–";
    var a = Math.abs(v);
    var d = a >= 1000 ? 0 : a >= 100 ? 1 : a >= 10 ? 1 : a >= 1 ? 2 : a >= 0.01 ? 3 : 4;
    if (a === 0) d = 0;
    var s = v.toFixed(d);
    if (s.indexOf(".") >= 0) s = s.replace(/0+$/, "").replace(/\.$/, "");
    if (a >= 10000) s = s.replace(/\B(?=(\d{3})+(?!\d))/g, "\u202f");
    return s === "-0" ? "0" : s;
  }
  function withUnit(v, unit) {
    var s = fmtNum(v);
    return unit ? s + (unit === "%" || unit === "°" ? "" : " ") + unit : s;
  }
  function fmtCount(n) { return String(n || 0).replace(/\B(?=(\d{3})+(?!\d))/g, " "); }
  function ago(ts) {
    var s = Math.max(0, Math.floor(Date.now() / 1000 - ts));
    if (s < 90) return "just now";
    if (s < 5400) return Math.round(s / 60) + " min ago";
    if (s < 129600) return Math.round(s / 3600) + " h ago";
    return Math.round(s / 86400) + " d ago";
  }
  function utcMode() { return mgTzMode() !== "local"; }
  // Calendar parts of a time in the chosen zone (UTC or the browser's local time).
  function parts(ts) {
    var d = new Date(ts * 1000);
    return utcMode()
      ? { y: d.getUTCFullYear(), mo: d.getUTCMonth(), d: d.getUTCDate(), h: d.getUTCHours(), mi: d.getUTCMinutes() }
      : { y: d.getFullYear(), mo: d.getMonth(), d: d.getDate(), h: d.getHours(), mi: d.getMinutes() };
  }
  function p2(n) { return (n < 10 ? "0" : "") + n; }
  function cssVar(name, fallback) {
    var v = getComputedStyle(document.documentElement).getPropertyValue(name);
    return (v && v.trim()) || fallback;
  }
  function isDark() { return document.documentElement.getAttribute("data-bs-theme") === "dark"; }
  function palette() {
    return isDark()
      ? ["#7aa2ff", "#ff8a7a", "#4fd1a5", "#f6c453", "#c4a5ff", "#56d4e8", "#ff8fc7", "#b5e36b"]
      : ["#1f5fd1", "#d1432f", "#0f8a63", "#c27c0e", "#7444d6", "#0b8aa3", "#c2306f", "#5f8f12"];
  }
  function alpha(hex, a) {
    var n = parseInt(hex.slice(1), 16);
    return "rgba(" + (n >> 16 & 255) + "," + (n >> 8 & 255) + "," + (n & 255) + "," + a + ")";
  }

  // ---------- node list ----------
  function latestHtml(n) {
    var out = [];
    if (n.battery) {
      out.push(n.battery.v > 100
        ? '<span title="Battery level 101 % means the node runs on external power"><i class="bi bi-plug"></i> powered</span>'
        : '<span title="Battery"><i class="bi bi-battery-half"></i> ' + fmtNum(n.battery.v) + " %</span>");
    }
    if (n.voltage) out.push('<span title="Voltage">' + fmtNum(n.voltage.v) + " V</span>");
    if (n.temperature) out.push('<span title="Temperature"><i class="bi bi-thermometer-half"></i> ' + fmtNum(n.temperature.v) + " °C</span>");
    if (n.humidity) out.push('<span title="Humidity"><i class="bi bi-droplet"></i> ' + fmtNum(n.humidity.v) + " %</span>");
    if (n.pressure) out.push('<span title="Pressure">' + fmtNum(n.pressure.v) + " hPa</span>");
    return out.join('<span class="tm-sep">·</span>') || '<span class="dim">—</span>';
  }
  function renderNodes() {
    var tb = document.querySelector("#tmNodes tbody");
    if (!tb) return;
    var myId = pane.getAttribute("data-my-id") || "";
    if (!state.nodes.length) {
      tb.innerHTML = '<tr><td colspan="5" class="empty-state"><i class="bi bi-graph-up"></i>' +
        "No telemetry received yet. Nodes send their battery and sensor values every 30 minutes by default; " +
        "they appear here as they arrive.</td></tr>";
      return;
    }
    tb.innerHTML = state.nodes.map(function (n) {
      var badges = n.sections.map(function (s) {
        return '<span class="tm-badge tm-' + s + '">' + esc(SECTIONS[s] || s) + "</span>";
      }).join(" ");
      var other = utcMode() ? "Local " + mgFmtTs(n.last_ts, "local") : "UTC " + mgFmtTs(n.last_ts, "utc");
      return '<tr data-id="' + esc(n.id) + '" class="tm-row' + (n.id === state.node ? " table-active" : "") + '">' +
        '<td><div class="fw-medium">' + esc(n.name) +
        (n.id === myId ? ' <span class="chip">this gateway</span>' : "") + '</div><div class="node-id">' + esc(n.id) + "</div></td>" +
        "<td>" + badges + "</td>" +
        '<td class="small text-nowrap">' + latestHtml(n) + "</td>" +
        '<td class="mono small text-nowrap" title="' + esc(other) + '">' + esc(mgFmtTs(n.last_ts)) +
        '<div class="dim">' + esc(ago(n.last_ts)) + "</div></td>" +
        '<td class="mono small text-end text-nowrap" title="Values stored">' + fmtCount(n.points) +
        '<div class="dim">since ' + esc(mgFmtTs(n.first_ts).slice(0, 10)) + "</div></td></tr>";
    }).join("");
  }
  function loadNodes() {
    if (single) return Promise.resolve();
    return fetch("/telemetry/nodes.json", { cache: "no-store" })
      .then(function (r) { return r.json(); })
      .then(function (j) {
        state.nodes = j.nodes || [];
        if (!state.node || !state.nodes.some(function (n) { return n.id === state.node; })) {
          var want = new URL(location.href).searchParams.get("node") || pane.getAttribute("data-node") || "";
          var saved = ""; try { saved = localStorage.getItem(NODE_KEY) || ""; } catch (e) {}
          var pick = [want, saved].filter(function (id) {
            return id && state.nodes.some(function (n) { return n.id === id; });
          })[0];
          state.node = pick || (state.nodes[0] && state.nodes[0].id) || null;
        }
        renderNodes();
      })
      .catch(function () {});
  }
  var nodesBody = document.querySelector("#tmNodes tbody");
  if (nodesBody) nodesBody.addEventListener("click", function (ev) {
    var tr = ev.target.closest("tr[data-id]");
    if (!tr || tr.getAttribute("data-id") === state.node) return;
    selectNode(tr.getAttribute("data-id"));
  });
  function selectNode(id) {
    state.node = id; state.zoom = null;
    try { localStorage.setItem(NODE_KEY, id); } catch (e) {}
    var u = new URL(location.href);
    u.searchParams.set("tab", "telemetry"); u.searchParams.set("node", id);
    history.replaceState(null, "", u);
    renderNodes();
    loadData(true);
  }

  // ---------- graph data ----------
  function window_() {
    if (state.zoom) return "from=" + state.zoom[0] + "&to=" + state.zoom[1];
    return "range=" + state.range;
  }
  function loadData(force) {
    if (!state.node) { document.getElementById("tmMain").classList.add("d-none"); return Promise.resolve(); }
    var q = "node=" + encodeURIComponent(state.node) + "&" + window_();
    document.getElementById("tmCsv").href = "/telemetry/csv?" + q;
    return fetch("/telemetry/data.json?" + q, { cache: "no-store" })
      .then(function (r) { return r.json(); })
      .then(function (d) {
        // A periodic refresh that brings nothing new leaves the graphs alone.
        var key = JSON.stringify(d.groups) + d.bucket;
        if (!force && key === state.dataKey) return;
        state.data = d; state.dataKey = key;
        draw();
      })
      .catch(function () {});
  }

  // ---------- drawing ----------
  function destroyCharts() {
    state.charts.forEach(function (c) { try { c.u.destroy(); } catch (e) {} });
    state.charts = [];
  }
  function timeValues(u, splits, axisIdx, space, incr) {
    var prev = null;
    return splits.map(function (ts) {
      var p = parts(ts), s;
      if (incr >= 28 * 86400) {
        s = MONTHS[p.mo] + (prev === null || p.y !== prev.y || p.mo === 0 ? "\n" + p.y : "");
      } else if (incr >= 86400) {
        s = MONTHS[p.mo] + " " + p.d + (prev === null || p.y !== prev.y ? "\n" + p.y : "");
      } else {
        s = p2(p.h) + ":" + p2(p.mi) +
          (prev === null || p.d !== prev.d ? "\n" + MONTHS[p.mo] + " " + p.d : "");
      }
      prev = p;
      return s;
    });
  }
  function infoText(d) {
    var span = d.t1 - d.t0, what;
    if (state.zoom) {
      what = "Zoomed to " + mgFmtTs(d.t0).slice(0, 16) + " – " + mgFmtTs(d.t1).slice(0, 16);
    } else {
      what = "Last " + RANGES[state.range];
    }
    var res;
    if (!d.bucket) res = "every value as received";
    else {
      var b = d.bucket, lbl = b >= 86400 ? (b / 86400) + "-day" : b >= 3600 ? (b / 3600) + "-hour" : (b / 60) + "-minute";
      res = lbl + " means; the shaded band shows the minimum and maximum";
    }
    var zone = utcMode() ? "times in UTC" : "local time (" + mgUtcOffset() + ")";
    return what + " · " + res + " · " + zone + " · drag across a graph to zoom, double-click to zoom out";
  }
  function statsHtml(g, colors) {
    return g.series.map(function (s, i) {
      var st = s.stats || {};
      var u = g.unit;
      var extra = (s.metric === 1 && st.max > 100) ? ' <span class="dim">(101 % = external power)</span>' : "";
      return '<div class="tm-stat"><span class="tm-swatch" style="background:' + colors[i % colors.length] + '"></span>' +
        '<span class="tm-stat-label">' + esc(s.label) + "</span>" +
        " min <b>" + esc(withUnit(st.min, u)) + "</b>" +
        " · mean <b>" + esc(withUnit(st.mean, u)) + "</b>" +
        " · max <b>" + esc(withUnit(st.max, u)) + "</b>" +
        " · last <b>" + esc(withUnit(st.last, u)) + "</b>" +
        ' <span class="dim">n = ' + fmtCount(st.n) + "</span>" + extra + "</div>";
    }).join("");
  }
  function draw() {
    var d = state.data;
    var main = document.getElementById("tmMain");
    var box = document.getElementById("tmCharts");
    destroyCharts();
    if (!d) return;
    main.classList.remove("d-none");
    var node = state.nodes.filter(function (n) { return n.id === d.node; })[0];
    var titleEl = document.getElementById("tmTitle");
    if (titleEl) titleEl.innerHTML = '<a href="/node/' + encodeURIComponent(d.node) + '">' + esc(d.name || d.node) + '</a>' +
      ' <span class="node-id">' + esc(d.node) + "</span>";
    if (single) {    // the signal history first on a node page
      d.groups.sort(function (a, b) { return (a.section === "signal" ? 0 : 1) - (b.section === "signal" ? 0 : 1); });
    }
    document.querySelectorAll("#tmRange [data-range]").forEach(function (b) {
      b.classList.toggle("active", !state.zoom && b.getAttribute("data-range") === state.range);
    });
    document.getElementById("tmReset").classList.toggle("d-none", !state.zoom);
    document.getElementById("tmInfo").textContent = infoText(d);
    if (!d.groups.length) {
      box.innerHTML = '<div class="col-12"><div class="card card-body empty-state"><i class="bi bi-graph-up"></i>' +
        (single ? "No signal history or telemetry in this period yet. The gateway stores the signal of every node it hears, in 30-minute steps."
                : "No values from " + esc(node ? node.name : d.node) + " in this period.") + "</div></div>";
      return;
    }
    var colors = palette();
    var text = cssVar("--mg-muted", "#6b7280");
    var grid = isDark() ? "rgba(255,255,255,.07)" : "rgba(15,23,42,.07)";
    var tick = isDark() ? "rgba(255,255,255,.18)" : "rgba(15,23,42,.18)";
    var bg = cssVar("--mg-surface", "#fff");
    var mono = cssVar("--mg-mono", "monospace");
    var font = "11px " + mono;
    var wide = d.groups.length > 1;

    box.innerHTML = d.groups.map(function (g, gi) {
      return '<div class="' + (wide ? "col-12 col-xxl-6" : "col-12") + '"><div class="card tm-card"><div class="card-body">' +
        '<div class="tm-card-head"><div class="tm-card-title">' + esc(g.title) +
        (g.unit ? ' <span class="tm-unit">' + esc(g.unit) + "</span>" : "") +
        ' <span class="tm-badge tm-' + esc(g.section) + '">' + esc(SECTIONS[g.section] || g.section_title) + "</span></div>" +
        '<div class="tm-read mono" id="tmRead' + gi + '"></div></div>' +
        '<div class="tm-plot" id="tmPlot' + gi + '"></div>' +
        '<div class="tm-stats mono">' + statsHtml(g, colors) + "</div></div></div></div>";
    }).join("");

    d.groups.forEach(function (g, gi) {
      var el = document.getElementById("tmPlot" + gi);
      var data = [g.x], series = [{}], bands = [], main_ = [];
      g.series.forEach(function (s, i) {
        var c = colors[i % colors.length];
        data.push(s.y);
        main_.push(series.length);
        series.push({
          label: s.label, stroke: c, width: 1.4, spanGaps: false,
          points: { show: function (u, si, i0, i1) { return !d.bucket && (i1 - i0) < 150; }, size: 4, width: 1, fill: bg }
        });
        if (s.hi && s.lo) {
          data.push(s.hi, s.lo);
          var hi = series.length, lo = series.length + 1;
          series.push({ label: s.label + " max", stroke: alpha(c, 0.28), width: 0.6, spanGaps: false, points: { show: false } });
          series.push({ label: s.label + " min", stroke: alpha(c, 0.28), width: 0.6, spanGaps: false, points: { show: false } });
          bands.push({ series: [hi, lo], fill: alpha(c, isDark() ? 0.16 : 0.12) });
        }
      });
      var read = document.getElementById("tmRead" + gi);
      var opts = {
        width: Math.max(280, el.clientWidth), height: wide ? 230 : 280,
        tzDate: function (ts) { return utcMode() ? uPlot.tzDate(new Date(ts * 1000), "Etc/UTC") : new Date(ts * 1000); },
        legend: { show: false },
        scales: {
          x: { time: true, range: function () { return [d.t0, d.t1]; } },
          // A flat line (e.g. 101 % on mains power) gets a narrow scale around it, not 0…200.
          y: { range: function (u, min, max) {
            if (min == null) return [0, 1];
            if (min === max) { var pad = Math.max(Math.abs(min) * 0.02, 0.5); return [min - pad, max + pad]; }
            return uPlot.rangeNum(min, max, 0.1, true);
          } }
        },
        series: series, bands: bands,
        cursor: {
          sync: { key: "mg-telem" }, drag: { x: true, y: false, setScale: false },
          points: { size: 6, width: 1.5, fill: bg }
        },
        axes: [
          { stroke: text, font: font,
            grid: { stroke: grid, width: 1 }, ticks: { stroke: tick, width: 1, size: 4 },
            space: 64, values: timeValues },
          { stroke: text, font: font, labelFont: font, label: g.unit || "", labelSize: g.unit ? 16 : 0,
            grid: { stroke: grid, width: 1 }, ticks: { stroke: tick, width: 1, size: 4 },
            values: function (u, vals) { return vals.map(fmtNum); },
            size: function (u, values) {
              var m = 0; (values || []).forEach(function (v) { m = Math.max(m, String(v).length); });
              return Math.max(40, m * 7 + 16);
            } }
        ],
        hooks: {
          setCursor: [function (u) {
            var i = u.cursor.idx;
            if (i == null || g.x[i] == null) { read.textContent = ""; return; }
            var vals = g.series.map(function (s) {
              var v = s.y[i];
              if (v == null) return null;
              var t = withUnit(v, g.unit);
              if (s.lo && s.hi && s.lo[i] != null) t += " (" + fmtNum(s.lo[i]) + "…" + fmtNum(s.hi[i]) + ")";
              return (g.series.length > 1 ? s.label + " " : "") + t;
            }).filter(Boolean);
            read.textContent = vals.length ? mgFmtTs(g.x[i]).slice(0, 16) + "  " + vals.join("  ·  ") : "";
          }],
          setSelect: [function (u) {
            if (u.select.width < 8) return;
            var a = Math.round(u.posToVal(u.select.left, "x"));
            var b = Math.round(u.posToVal(u.select.left + u.select.width, "x"));
            u.setSelect({ left: 0, width: 0, top: 0, height: 0 }, false);
            zoomTo(a, b);
          }],
          ready: [function (u) {
            u.over.addEventListener("dblclick", function (ev) { ev.preventDefault(); resetZoom(); });
          }]
        }
      };
      var u = new uPlot(opts, data, el);
      state.charts.push({ u: u, el: el });
    });
  }
  function zoomTo(a, b) {
    if (b - a < 600) { var m = (a + b) / 2; a = Math.round(m - 300); b = Math.round(m + 300); }
    state.zoom = [a, b];
    loadData(true);
  }
  function resetZoom() {
    if (!state.zoom) return;
    state.zoom = null;
    loadData(true);
  }
  document.getElementById("tmReset").addEventListener("click", resetZoom);
  document.querySelectorAll("#tmRange [data-range]").forEach(function (b) {
    b.addEventListener("click", function () {
      state.range = b.getAttribute("data-range"); state.zoom = null;
      try { localStorage.setItem(RANGE_KEY, state.range); } catch (e) {}
      loadData(true);
    });
  });

  // Keep the graphs as wide as their cards.
  if (window.ResizeObserver) {
    var ro = new ResizeObserver(function () {
      state.charts.forEach(function (c) {
        var w = Math.max(280, c.el.clientWidth);
        if (Math.abs(w - c.u.width) > 2) c.u.setSize({ width: w, height: c.u.height });
      });
    });
    ro.observe(document.getElementById("tmCharts"));
  }
  // Theme and time-zone switches redraw from the data already loaded.
  new MutationObserver(function () { if (state.data) draw(); })
    .observe(document.documentElement, { attributes: true, attributeFilter: ["data-bs-theme"] });
  window.addEventListener("mg-tz-change", function () { renderNodes(); if (state.data) draw(); });

  // ---------- start / refresh ----------
  function tick() {
    if ((!single && !pane.classList.contains("active")) || document.hidden) return;
    loadNodes().then(function () { if (!state.zoom) loadData(false); });
  }
  function start() {
    if (state.started) { tick(); return; }
    state.started = true;
    loadNodes().then(function () { return loadData(true); });
    state.timer = setInterval(tick, 60000);
  }
  if (single || pane.classList.contains("active")) start();
  window.addEventListener("mg-tab-shown", function (ev) { if (ev.detail === "telemetry") start(); });
})();
