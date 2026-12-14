/* Debug -> Statistics: what the gateway has heard over a day, a week, a month or a year.
 *
 * Data: /stats/data.json?range=24h|7d|30d|1y&tz=<minutes east of UTC>. The server counts
 * everything into bars of one hour, six hours, one day or one week; with local time
 * chosen in the top bar the bars follow the local clock (days start at local midnight).
 * Bar graphs are stacked uPlot bars, the channel graph is a line graph; tables show the
 * top entries of the period with a share bar.
 */
(function () {
  "use strict";
  var pane = document.getElementById("stPane");
  if (!pane || typeof uPlot === "undefined") return;

  var RANGES = { "24h": "24 hours", "7d": "7 days", "30d": "30 days", "1y": "year" };
  var MONTHS = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"];
  var DAYS = ["Sun", "Mon", "Tue", "Wed", "Thu", "Fri", "Sat"];
  var RANGE_KEY = "mg-stats-range";
  var HOPS = [["h0", "direct"], ["h1", "1 hop"], ["h2", "2 hops"], ["h3", "3 or more"], ["hu", "not known"]];

  var state = { started: false, range: "24h", data: null, key: "", charts: [], timer: null, loading: false };
  try { state.range = localStorage.getItem(RANGE_KEY) || "24h"; } catch (e) {}
  if (!RANGES[state.range]) state.range = "24h";

  // ---------- helpers ----------
  function esc(s) {
    return String(s == null ? "" : s).replace(/[&<>"']/g, function (c) {
      return { "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c];
    });
  }
  function num(n) { return String(Math.round(n || 0)).replace(/\B(?=(\d{3})+(?!\d))/g, " "); }
  function pct(part, total) {
    if (!total) return "";
    var p = 100 * part / total;
    return (p >= 10 ? Math.round(p) : p >= 1 ? p.toFixed(1) : p > 0 ? "<1" : "0") + " %";
  }
  function plural(n, one, many) { return num(n) + " " + (n === 1 ? one : (many || one + "s")); }
  function utcMode() { return mgTzMode() !== "local"; }
  function tzMinutes() { return utcMode() ? 0 : -new Date().getTimezoneOffset(); }
  function parts(ts) {
    var d = new Date(ts * 1000);
    return utcMode()
      ? { y: d.getUTCFullYear(), mo: d.getUTCMonth(), d: d.getUTCDate(), h: d.getUTCHours(), mi: d.getUTCMinutes(), wd: d.getUTCDay() }
      : { y: d.getFullYear(), mo: d.getMonth(), d: d.getDate(), h: d.getHours(), mi: d.getMinutes(), wd: d.getDay() };
  }
  function p2(n) { return (n < 10 ? "0" : "") + n; }
  function cssVar(name, fallback) {
    var v = getComputedStyle(document.documentElement).getPropertyValue(name);
    return (v && v.trim()) || fallback;
  }
  function isDark() { return document.documentElement.getAttribute("data-bs-theme") === "dark"; }
  function colors() {
    return isDark()
      ? { h0: "#4fd1a5", h1: "#7aa2ff", h2: "#f6c453", h3: "#ff8a7a", hu: "#6b7385",
          dm: "#7aa2ff", bc: "#56d4e8", out: "#c4a5ff", cu: "#7aa2ff", air: "#ff8a7a", bar: "#7aa2ff" }
      : { h0: "#0f8a63", h1: "#1f5fd1", h2: "#c27c0e", h3: "#d1432f", hu: "#b6bdc9",
          dm: "#1f5fd1", bc: "#0b8aa3", out: "#7444d6", cu: "#1f5fd1", air: "#d1432f", bar: "#1f5fd1" };
  }
  // "13 Dec 14:00–15:00", "Sat 13 Dec", "week from Mon 7 Dec"
  function barLabel(ts, size) {
    var a = parts(ts);
    var day = a.d + " " + MONTHS[a.mo];
    if (size >= 7 * 86400) return "week from " + DAYS[a.wd] + " " + day;
    if (size >= 86400) return DAYS[a.wd] + " " + day;
    var b = parts(ts + size);
    return DAYS[a.wd] + " " + day + " " + p2(a.h) + ":" + p2(a.mi) + "–" + p2(b.h) + ":" + p2(b.mi);
  }
  function perWhat(size) {
    return size >= 7 * 86400 ? "week" : size >= 86400 ? "day" : size > 3600 ? (size / 3600) + " hours" : "hour";
  }
  function sum(a) { var s = 0; for (var i = 0; i < a.length; i++) s += a[i] || 0; return s; }
  function nodeLink(id, name) {
    return '<a href="/node/' + encodeURIComponent(id) + '">' + esc(name || id) + "</a>";
  }

  // ---------- tiles ----------
  function tile(icon, value, label, sub, title) {
    return '<div class="st-tile"' + (title ? ' title="' + esc(title) + '"' : "") + '><div class="st-tile-label"><i class="bi bi-' + icon + '"></i> ' +
      esc(label) + '</div><div class="st-tile-num">' + value + '</div><div class="st-tile-sub">' + (sub || "&nbsp;") + "</div></div>";
  }
  function tilesHtml(d) {
    var t = d.tiles, out = [];
    out.push(tile("diagram-3", num(t.nodes), "Nodes heard", num(t.nodes_direct) + " of them directly",
      "Other nodes the gateway has heard in this period; directly = without a relay in between"));
    out.push(tile("stars", num(t.new_nodes), "New nodes", d.since > d.t0 ? "since " + mgFmtTs(d.since).slice(0, 10) : "heard for the first time",
      "Nodes with a name that were heard for the first time in this period. Counted since " + mgFmtTs(d.since).slice(0, 16)));
    out.push(tile("broadcast", num(t.packets), "Packets heard",
      t.direct_pct == null ? "" : (t.direct_pct >= 10 ? Math.round(t.direct_pct) : t.direct_pct) + " % directly",
      "All packets heard from other nodes: positions, telemetry, node info, messages … Directly = arrived without a relay"));
    out.push(tile("envelope", num(t.msg_dm + t.msg_bc), "Messages received", num(t.msg_dm) + " direct · " + num(t.msg_bc) + " channel",
      "Text messages: direct messages to the gateway and messages on its channels"));
    out.push(tile("send", num(t.msg_out), "Messages sent", "", "Messages sent by the gateway, with the replies of the services"));
    out.push(tile("geo-alt", num(t.positions), "Positions stored", "from " + plural(t.pos_nodes, "node"),
      "Position reports stored for the map tracks"));
    out.push(tile("signpost-split", num(t.traces), "Traceroutes", t.traces ? num(t.traces_ok) + " found a route" : "",
      "Traceroutes started from the gateway (web page and cmd trace)"));
    out.push(tile("robot", num(t.service_req), "Service requests", t.service_fail ? num(t.service_fail) + " failed" : "",
      "Requests to the services (wx, taf, cmd …)"));
    return out.join("");
  }

  // ---------- graphs ----------
  function destroyCharts() {
    state.charts.forEach(function (c) { try { c.u.destroy(); } catch (e) {} });
    state.charts = [];
  }
  function timeValues(u, splits, axisIdx, space, incr) {
    var prev = null;
    return splits.map(function (ts) {
      var p = parts(ts), s;
      if (incr >= 28 * 86400) s = MONTHS[p.mo] + (prev === null || p.y !== prev.y || p.mo === 0 ? "\n" + p.y : "");
      else if (incr >= 86400) s = MONTHS[p.mo] + " " + p.d + (prev === null || p.y !== prev.y ? "\n" + p.y : "");
      else s = p2(p.h) + ":" + p2(p.mi) + (prev === null || p.d !== prev.d ? "\n" + MONTHS[p.mo] + " " + p.d : "");
      prev = p;
      return s;
    });
  }
  // cfg: { id, title, hint, kind: "bars" | "lines", unit, series: [{ label, color, y }] }
  function chartCard(cfg, d, wide) {
    return '<div class="' + (wide ? "col-12 col-xxl-6" : "col-12") + '"><div class="card tm-card"><div class="card-body">' +
      '<div class="tm-card-head"><div class="tm-card-title"' + (cfg.hint ? ' title="' + esc(cfg.hint) + '"' : "") + ">" + esc(cfg.title) +
      ' <span class="tm-unit">' + esc(cfg.unit || "per " + perWhat(d.bucket)) + "</span></div></div>" +
      // its own line with a fixed height, so the card does not move when the pointer comes
      '<div class="st-read mono" id="stRead_' + cfg.id + '"></div>' +
      (cfg.empty ? '<div class="st-empty">' + esc(cfg.empty) + "</div>" : '<div class="tm-plot" id="stPlot_' + cfg.id + '"></div>') +
      '<div class="tm-stats mono">' + cfg.series.map(function (s) {
        return '<span class="st-key"><span class="tm-swatch" style="background:' + s.color + '"></span>' + esc(s.label) +
          (cfg.kind === "bars" && !cfg.noTotals ? " <b>" + num(sum(s.y)) + "</b>" : "") + "</span>";
      }).join("") + (cfg.note ? '<div class="st-note">' + esc(cfg.note) + "</div>" : "") + "</div></div></div></div>";
  }
  function drawChart(cfg, d) {
    var el = document.getElementById("stPlot_" + cfg.id);
    if (!el) return;
    var read = document.getElementById("stRead_" + cfg.id);
    var text = cssVar("--mg-muted", "#6b7280");
    var grid = isDark() ? "rgba(255,255,255,.07)" : "rgba(15,23,42,.07)";
    var tick = isDark() ? "rgba(255,255,255,.18)" : "rgba(15,23,42,.18)";
    var bg = cssVar("--mg-surface", "#fff");
    var font = "11px " + cssVar("--mg-mono", "monospace");
    var x = d.x, n = x.length, size = d.bucket, bars = cfg.kind === "bars";
    var data = [x], series = [{}], top = 0;

    if (bars) {
      // Stacked: each series is drawn as the running total, the tallest first, so the
      // shorter ones cover its lower part.
      var cum = [], run = new Array(n).fill(0);
      cfg.series.forEach(function (s) {
        run = run.map(function (v, i) { return v + (s.y[i] || 0); });
        cum.push(run.slice());
      });
      top = Math.max.apply(null, run.concat([0]));
      var path = uPlot.paths.bars({ size: [0.82, 80, 1], align: 1 });
      for (var k = cfg.series.length - 1; k >= 0; k--) {
        data.push(cum[k]);
        series.push({ label: cfg.series[k].label, stroke: cfg.series[k].color, fill: cfg.series[k].color, width: 0,
                      paths: path, points: { show: false } });
      }
    } else {
      cfg.series.forEach(function (s) {
        // a value belongs to its whole bar: draw it at the middle
        data.push(s.y);
        series.push({ label: s.label, stroke: s.color, width: 1.5, spanGaps: false,
                      points: { show: n <= 60, size: 4, width: 1, fill: bg } });
        s.y.forEach(function (v) { if (v != null && v > top) top = v; });
      });
      data[0] = x.map(function (t) { return t + size / 2; });
    }

    function barIndex(u) {
      if (u.cursor.left == null || u.cursor.left < 0) return -1;
      var i = Math.floor((u.posToVal(u.cursor.left, "x") - x[0]) / size);
      return i >= 0 && i < n ? i : -1;
    }
    var opts = {
      width: Math.max(280, el.clientWidth), height: 220,
      tzDate: function (ts) { return utcMode() ? uPlot.tzDate(new Date(ts * 1000), "Etc/UTC") : new Date(ts * 1000); },
      legend: { show: false },
      scales: {
        x: { time: true, range: function () { return [x[0], x[n - 1] + size]; } },
        y: { range: function () { return bars ? [0, Math.max(4, Math.ceil(top * 1.08))] : [0, Math.max(1, top * 1.15)]; } }
      },
      series: series,
      cursor: { sync: { key: "mg-stats" }, drag: { x: false, y: false }, y: false, points: { show: false } },
      axes: [
        { stroke: text, font: font, grid: { stroke: grid, width: 1 }, ticks: { stroke: tick, width: 1, size: 4 },
          space: 64, values: timeValues },
        { stroke: text, font: font, grid: { stroke: grid, width: 1 }, ticks: { stroke: tick, width: 1, size: 4 },
          incrs: bars ? [1, 2, 5, 10, 20, 50, 100, 200, 500, 1000, 2000, 5000, 10000, 20000, 50000, 100000, 200000, 500000, 1000000] : undefined,
          values: function (u, vals) { return vals.map(function (v) { return bars ? num(v) : String(Math.round(v * 100) / 100); }); },
          size: function (u, values) {
            var m = 0; (values || []).forEach(function (v) { m = Math.max(m, String(v).length); });
            return Math.max(40, m * 7 + 16);
          } }
      ],
      hooks: {
        setCursor: [function (u) {
          var i = barIndex(u);
          if (i < 0) { read.textContent = ""; return; }
          var vals = cfg.series.map(function (s) {
            var v = s.y[i];
            if (v == null || (bars && !v)) return null;
            return s.label + " " + (bars ? num(v) : v + (cfg.suffix || ""));
          }).filter(Boolean);
          var total = bars && cfg.series.length > 1 ? "  = " + num(cfg.series.reduce(function (a, s) { return a + (s.y[i] || 0); }, 0)) : "";
          read.textContent = barLabel(x[i], size) + "  " + (vals.length ? vals.join(" · ") + total : bars ? "0" : "no value");
        }]
      }
    };
    state.charts.push({ u: new uPlot(opts, data, el), el: el });
  }

  // ---------- tables ----------
  function shareCell(part, total, color) {
    var w = total ? Math.max(1, Math.round(100 * part / total)) : 0;
    return '<td class="st-share"><div class="st-bar"><span style="width:' + w + "%" + (color ? ";background:" + color : "") + '"></span></div></td>' +
      '<td class="mono small text-end text-nowrap st-pct">' + esc(pct(part, total)) + "</td>";
  }
  function tableCard(title, hint, head, rows, empty, note) {
    return '<div class="col-12 col-lg-6 col-xxl-4"><div class="card table-card st-table-card"><div class="st-table-title"' +
      (hint ? ' title="' + esc(hint) + '"' : "") + ">" + esc(title) + "</div>" +
      (rows.length
        ? '<div class="table-responsive"><table class="table table-sm align-middle mb-0"><thead><tr>' + head + "</tr></thead><tbody>" +
          rows.join("") + "</tbody></table></div>"
        : '<div class="st-empty">' + esc(empty) + "</div>") +
      (note ? '<div class="st-note px-3 pb-2">' + esc(note) + "</div>" : "") + "</div></div>";
  }
  function hopsText(h) { return h == null ? "–" : h === 0 ? "direct" : h + (h === 1 ? " hop" : " hops"); }
  function tablesHtml(d) {
    var t = d.tables, c = colors(), out = [];
    var sinceNote = d.since > d.t0 ? "Counted since " + mgFmtTs(d.since).slice(0, 16) + "." : "";

    out.push(tableCard("Most active nodes", "The nodes the gateway heard most packets from",
      "<th>Node</th><th class='text-end'>Packets</th><th colspan='2'>Share</th><th class='text-end'>Nearest</th>",
      t.top_nodes.map(function (r) {
        return "<tr><td>" + nodeLink(r.id, r.name) + '</td><td class="mono small text-end">' + num(r.n) + "</td>" +
          shareCell(r.n, t.packets, c.bar) + '<td class="small text-end text-nowrap" title="Fewest hops in this period">' + hopsText(r.hops) + "</td></tr>";
      }), "No packets heard in this period."));

    out.push(tableCard("Busiest relays", "The nodes that passed most packets of other nodes on to the gateway (the last relay of each packet)",
      "<th>Relay</th><th class='text-end'>Passed on</th><th colspan='2'>Share</th><th class='text-end'>For</th>",
      t.relays.map(function (r) {
        return "<tr><td>" + nodeLink(r.id, r.name) + '</td><td class="mono small text-end">' + num(r.n) + "</td>" +
          shareCell(r.n, t.relay_total, c.h1) + '<td class="small text-end text-nowrap">' + plural(r.srcs, "node") + "</td></tr>";
      }), "No relayed packets with a known relay in this period.",
      t.relays.length ? "Share of all relayed packets, counted per day from " + mgFmtTs(t.relay_from).slice(0, 10) + "; kept for 60 days." : ""));

    out.push(tableCard("Packets by type", "What the traffic the gateway hears is made of",
      "<th>Type</th><th class='text-end'>Packets</th><th colspan='2'>Share</th>",
      t.types.map(function (r) {
        return '<tr><td title="' + esc(r.port) + '">' + esc(r.label) + '</td><td class="mono small text-end">' + num(r.n) + "</td>" +
          shareCell(r.n, t.type_total, c.h0) + "</tr>";
      }), "Not counted yet: the types are counted from " + mgFmtTs(d.since).slice(0, 16) + " on.", sinceNote));

    var chMax = t.channels.reduce(function (a, r) { return a + r["in"] + r.out; }, 0);
    out.push(tableCard("Channel messages", "Text messages on the channels, by channel",
      "<th>Channel</th><th class='text-end'>Received</th><th class='text-end'>Sent</th><th colspan='2'>Share</th>",
      t.channels.map(function (r) {
        return "<tr><td>" + esc(r.name) + '</td><td class="mono small text-end">' + num(r["in"]) + '</td><td class="mono small text-end">' + num(r.out) + "</td>" +
          shareCell(r["in"] + r.out, chMax, c.bc) + "</tr>";
      }), "No channel messages in this period."));

    var hwTotal = t.hardware.reduce(function (a, r) { return a + r.n; }, 0);
    out.push(tableCard("Hardware", "The hardware models of the nodes heard in this period",
      "<th>Model</th><th class='text-end'>Nodes</th><th colspan='2'>Share</th>",
      t.hardware.map(function (r) {
        return '<tr><td class="' + (/^[A-Z0-9_]+$/.test(r.hw) ? "mono small" : "small text-body-secondary") + '">' + esc(r.hw) +
          '</td><td class="mono small text-end">' + num(r.n) + "</td>" + shareCell(r.n, hwTotal, c.out) + "</tr>";
      }), "No nodes heard in this period."));

    var sv = t.services.map(function (r) {
      return '<tr><td class="mono small">' + esc(r.service) + '</td><td class="mono small text-end">' + num(r.req) +
        '</td><td class="mono small text-end">' + (r.fail ? num(r.fail) : "–") + "</td></tr>";
    });
    if (t.traces.total) {
      sv.push('<tr><td class="small">Traceroutes started</td><td class="mono small text-end">' + num(t.traces.total) +
        '</td><td class="mono small text-end" title="No answer or failed">' + (t.traces.timeout + t.traces.failed ? num(t.traces.timeout + t.traces.failed) : "–") + "</td></tr>");
    }
    out.push(tableCard("Services and traceroutes", "Requests to the services of the gateway, and the traceroutes it has started",
      "<th>Service</th><th class='text-end'>Requests</th><th class='text-end'>Failed</th>", sv, "No service requests or traceroutes in this period."));

    if (t.new_nodes.length) {
      out.push(tableCard("New nodes", "Nodes with a name that were heard for the first time in this period, newest first",
        "<th>Node</th><th class='text-end'>First heard</th>",
        t.new_nodes.map(function (r) {
          return "<tr><td>" + nodeLink(r.id, r.name) + '</td><td class="mono small text-end text-nowrap">' + esc(mgFmtTs(r.ts).slice(0, 16)) + "</td></tr>";
        }), "", d.tiles.new_nodes > t.new_nodes.length ? "The newest " + t.new_nodes.length + " of " + d.tiles.new_nodes + "." : ""));
    }
    return out.join("");
  }

  // ---------- drawing ----------
  function infoText(d) {
    var zone = utcMode() ? "times in UTC" : "local time (" + mgUtcOffset() + ")";
    return "Last " + RANGES[d.range] + ", from " + mgFmtTs(d.t0).slice(0, 16) + " · one bar per " + perWhat(d.bucket) +
      "; the last one is still filling · " + zone + " · point at a bar to read it";
  }
  function draw() {
    var d = state.data;
    if (!d) return;
    destroyCharts();
    document.querySelectorAll("#stRange [data-range]").forEach(function (b) {
      b.classList.toggle("active", b.getAttribute("data-range") === state.range);
    });
    document.getElementById("stInfo").textContent = infoText(d);
    document.getElementById("stTiles").innerHTML = tilesHtml(d);
    var c = colors(), ch = d.charts;
    var hops = function (src) { return HOPS.map(function (h) { return { label: h[1], color: c[h[0]], y: src[h[0]] }; }); };
    var sinceNote = d.since > d.t0
      ? "The split by hops is counted since " + mgFmtTs(d.since).slice(0, 16) + "; packets before that are shown as not known." : "";
    var hasChan = ch.chan.cu.some(function (v) { return v != null; }) || ch.chan.air.some(function (v) { return v != null; });
    var cfgs = [
      { id: "nodes", kind: "bars", noTotals: true, title: "Nodes heard", series: hops(ch.nodes).filter(function (s, i) { return i < 4 || sum(s.y); }),
        hint: "How many different nodes were heard in each bar, by the fewest hops their packets needed" },
      { id: "packets", kind: "bars", title: "Packets heard", series: hops(ch.packets), note: sinceNote,
        hint: "All packets heard from other nodes, by the hops each packet travelled" },
      { id: "messages", kind: "bars", title: "Messages",
        series: [{ label: "direct, received", color: c.dm, y: ch.messages.dm }, { label: "channels, received", color: c.bc, y: ch.messages.bc },
                 { label: "sent", color: c.out, y: ch.messages.out }],
        hint: "Text messages received (direct and on channels) and sent by the gateway" },
      { id: "chan", kind: "lines", title: "Channel use", unit: "% · mean per " + perWhat(d.bucket), suffix: " %",
        series: [{ label: "channel utilization", color: c.cu, y: ch.chan.cu }, { label: "air time (TX) of the gateway", color: c.air, y: ch.chan.air }],
        empty: hasChan ? "" : "No values in this period: the gateway's radio reports them with its device telemetry.",
        hint: "How busy the radio channel is, as measured by the gateway's own radio, and the share of time the gateway itself transmits" }
    ];
    document.getElementById("stCharts").innerHTML = cfgs.map(function (cfg) { return chartCard(cfg, d, true); }).join("");
    document.getElementById("stTables").innerHTML = tablesHtml(d);
    cfgs.forEach(function (cfg) { drawChart(cfg, d); });
  }

  function load(force) {
    if (state.loading) return Promise.resolve();
    state.loading = true;
    return fetch("/stats/data.json?range=" + state.range + "&tz=" + tzMinutes(), { cache: "no-store" })
      .then(function (r) { return r.json(); })
      .then(function (d) {
        if (!d || d.error || !d.x) throw new Error((d && d.error) || "no data");
        // a refresh that brings nothing new leaves the page alone
        var key = JSON.stringify([d.range, d.x[0], d.tiles, d.charts, d.tables]);
        if (!force && key === state.key) return;
        state.data = d; state.key = key;
        draw();
      })
      .catch(function () {
        if (!state.data) document.getElementById("stInfo").textContent = "The statistics could not be loaded. They are tried again in a minute.";
      })
      .then(function () { state.loading = false; });
  }

  document.querySelectorAll("#stRange [data-range]").forEach(function (b) {
    b.addEventListener("click", function () {
      state.range = b.getAttribute("data-range");
      try { localStorage.setItem(RANGE_KEY, state.range); } catch (e) {}
      document.querySelectorAll("#stRange [data-range]").forEach(function (x) { x.classList.toggle("active", x === b); });
      load(true);
    });
  });

  if (window.ResizeObserver) {
    new ResizeObserver(function () {
      state.charts.forEach(function (c) {
        var w = Math.max(280, c.el.clientWidth);
        if (Math.abs(w - c.u.width) > 2) c.u.setSize({ width: w, height: c.u.height });
      });
    }).observe(document.getElementById("stCharts"));
  }
  // theme: redraw; time zone: the bars move with the clock, so count again
  new MutationObserver(function () { if (state.data && pane.classList.contains("active")) draw(); })
    .observe(document.documentElement, { attributes: true, attributeFilter: ["data-bs-theme"] });
  window.addEventListener("mg-tz-change", function () { if (state.started) load(true); });

  function tick() {
    if (!pane.classList.contains("active") || document.hidden) return;
    load(false);
  }
  function start() {
    if (state.started) { tick(); return; }
    state.started = true;
    load(true);
    state.timer = setInterval(tick, 60000);
  }
  if (pane.classList.contains("active")) start();
  window.addEventListener("mg-tab-shown", function (ev) { if (ev.detail === "stats") start(); });
})();
