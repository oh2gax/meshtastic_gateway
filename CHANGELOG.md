# Changelog

All notable changes to Meshtastic Gateway are documented here.
Format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/).
User-facing notes are in `doc/whats_new.md` (shown in the What's new window).

---

## [2026-12-14]

### Added
- **Statistics tab** (Debug → Statistics, `/debug?tab=stats`): totals, four graphs and seven top lists for the last
  24 h / 7 d / 30 d / 1 y. `stats_query()` counts everything into bars of 1 h / 6 h / 1 d / 1 week; with local time
  chosen the bars follow the viewer's clock (`tz=` minutes east of UTC, days start at local midnight, weeks on
  Monday). Served by `/stats/data.json?range=&tz=`, cached 20 s (24 h) to 15 min (1 y) per period and zone.
  Page code in `static/stats.js` (stacked uPlot bars, the value under the pointer read from the bar it is in),
  styles `.st-*`. The tab refreshes every minute while it is open and redraws only when something has changed.
  - From existing data: nodes and packets per bar from the signal history (telemetry.db, metrics 202 / 203, summed
    per node and bar in SQL, plus the half hour still in memory); messages, positions, traceroutes, the service
    log; the busiest relays and the direct share from `relays`; hardware from `nodes`; channel use from the
    gateway's own telemetry (metrics 3 / 4).
  - New counters (from `settings.stats_since_ts`, set at the first start of this version):
    `pkt_counts(bucket, kind, n)` in telemetry.db — packets per half hour by type (`p:<PORTNUM>`, `p:ENCRYPTED`) and
    by hops (`h:0`…`h:7`, `h:?`), collected in memory by `stats_note()` and written by `stats_flush()` once a
    minute and at exit; pruned with the telemetry retention. `nodes.first_seen_ts` — when a node was first heard
    (NULL for nodes known before); *New nodes* counts those that have a name.
- `guide_shots.py`: `build_demo_stats()` adds a month of invented statistics data after the other figures are taken;
  new figure `stats.jpg`.

### Fixed
- **Node page on a new installation**: `service_log` was created only when the first service request was logged, so
  `/node/<id>` answered with an error until then. The table is now created with the others.
- **Top bar wider than the screen** at about 1200–1340 px with the unread badge showing (since the version label was
  added): the label is now hidden in that range (`.mg-version` media query instead of `d-lg-inline`).

## [2026-12-13]

### Added
- **Credits in About**: one line per service with its source and link (NOAA; FMI open data, CC BY 4.0; hamqsl.com /
  N0NBH; OH2GAX WSPR Logger), *Map* (OpenStreetMap contributors, ODbL; CARTO) and *Web page* (Bootstrap, Bootstrap
  Icons, Leaflet, uPlot with their licences). The `cmd fcast` reply starts `Fcast <place> (FMI):` (attribution
  required by CC BY 4.0; at the start, so `fit_text()` never cuts it); the Services page shows the licence too.
- **Relays: Heard via / Passes on.** Every received packet (not via MQTT, not our own) is counted in the new
  table `relays(src, relayer, day, n, n1, last_ts, last_snr)` by the node that passed it on: `relayNode` (last
  byte of the relay's node number, firmware 2.6+) matched against the nodes heard directly in the last 3 days
  (`relay_candidates()`, cached 60 s): a node ID when exactly one matches, `?xx` when several or none, `?` when
  hops > 0 but no byte, `=` when heard directly. `relay_note()` also records links (source `relay`): relay →
  gateway with the packet's SNR, and for hops == 1 sender → relay (SNR unknown). Node page: *Heard via*
  (`relays_via()`) and *Passes on* (`relays_for()`), last 30 days; rows older than 60 days are removed hourly.
- **Version in the navigation bar**: `app_version` as small text left of the ✨ button (`#navVersion`,
  `.mg-version`, from 992 px up); clicking it opens What's new like the button and the footer link.

### Changed
- **Active Nodes: smaller rows, lighter refresh.** The rows moved to `templates/_nodes_rows.html` and carry only
  what differs per node: no indentation, `data-seen` / `data-rssi` / `data-snr` / `data-hops` / `data-dist` /
  `data-grp` only when there is a value (name, age, search text and link are read from the cells), tooltips set
  by class in the page script, and the traceroute menu filled in when it opens (emptied again when closed, so
  a row equals a freshly fetched one). 3.8 kB -> 1.75 kB per row. `/nodes?live=1` returns only the count and
  the rows (`templates/nodes_live.html`); the soft refresh in `base.html` fetches `window.mgLiveUrl()` when a
  page defines it. A month of nodes (196 rows): page 789 kB / 34 ms -> 389 kB / 14 ms, refresh 344 kB / 13 ms.
- **Compressed answers.** `_gzip_big_text()` (after_request) sends `text/html`, JSON, plain text and CSV answers
  of 1400 bytes or more with gzip (level 1) when the browser accepts it; files (`static/`, the guide PDF) and
  everything but status 200 are left alone. The month above: page 42 kB, refresh 26 kB, about 2 ms more work;
  `/map/data` 59 -> 14 kB, Traceroute (100 rows) 96 -> 21 kB.
- **README screenshots.** The picture at the top (from September) is replaced and a *Screenshots* section added.
  Both use the guide figures in `doc/src/guide_img/`, so they are renewed with every guide build;
  `Main_Screen_1.png` is no longer used. The pointer to the removed `Meshtastic_Gateway.pdf` now leads to the
  user guide.
- **Headings.** The `window=...` chips are removed from Active Nodes and the Map (the buttons show the window);
  the count chips read *59 nodes* instead of `count=59` / `markers=59`. Send: the note under the node list
  reads *The list has the nodes heard within 2h*.

### Fixed
Code audit of everything added since 2026-12-12 (twelve findings):
- **Signal history lost the running half hour at every stop.** systemd stops the service with SIGTERM, which ended
  Python at once (no `finally`), and the 30-minute accumulators (`_SIG_ACC`) live in memory only. Now: a SIGTERM
  handler leaves through the normal exit; `signal_save_state()` stores the accumulators in the settings table
  (`signal_acc_v1`) and `signal_load_state()` continues them at start (merged with packets already counted;
  a half hour that ended meanwhile is stored as it was; used once, validated).
- **Map: track time dots never showed their tooltip**: the track polyline was SVG, which Leaflet stacks above
  the canvas of the dots (`.leaflet-pane svg` z-index 200, canvas 100), so the line took the pointer. The line
  is now drawn on the same canvas, before the dots.
- **Map: the dot of a shared position** had `interactive: false`, so its tooltip (*N nodes report this same
  point*) never opened. It is interactive now (wide invisible edge), in the circles' pane behind the circles.
- **Services: a reply builder that raised** left the request without reply and without a log entry. The worker
  now logs `fail` with the reason and answers *not available right now*; `fetch_fmi_forecast()` returns an error
  for an answer that is not the expected XML.
- **Map polling**: `refreshMarkersAndList()` runs one refresh at a time (a call during a running one is done right
  after it), survives a failed fetch, and rests while the tab is hidden (catching up on `visibilitychange`); the
  unread and broadcast badge checks rest in a hidden tab too.
- `cmd ping`: inconsistent hop fields gave *via -1 hops*; now *hops unknown*.
- Node IDs typed in capitals (`/send`, `/chat/<id>`, `/traceroute/start`, `/map?focus=`) are put in lower case;
  a traceroute to the gateway's own ID in capitals is refused like in lower case.
- Traceroute: `_finish_traceroute()` only finishes a request that is still `queued` / `sent` (one conditional
  UPDATE), so an answer and its timeout arriving together cannot overwrite each other or send two replies.
- Map: a remembered view with a missing value (`isFinite(null)` is true) stopped the page script;
  `Number.isFinite` now. Link tooltips count *x min ago* by the gateway's clock. The FMI reply cache drops
  expired places and is capped at 200.
- Docs: a hop count of 1 is not always one relay (zero-cost hops between favourite routers); the *1 hop* column
  titles, the guide and the README say so.
- Map: link lines gave no details once a track had been shown: the canvas of the track time dots (overlay pane,
  400) covered the links pane (390) and took the pointer over the whole map. New order: tracks 400, links 410,
  node circles in their own pane 420 (so they stay clickable). Each link also gets an invisible 14 px band that
  carries the tooltip (the visible line thickens while pointed at), so it no longer has to be hit exactly.

## [2026-12-12]

### Added (late afternoon)
- **Traceroute history in pages.** `?n=` 10 / 20 / 50 / 100 per page (default 20, kept in the cookie
  `mg_tr_per_page`; an invalid value falls back to the saved one) and `?page=` (clamped); `tr_list(limit, offset)`,
  `tr_count()`, `page_links()` (first, last, ±2 around the current page, gaps as …). The selected traceroute
  (`id`) is kept in the page links. Before: the last 50 only.
- **Map: nodes at exactly the same point** (same lat/lon to 6 decimals, e.g. positions at reduced precision that
  snap to the same cell centre) are drawn in a column 18 px right of the point, 20 px apart (`findStacks()`,
  `stackPos()`, screen-pixel offsets recomputed on `zoomend`), with thin lines to a dot at the real position
  (`stackLayer`, redrawn only when the groups or the zoom change). Popup, links and tracks keep the real position.
- **Map: short names on the map.** Tick box *Short names on the map* (`#showLabels`, localStorage
  `mg-map-labels`, default off): every marker gets a permanent tooltip (`.node-label`) with the short name (long
  name or ID without one) instead of the hover tooltip; `bindNodeLabel()` rebinds on toggle and on each refresh;
  labels fade with the search.
- **Map: *Clear* resets the Tracks panel.** `clearTracks()` also sets *Last* with the default minutes
  (`TRK_DEFAULT_MIN`, 60), resets the day/time range and empties the node search; the link is shown also with
  nothing ticked whenever the panel is not at its start (`trkAtStart()`). Window, sort, Links and the map view stay.
- **Map: last heard in the node list** (*6 min*, right column under *track*, the track's position count below it)
  and in the popup after *Last seen*. Counted against the gateway's clock: `/map/data` returns `now`. List items
  are a small grid (`.ni-grid`) so the signal line uses the whole width.
- **Active Nodes: *Last heard* column** (*< 1 min*, *15 min*, *2 h 5 min*, *3 d 4 h*). Filled on the page from
  `data-ts` against the gateway's clock (`server_now` → offset to the browser clock), every 30 s and in
  `mgLivePrep.nodes` before a soft-refresh swap, so the server HTML stays the same between refreshes. Sortable
  (`data-age` = −last seen; first click: most recent first).
- **Active Nodes search.** Box in the toolbar (`#nodesSearch`); rows carry `data-q` (long and short name, ID,
  hardware) and are hidden when not all words match. Applied in `mgLivePrep.nodes` after the sort, so the soft
  refresh swaps in rows that are already filtered; `N of M · show all`, no-match row with longer windows, Enter
  opens the first match's node page, Esc clears, `/` focuses. Kept in sessionStorage (`mg-nodes-search`).
- **Earlier / later node IDs of one device.** Firmware 2.8 derives the node number from the public key instead of
  the MAC, so an update makes a new node. `node_id_links()` pairs IDs with the same `macaddr` (not empty or all
  zeros) and the same long or short name (a shared default MAC alone is not enough); the one heard last is
  current. `newer_node_ids()` → `{old: current}`. Node page: notice with a link on the old ID, *Earlier ID* row
  on the new one; Active Nodes and the map list/popup: *old ID* chip (`newer_id` in `/map/data`).
- **Map search.** Search box above the node list (`#mapSearch`): all words must occur in name, short name, ID or
  hardware; the list is filtered (`N of M nodes · show all`), the other markers fade (`applySearchToMarkers()`,
  also after each refresh), Enter zooms to the first match, Esc clears, `/` focuses the box. No match: links to
  longer windows. Kept in sessionStorage (`mg-map-search`).
- **Bigger map.** On screens ≥ 768 px the Map is a flex layout: fixed side column (300 px, 340 px from 1400 px)
  and the map takes the rest. `fitMap()` sets the map height to the window bottom (min 420 px) and the side
  column to the same height, the node list scrolling inside (`.map-nodes`); when the side column cannot fit
  (short window, *Day / time* and the link legend open) the map grows to the column instead. Re-fitted on
  window resize and by a `ResizeObserver` on the Tracks and Refresh cards. Phones keep the stacked layout.
  Full-screen control (Leaflet control under the zoom, Fullscreen API on `#mapBox`, hidden where
  `document.fullscreenEnabled` is false, e.g. iPhone Safari).
- **Map view remembered, Home button.** Centre and zoom saved on `moveend` in localStorage (`mg-map-view`,
  validated, zoom clamped 1–19) and restored on load; without one the map starts at the gateway's own position
  (`node_position(my_id)`, passed as `home`), then the latest node as before. `?focus=` and `?trace=` still move
  the map after load. `/map/data` returns `home` too, so the button works once the position becomes known.
  Home and full screen are one `leaflet-bar` group (`ToolsControl`); Home keeps the zoom if it is 12 or more.
  Map buttons see-through (`rgba` + `backdrop-filter`, solid on hover), with dark-mode colours.
- **Wider pages.** `.container-xl` grows to 1840 px (before 1440) from 1400 px up, with 1.25 rem side padding;
  `base.html` has a `main_class` block for pages that need another container.

### Added (afternoon)
- **Node page** `/node/<id>` (`templates/node.html`): details, actions, signal + telemetry graphs (telemetry.js
  "single node" mode, `data-single="1"`, signal groups first), neighbours (`links_list`), recent DMs and
  broadcasts, traceroutes, service requests. Linked from Active Nodes names, map popups (*Details*) and Chat.
- **Signal history**: `signal_note()` collects per node and 30-minute bucket the mean RSSI/SNR of directly heard
  packets, the fewest hops and the packet count; `signal_flush_old()` (gateway loop, once a minute) stores them
  in telemetry.db as metrics 200-203 (section `_signal` / "Signal"). `telemetry_node_nums()` and the Telemetry tab
  list ignore signal-only nodes.
- **Links** table `links(a, b, source, snr, ts)` ("b heard a"): `direct` (gateway hears a node at 0 hops, at most
  once a minute per node), `trace` (consecutive known hops of finished traceroutes; one-time backfill
  `links_backfill_v1`), `neighbor` (`NEIGHBORINFO_APP`). `/map/links?window=` merges both directions per pair;
  Map checkbox *Links: who hears whom* (`mg-map-links`), own pane under the markers, SNR colours, solid = both
  ways, dashed = one way, tooltips with SNR, source and age.
- **`cmd ping`** (`ping_reply()`): direct with SNR/RSSI, or via N hops with the last hop's values.
- **`cmd fcast [place]`**: FMI open data, stored query `fmi::forecast::edited::weather::scandinavia::point::simple`
  (`place=` or `latlon=` of the asking node / the gateway), hourly Temperature, WindSpeedMS, WindDirection,
  Precipitation1h, WeatherSymbol3; `summarize_fmi()` makes three days in Europe/Helsinki time (from tomorrow
  after 18:00): min..max temperature, the most significant daytime weather (precipitation lasting ≥ 2 h beats
  cloud cover), precipitation sum, strongest wind with compass direction; 30-minute cache per place; `fit_text()`.
  Place names keep their spelling (`match_service_command`).
- **System card** on Status: `system_info()` (Pi model, OS, CPU temperature, `vcgencmd get_throttled` flags,
  load, memory, disk, uptime, gateway RSS and running time, DB sizes, Python/meshtastic/Flask versions) and
  `radio_info()` (firmware, hw model, region, preset, role, hop limit, reboot count via `MessageToDict`).

### Security
- **CSRF:** `before_request` hook `_same_origin_posts_only()` refuses POSTs whose `Origin` (or, without it,
  `Referer`) host is not the request's `Host` / `X-Forwarded-Host` / `ALLOWED_ORIGINS` (new `local_config`
  option); `Origin: null` without a Referer is refused; requests with neither header (curl) pass.
  Verified with a page served from another address: 403 now, setting changed before.
- **Reflected XSS on the Map:** `?window=` was written into JS template literals unchecked
  (`/map?focus=!00000000&window=${…}` ran script). `normalize_window()` limits it to 2h/6h/1d/1w/1m in all
  routes, and the template uses `MAP_WINDOW = {{ window|tojson }}` with `encodeURIComponent`.

### Fixed
- Map: the details box of a node blinked at every refresh (2–10 s): all markers were removed and added again,
  which closed the popup before it was reopened. Markers are now updated in place (removed only when the node
  leaves the list, added only when new), the popup text is replaced only when it changed (`setPopupContent`),
  and tooltips/labels are rebound only when their text or the *Short names* box changed.
- Map list in *Last* mode left out nodes with a track in the chosen time when they had not been heard within the
  map window (e.g. a tracker quiet for 2 h with *Last 6 hours*); `/map/data` now always adds the nodes with
  track points in the period (`in_window: false`, shown as *older*), not only with `period=1`.
- Positions from a node whose clock runs ahead: a fix time more than an hour after the receive time now gets the
  receive time (before: the point was dropped, or stored with the future time before the earlier fix), and
  `upsert_node()` no longer stores a future `last_pos_ts`. `positions_prune()` removes rows more than an hour
  (before: a day) ahead and repairs future `nodes.last_pos_ts`.
- Pages jumped to the top after a filter or a form: the Service log filters now swap only the log card
  (`fetch` + `DOMParser`, `history.replaceState`, form actions updated), and `base.html` remembers the scroll
  position when a POST form is sent (also via `form.submit()` from the switches) and restores it when the page
  comes back to the same path within 15 s.
- Message length: the library refuses texts over `DATA_PAYLOAD_LEN` = 233 bytes, the UI allowed 240.
  `MAX_TEXT_BYTES = 233`; counter and `maxlength` use it and disable the form's submit buttons when over;
  `/send`, `/chat/<id>/send`, `/broadcast/send` refuse with `?err=too_long` (notice in `base.html` from
  `mg_notices`); the Outbox worker fails over-long rows at once; service replies pass `fit_text()`.
- `seed_nodes_from_iface` / `refresh_nodes_from_iface` iterated the library's live `iface.nodes` dict; a node
  added by the receive thread meanwhile raised `RuntimeError` and tore down the connection. Now a `list()` copy.
- Connection state: `Gateway.is_connected()` uses the library's `isConnected`; subscribes to
  `meshtastic.connection.lost/established`; watchdog `connection_problem()` reconnects after
  `CONNECTION_LOST_GRACE_SEC` (60 s) down or `CONNECTION_SILENCE_SEC` (1 h) without packets. Status badge uses
  the real state and shows *Last packet* (`last_rx_ts`).
- `/chat/<id>?limit=abc` gave a 500; `/send` and chat accepted any destination (now `!xxxxxxxx` only,
  `?err=bad_target`).
- Outbox retries waited only the 1 s loop pause; new column `next_try_ts` (migration), retries after 15 s and 30 s.

### Added
- Service flood protection: `service_rate_ok()` — the same service from the same node at most once per
  `SERVICE_COOLDOWN_SEC` (60 s), at most `SERVICE_NODE_MAX` (6) answers per node per 10 min; over the limit no
  reply, logged as `limited` (grey badge on the Services page).
- Retention for messages and logs: settings `bc_retention_days`, `dm_retention_days` (default 0 = keep) and
  `log_retention_days` (default 365) on the Status page (*Messages and logs* card, `/status/messages`);
  `messages_prune()` in the hourly retention loop (broadcasts by `BROADCAST_SQL`, DMs, their Outbox rows except
  queued ones, `service_log`, finished traceroutes).
- **Map tracks by day and time.** *Tracks* panel on the Map: *Last* (15 min … 30 d, default 60 min, live) or
  *Day / time* (date + from/to time in the zone of the UTC/Local switch; end before start = over midnight).
  `/map/tracks?ids=…&minutes=N` or `&from=&to=` (epoch; `n=` still accepted) returns per node
  `{pts: [[lat, lon, ts]], n, km, first_ts, last_ts}` (`get_track()`, thinned to `TRACK_MAX_POINTS` = 20000).
  `/map/data` takes the same period and adds `track_pts` and `in_window` per node; with `period=1` nodes with a
  track in the period are listed even outside the window (`list_nodes_with_position(…, extra_ids)`).
  `track_counts()` counts per node with the (node_id, ts) index. Front end: per-node colours, start/end
  markers, time tooltips on the points (canvas renderer, up to 600 per track), summary with positions and km,
  zoom to tracks, tick all with a track; mode/minutes in localStorage (`mg-map-track`), period and ticked nodes
  in sessionStorage. Past periods are fetched once, live ones at most every 15 s and redrawn only on change.
- **Position history by time.** `positions` kept for `position_retention_days` (default 30, 1–3650, Status
  page *Position history* card with rows, size (dbstat), oldest, projected size); `positions_prune()` per node.
  One `_retention_loop()` thread now prunes positions and telemetry every hour (first run 10 min after start).
- **Telemetry graphs** (Debug → *Telemetry* tab). `TELEMETRY_APP` packets are parsed in `on_any_packet`
  (`telemetry_extract`): device, environment, power, air quality, local stats, health and host metrics, by a
  fixed metric registry (`_TM_DEF`, ids stored in the database: append only). Stored in a separate SQLite file
  `telemetry.db` (`TELEMETRY_DB_PATH`, default next to `DB_PATH`, overridable in `local_config.py`):
  `samples(node_num, metric, ts, value)` WITHOUT ROWID with PK (node_num, metric, ts) — one graph is one
  primary-key range — and `series(node_num, metric, first_ts, last_ts, last_value, n)` for the node list.
  Time = gateway receive time; duplicates of the same packet id within 10 min are ignored.
- `/telemetry/nodes.json`, `/telemetry/data.json?node=&range=24h|7d|30d|1y` or `&from=&to=` (zoom),
  `/telemetry/csv`. Up to `TELEMETRY_RAW_MAX_POINTS` (1500) rows per graph raw values; above that
  mean/min/max per bucket (5 min … 7 d, about 800 points). Groups combine related metrics; gaps longer than
  3× the typical interval break the line. Measured: a year of 30-min data for 16 nodes ≈ 42 MB, a 1-year
  query ≈ 75 ms (desktop).
- `static/telemetry.js` with uPlot 1.6.32 (CDN, loaded only on the Debug page): synced cursor and value
  readout, drag to zoom all graphs (refetches finer data), double-click / *Reset zoom*, min–max band,
  flat lines get a narrow scale, UTC/Local and theme aware, refresh every 60 s while the tab is open.
- Retention: setting `telemetry_retention_days` (default 365, 7–3650) on the Status page (*Telemetry
  storage* card with file size, values, oldest value, growth per year); `telemetry_prune()` per series every
  hour and right after a change.
- Active Nodes: graph button per row (`/debug?tab=telemetry&node=…`), grey without telemetry.
- Debug page split into *Packets* / *Telemetry* tabs (`?tab=telemetry`); packet polling pauses on the other tab.
- `update.sh` does not back up `telemetry.db`; `.gitignore` lists it.

### Changed
- `insert_position()` no longer keeps "the newest 2000 per node"; it skips a row with the same node and time
  (the node DB seeding stored the same fix again on every reconnect: one-time cleanup `positions_dedup_v1`
  removed 11 % of the rows in a test database) and times more than 1 h in the future. A packet's fix time
  more than 7 days from the receive time is replaced by the receive time. The old "limited to today (local)"
  rule for tracks is gone.
- Theme: the Auto/Light/Dark dropdown is now one button that cycles Auto → Light → Dark.
- **Soft auto-refresh** — the `Off / 10s / 30s / 60s` refresh no longer calls `location.reload()`. `base.html`
  fetches the page in the background (`fetch(location.href)`, `DOMParser`) and swaps only the elements marked
  `data-mg-live="name"` (Active Nodes: `count` chip and `nodes` tbody; Outbox: `outbox` tbody; Chat: `chat`
  thread; Broadcast: `queued` alert and `broadcast` thread). A part is swapped only when the server's HTML
  changed and differs from the screen after preparation: times are formatted first (`window.mgTzDecorate(root)`,
  split out of the UTC/Local script) and the page's own hook runs (`window.mgLivePrep[name]`, Active Nodes
  sorts the fresh rows in the remembered order). The swap waits while a dropdown in the part is open, an
  input in it has focus, or the pointer rests on an element with a tooltip (moved within 20 s), at most 60 s.
  Scrolling lists keep their place, or stay at the bottom if they were there. Hidden tabs are not refreshed
  and catch up when shown. Errors or a redirect keep the page; a missing part (page changed shape) does a full
  reload, as does a page without live parts. Event `mg-live-update` is sent after a swap. No server changes.
- License changed from MIT to the **GNU General Public License v3.0** (`LICENSE`), matching the GPLv3
  Meshtastic Python library the gateway uses.
- README: copyright notice, the licenses of the libraries used, and a new section *Credit and commercial use*
  (how to credit the project when building on it, and the GPLv3 obligations in short); new `CITATION.cff`
  (GitHub "Cite this repository").
- About window: a *License* row with the copyright and GNU GPL v3 (was "MIT License").
- User guide 1.15: node page, links, cmd ping, cmd fcast, System card; 233-byte limit, connection watchdog and *Last packet*, flood protection, *Messages and logs*, security note; map tracks by day / time, position history, theme button; new *Telemetry graphs* section; auto-refresh and license note updated.

---

## [2026-11-16]

### Added
- **Traceroute** — `traceroutes` table (created on start-up, old databases keep working); requests are
  queued and sent from the gateway loop with `sendData(RouteDiscovery, portNum=TRACEROUTE_APP,
  wantResponse=True, onResponse=…, hopLimit=1..7)` (the library's own `sendTraceRoute` blocks and prints,
  so it is not used). Answers are matched by `requestId` via `onResponse`, with `on_any_packet` as a
  backup; relay ACKs are ignored, routing errors (`NO_RESPONSE`, …) end the request as failed, no answer
  within 30 s + 15 s × hop limit as timeout. `parse_route_discovery()` reads `decoded.traceroute` or the raw
  payload; `0xFFFFFFFF` = unknown relay, SNR `-128` = unknown, SNR in quarter-dB.
- One traceroute at a time, at least `TRACEROUTE_MIN_INTERVAL_SEC` (30 s) between sends.
- `/traceroute` (start form, result chain, history), `POST /traceroute/start`, `/traceroute/<id>.json`;
  Active Nodes one-click button + hop-limit dropdown (last used limit stored as setting
  `traceroute_hop_limit`); links from Chat, Map popup and Status.
- Map overlay `/map?trace=<id>`: towards (solid orange) and back (dashed purple), labelled relays, legend
  with the chains and nodes without a position.
- **`cmd trace`** service: traceroute back to the sender (hop limit = hops of the request + 1, at least 3);
  the reply is queued to the service worker when the answer arrives or the request times out; "busy"
  reply when one is already running. Ready-made replies go through `_queue_service_reply()`.
- **Per-service switches** — registry `SERVICES` (name, label, icon, command, example, description, source,
  help) renders the Services page; switch per service in setting `svc_<name>_enabled` (missing = on, so
  updating changes nothing); a service answers when the master switch (`metar_enabled`, kept) and its own
  switch are on. `POST /services/toggle` (`name` = service or `_master`); `POST /services` now saves only
  the fields it gets (delay).
- A command for a switched-off service is not answered and is logged with status `off`.
- **`cmd help`** — always answers with the commands of the services that are on (`help_text()`), or
  "Gateway services are off at the moment."; logged as service `help`.
- Services page: one card per service (switch, command, description, source, requests today, last
  request), shared settings card, shared log table (latest 100, node names, status badges, `?log=<name>`
  filter).
- **ACK hops** — outbox columns `ack_hops`, `ack_rssi`, `ack_snr` (added on start-up); `_handle_ack_packet`
  stores `hopStart - hopLimit`, `rxRssi` and `rxSnr` of the routing packet when it is an end-to-end ACK
  (`acked`). Outbox and Chat show `Y n hops` with the signal in the tooltip.
- `update_outbox_ack_by_packet` never downgrades `acked` (a late implicit ACK from a relay used to turn
  Y back into S).
- Broadcast page shows the hops of received broadcasts (`hop_start - hop_limit`, as in Inbox and Chat).
- **Broadcast "All channels"** — `/broadcast?channel=all` (the default) lists every channel; each message
  gets a channel tag (current channel map label, falling back to the stored `channel_name`, colour by
  index). Sending from the All view uses a channel picker; `back` keeps the view after sending.
- **Active Nodes distance** — `distance_km` from the gateway's own last position (haversine, as on the
  map); new Distance column. Client-side sorting on Last seen, Name, RSSI, SNR, Hops and Distance
  (`th.sortable`, `data-*` values on the rows, empty values last, state in `localStorage['mg-nodes-sort']`).
- **Map list sorting** — Sort selector (last seen / distance / name / hops) and direction button,
  applied on every 5-second refresh, state in `localStorage['mg-map-sort']`.
- **Show on map from Active Nodes** — map button per row (`/map?focus=<id>&window=<window>`, disabled when
  no position); the map zooms to the node, opens its popup and highlights it in the list (`focusNode`, once
  per page load); a note when the node has no position in the window. `focus` must match `![0-9a-f]{8}`.
- **Map popups survive the refresh** — the open popup is reopened after the 5-second marker redraw
  (clearing the marker layer used to close it).
- **UTC / local time switch** — timestamps are rendered as `<time class="mg-ts" data-ts=epoch>` (macro
  `ui.ts`) with the UTC text as fallback; `base.html` converts them to the browser's local time when
  `localStorage['mg-tz'] == 'local'` (default UTC), puts the other zone in the tooltip and updates the footer.
  `mgFmtTs()` / `mgTzMode()` are defined in `<head>` for page scripts; the Map (popups) and Debug (now
  built from `/debug/data` `entries`) redraw on the `mg-tz-change` event. Epoch values added where they
  were missing (queued broadcasts, map `pos_ts`, service log `ts`, service `last_ts`, traceroute
  `created_ts`). Switch in the top bar from 1200 px, in the ☰ menu below; navbar tightened at 1200–1440 px.
- **Theme Auto / Light / Dark** — theme button is a dropdown; `localStorage['mg-theme']` = `light` |
  `dark`, missing = Auto (default), which follows `prefers-color-scheme` and its `change` event live.
  `mgThemeChoice()` / `mgApplyTheme()` in `<head>`; a value saved by the old toggle is kept.
- **Direct signal per node** — nodes columns `direct_rssi`, `direct_snr`, `direct_ts` (added on start-up,
  filled once from directly received messages and from nodes whose last packet had 0 hops), updated by
  `update_node_direct_signal()` for every packet with `hopStart - hopLimit == 0`. Active Nodes and the Map
  show the last direct values for nodes now heard via relays (clock icon, time in the tooltip, follows the
  UTC/local switch), grey italic last-hop values for nodes only heard via relays (macro `ui.sig_cell`,
  `sigInfo()` on the map). RSSI/SNR sorting groups the direct values first (`data-*-grp`).
- User guide 1.9 with Traceroute, the new Services page, the ACK hops and broadcast hops; demo data and screenshots.

## [2026-11-15]

### Added
- **`cmd wspr` service** — reads WSPR Logger's public JSON API (`/api/latest`, `/api/typical_day?days=7`;
  base URL `WSPR_API_BASE`, overridable in `local_config.py`, window `WSPR_TYPICAL_DAYS`). Reply: level
  on the WSPR Logger scale (`wspr_condition`, `& DX` with `dx6 >= 2`), `prop.live_n` reporters in 60 min,
  and ABOVE (> p75) / BELOW (< p25) / SAME against the typical-day profile at the current UTC hour, with
  WSPR Logger's small-number rule (difference < max(2, sqrt(median)) = SAME). No spot within 60 min →
  "No propagation" / "No propagation or TX Fail" (`tx_suspect` or `busy_now`); `wspr_down` →
  "wspr.live unreachable"; `warming` and `tx_suspect` are passed through. `build_wspr_reply()` is pure
  (testable without network).
- **What's new window** — `doc/whats_new.md` (WSPR Logger format), `/api/whatsnew`, ✨ button with the
  version badge (`v.DDMMYYYY` of the newest heading) and an unseen dot (`localStorage['mg-seen-version']`);
  What's new / Guides / About tabs.
- **Guides** — `/api/guides` and `/doc/<name>` (plain `*.pdf` names in `doc/` only), titles and
  descriptions from `doc/guides.json`; same logic as WSPR Logger's `core/guides.py`.
- **User guide** — `doc/Meshtastic_Gateway_User_Guide.pdf` (15 pages), LaTeX source
  `doc/src/user_guide.tex` in the WSPR Logger guide style. Screenshots in `doc/src/guide_img/` are made by
  `doc/src/guide_shots.py` from an invented demo database (never the real one) with a Natural Earth
  coastline instead of map tiles.
- **`update.sh`** — fetch, stop service, back up DB + `api_keys.py` + `local_config.py` to
  `~/meshtastic_backups/` (keep 5), `git reset --hard origin/main`, restore DB, pip install when
  `requirements.txt` changed (or `--deps`), `ast` check with automatic rollback, start, show log.
  Refuses to overwrite local edits to tracked files unless `--force`; sets `core.fileMode false`.
- **`meshtastic-gateway.service`** (systemd, user `oh2gax`), `requirements.txt`,
  `local_config.py.example` (HOST / WEB_HOST / WEB_PORT / DB_PATH / WSPR_API_BASE overrides).

### Changed
- **UI refresh** — Bootstrap Icons, sticky navbar with active page, cards, table headers, `_macros.html`
  (`ack_badge`, `seg`, `refresh_select`); refresh dropdowns handled once in `base.html` (same
  `localStorage` keys); auto-refresh skips while a text field has content; byte counters on message boxes.
- **Service commands** run on a `service-worker` thread fed by `Gateway.svc_queue` instead of inside the
  pubsub receive callback (HTTP fetch + reply delay no longer block packet reception). Commands are a
  table (`SERVICE_COMMANDS`) + `SERVICE_REPLY_BUILDERS`; `SERVICE_COMMAND_PATTERNS` is derived.
- `on_text` and the text branch of `on_any_packet` share `_handle_text_packet()`.
- Map track length is minutes from **local** midnight (was UTC midnight).
- `POSITION_KEEP_PER_NODE` 5000 → 2000 (the value `insert_position` actually allowed).
- Database files are no longer tracked in git (`.gitignore`).
- Unread-DM badge is compact (`✉ N new`); navbar collapses below 1200 px and hides its icons below
  1600 px, so it never overflows.

### Fixed
- **Reply could be sent as a broadcast** — `/send?to_id=` for a node outside the active window left the
  dropdown on BROADCAST; the target is now always added and selected.
- **Chat header / label empty** — template used `title_name`, route passes `title`.
- **Services delay reset to 3 s** — input was hard-coded `value="3"`; now shows the saved value (max 60).
- **Inbox / Outbox 200 and 1000 links** fell back to 50 (route accepted only 50/100/500).
- **Map XSS** — node names (set by anyone on the mesh) were inserted unescaped into the map list,
  popups and tooltips.
- Status page "remove node" redirect now URL-encodes its message.
