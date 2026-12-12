# What's new in Meshtastic Gateway

Short notes for users of the web page, newest first. Each version is one day of development
(v.DDMMYYYY). The full technical history is in CHANGELOG.md. The newest heading gives the
version shown in the navigation bar.

## v.12122026 — Bigger map, node pages, links on the map, cmd ping and cmd fcast, track history, telemetry graphs

- **Bigger map** — the Map now fills the window down to its bottom edge, and the node list beside it is just as tall (it scrolls). On a 1920 × 1080 screen the map is about 1.7 times bigger than before. A new **full-screen** button under the zoom buttons shows the map alone on the whole screen; *Esc* returns.
- **The map remembers where you were** — it opens at the place and zoom where you left it (in this browser). The new **Home** button under the zoom buttons returns to the gateway's own position. The map buttons are now see-through, so they hide less of the map.
- **Wider pages on big screens** — all pages now use up to 1840 pixels of a wide screen instead of 1440, so tables and graphs get more room. On phones and smaller screens nothing changes.
- **A page for every node** — click a node's name in Active Nodes (or *Details* on the map) for everything about it: details, a **signal history** (RSSI, SNR, hops and packets in 30-minute steps, measured by the gateway for every node), its telemetry graphs, its neighbours, and the latest messages, traceroutes and service requests.
- **Who hears whom** — tick *Links* on the Map to draw lines between nodes that have heard each other, coloured by SNR (green, amber, red). They come from what the gateway hears directly, from traceroutes and from neighbour reports.
- **`cmd ping`** — send it to the gateway and it tells how it heard you: *direct, SNR 6.5 dB, RSSI −95 dBm*, or via how many hops.
- **`cmd fcast Vantaa`** — a three-day weather forecast from the Finnish Meteorological Institute: temperatures, weather, precipitation and wind per day. Plain `cmd fcast` gives the forecast for your own position.
- **System health** — the Status page shows the Pi's CPU temperature, power problems (under-voltage), memory and disk, the gateway's versions and the radio's firmware, region and preset.
- **Safer page** — forms sent from other web sites are now refused, so a page you happen to visit cannot send messages or change settings through the gateway; and a crafted link can no longer run its own script on the Map page.
- **233 bytes per message** — the counter now shows the real limit of one packet (233 bytes, ä and ö count as two) and the send button waits until the text fits. Before, messages of 234–240 bytes failed.
- **Steadier radio link** — the gateway reconnects by itself when the radio stays lost for a minute or nothing is heard for an hour, the Status badge shows the real state, and *Last packet* tells when the radio was last heard. A rare needless reconnect while the node list was being read is fixed.
- **Flood protection for services** — the same command from the same node gets an answer at most once a minute (six answers per node in ten minutes); the rest are logged as *limited* and cost no airtime.
- **Keep messages as long as you like** — the Status page sets how long broadcasts, direct messages and the service log are kept (messages: for good by default).
- **Small fixes** — a failed send is tried again after 15 and 30 seconds instead of at once; a wrong address no longer gives an error page; the Service log filters switch in place, and a switch or *Save* button no longer jumps to the top of the page.
- **Tracks of any day** — the Map has a new *Tracks* panel. *Last* shows the last 15 minutes to 30 days (1 hour by default) and grows live; *Day / time* shows a chosen day and time range from the calendar, for example yesterday 12:00–15:00. Each ticked node gets its own colour, with a hollow circle at the start, a filled one at the end and dots in between that tell when the node was there. The panel shows the positions and kilometres of each track; the list shows how many positions each node has in the chosen time.
- **30 days of positions** — the position history is now kept by time: 30 days by default, adjustable on the Status page (before: the newest 2 000 positions of each node). Positions that were stored twice are cleaned up once.
- **One-click theme** — the theme button now switches with each click: Auto → Light → Dark.
- **Telemetry graphs** — the Debug page has a new *Telemetry* tab. It lists every node that sends telemetry, with its latest battery, voltage and sensor values, and draws line graphs of everything it sends: battery and voltage, channel use, uptime, and temperature, humidity, pressure, light, wind, power channels or air quality when the node has such sensors. Choose 24 h, 7 d, 30 d or 1 y; over long periods the graphs show means with the minimum–maximum range as a band. Point at a graph to read the values, drag across it to zoom in, double-click to zoom out, and download the values as CSV.
- **Graph button in Active Nodes** — opens the telemetry graphs of that node directly.
- **The gateway's own radio** — its packet counts, online nodes and noise floor are graphed too, when the radio reports them.
- **A year of history** — telemetry is kept for 365 days in its own database file (`telemetry.db`); the time can be changed on the Status page, which also shows how much space it takes.
- **Auto-refresh without flicker** — Active Nodes, Outbox, Chat and Broadcast no longer reload the whole page. The gateway is asked in the background and only the list is updated, and only when something has changed, so the page does not blink and keeps its sort order and scroll position. While a menu (such as the traceroute ▾) is open or you are reading a tooltip, the update waits a moment. In Chat and Broadcast you can keep typing while new messages come in, and the list stays at the newest message if you were there.

- **New license** — Meshtastic Gateway is now licensed under the **GNU General Public License v3** (before: MIT), the same license as the Meshtastic Python library it is built on. You may still use, study, change and share it, also commercially; a work based on it must also be shared under the GPLv3 with its source code. *About* shows the copyright and the license, and the README tells how to credit the project.
- **User guide 1.17** — the bigger map, its Home and full-screen buttons and the remembered view, node pages, links on the map, `cmd ping` and `cmd fcast`, system health, the fixes above, map tracks by day and time, position history, the theme button and the telemetry graphs.

## v.16112026 — Traceroute: see the path to any node, on the page and on the map

- **Traceroute from Active Nodes** — the green route button on each row starts a traceroute with one click; the small ▾ next to it lets you choose the hop limit (1–7) for that run. The button remembers the hop limit you used last.
- **Traceroute page** — shows the path in both directions as a chain of nodes, with the SNR on every hop in colour (green good, amber fair, red weak), a countdown while the answer is awaited, and a history of earlier traceroutes. *Repeat* runs the same one again. It can also be opened from Chat, from a node's popup on the Map and from the Status page.
- **Route on the map** — *Show on map* draws the way there in orange and the way back as a dashed purple line, with the relays labelled; nodes without a known position are listed in the corner.
- **`cmd trace`** — send `cmd trace` as a private message to the gateway and it runs a traceroute back to you and replies with the route in both directions, for example `Trace 1 hop: GAX0>HILL(6.5)>GAX4(2.5) | back: GAX4>HILL(3)>GAX0(5.5)`.
- **Gentle on the mesh** — only one traceroute runs at a time and at least 30 seconds apart, as in the Meshtastic apps. Every traceroute is relayed by the nodes on the way, so it is a tool for when you need it.
- **A switch for each service** — the Services page now has a card for each service (METAR, TAF, Solar, WSPR, Traceroute) with its own on/off switch, the command, where the data comes from and how many times it was asked today. *All services* still switches everything off at once, and the reply delay is shared.
- **Switched-off services stay quiet** — a command for a service that is off gets no reply (no airtime used), but the log shows it as *off*, so you can see that someone asked.
- **`cmd help`** — send `cmd help` to the gateway and it replies with the commands of the services that are on, for example `Services: wx ICAO, taf ICAO, cmd solar, cmd wspr, cmd trace.`
- **One log for all services** — the latest 100 requests in a table with the asking node's name, coloured results and a filter per service.
- **Hops of the ACK** — when a direct message gets its **Y**, the Outbox and Chat now show how many hops the acknowledgement travelled back (*Y 2 hops*); pointing at it shows the signal of its last hop. Messages sent before this version, and nodes with old firmware, show just *Y*.
- **Distance in Active Nodes** — a new *Distance* column shows how far each node with a known position is from the gateway. Click a column heading (Last seen, Name, RSSI, SNR, Hops, Distance) to sort the list, click again to reverse it; nodes without a value always come last. The order is remembered, also through the auto-refresh.
- **UTC or local time** — the new *UTC / Local* switch in the top bar (on a phone: *Time* in the ☰ menu) shows every time on every page either in UTC or in the local time of your computer or phone, for example Finnish time. Pointing at a time shows it in the other zone, and the footer tells which one is in use. The choice is remembered in the browser; UTC stays the default.
- **Honest signal values** — RSSI and SNR are measured from the last transmission the gateway heard, so for a node heard over hops they belong to the relay, not to the node. Active Nodes and the Map now show the node's own signal from the last time it was heard *directly* (with a small clock icon, the time on hover), and grey italic values when a node has only been heard via relays. Sorting by RSSI or SNR puts the directly heard nodes first. After the update the direct values are filled in from earlier messages where possible.
- **Theme: Auto, Light or Dark** — the theme button opens a small menu: *Auto* (the default) follows the light or dark setting of your computer or phone and changes with it, *Light* and *Dark* stay fixed. Your choice is remembered.
- **From Active Nodes to the map** — a map button on each row of Active Nodes opens the Map zoomed to that node, with its details open and the node highlighted in the list. It is grey for a node whose position is not known.
- **Popups stay open** — a node's details on the map no longer close by themselves when the map refreshes every few seconds.
- **Sorting on the map** — the node list beside the map can be sorted by last seen, distance, name or hops, with ↑↓ to reverse; it is remembered too.
- **All channels on the Broadcast page** — the Broadcast page now opens with *All channels*: the messages of every channel together, each with a coloured tag that tells its channel (*0 · EdgeFastLow*, *1 · Radio* …). Choosing one channel shows only that channel, as before. When you write from the All view, a list next to the message box chooses the channel to send on.
- **Hops on the Broadcast page** — received broadcasts now show how many hops they travelled (*Hops 2*), like the Inbox and Chat.
- **Y stays Y** — a relay heard passing the message on after the real acknowledgement no longer changes a **Y** back to **S**.
- **User guide 1.9** — new Traceroute section, the new Services page, the hops of the ACK, and `cmd trace` and `cmd help` in the quick reference.

## v.15112026 — A fresh look, WSPR propagation on the mesh, and easy updates on the Pi

- **A fresh, modern look** — all pages have a new top bar with icons, cards, coloured ACK badges (Y / S / … / —) and chat bubbles in Chat and Broadcast. Everything is where it was, and light / dark mode works as before. On a phone the menu folds into ☰.
- **`cmd wspr`** — send `cmd wspr` as a private message to the gateway and it replies with the current WSPR propagation from the OH2GAX WSPR Logger: the level (*Very low* … *Exceptional*, *& DX* when two or more stations beyond 6000 km hear the car), how many stations heard it in the last 60 minutes, and whether that is *ABOVE*, *SAME* or *BELOW* the typical day of the last 7 days at this UTC hour. When nobody has heard the transmitter for an hour the reply says *No propagation*, or *No propagation or TX Fail* at an hour when the band is usually open.
- **What's new, Guides and About** — this window. The ✨ button in the top bar has a red dot until you have read the newest notes; the version is also in the footer. The *Guides* tab has the documents of the gateway as PDF files to open or download.
- **User guide** — a new *Meshtastic Gateway – User guide* (PDF, under *Guides*) explains every page: Meshtastic in a nutshell, the delivery marks Y / S / … / —, the map, the services with `cmd wspr`, maintenance, running on a Raspberry Pi and a quick reference.
- **Reply never turns into a broadcast** — *Reply* on an older Inbox message now always pre-selects that node, even if it hasn't been heard recently. Before, the Send page could fall back to *BROADCAST*.
- **Chat shows the node name again** — the Chat header and the message box show who you are talking to.
- **Services remember the reply delay** — the delay you save is shown on the page and no longer resets to 3 seconds when you change the on/off setting.
- **Faster radio while services reply** — METAR, TAF, Solar and WSPR replies are prepared in the background, so incoming messages and ACKs are no longer held up while a reply is fetched.
- **Inbox and Outbox 200 / 1000** — the 200 and 1000 links now show that many rows.
- **Map tracks in minutes** — the map's *Track min* box sets how many minutes of track to draw, counted from local midnight.
- **Message size counter** — message boxes show how many of the 240 bytes you have used, and auto-refresh waits while you are typing.
- **Compact unread badge** — unread direct messages show as a small red *✉ 2 new* badge, so the top bar always fits on one line.
- **Runs as a service, updates with one command** — on the Raspberry Pi the gateway runs as a systemd service and starts on boot; `./update.sh` fetches the newest version from GitHub, backs up the database and restarts.
