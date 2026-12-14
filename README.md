# meshtastic_gateway

Web-based Meshtastic messaging, mapping & debugging application.

<p align="left">
  <img src="doc/src/guide_img/map.jpg" alt="Meshtastic Gateway: the Map page with nodes, a track and a node's details" width="820">
</p>


# Meshtastic WiFi Gateway + Web UI (Flask + SQLite)

This project runs on a Raspberry Pi (or any Linux host) and connects to a Meshtastic node over WiFi (TCP) using the Meshtastic Python library. It has been developed and tested with **Heltec V3 and Heltec V4** devices; other Meshtastic-supported hardware may work but hasn't been verified. It stores messages and node information in SQLite, and provides a lightweight Flask web UI for viewing and sending messages, monitoring active nodes, viewing positions on a map, and inspecting raw packets.

It also includes a small set of opt-in **Services** that can reply automatically to direct messages — for example, replying with the latest METAR or TAF when a node sends a private message like `wx EFHK` / `taf EFHK`, or with a compact solar-propagation summary on `cmd solar`.


## Screenshots

<table>
  <tr>
    <td width="50%" valign="top"><a href="doc/src/guide_img/nodes.jpg"><img src="doc/src/guide_img/nodes.jpg" alt="Active Nodes: who has been heard, signal, hops and distance"></a><br><sub>Active Nodes: who has been heard, signal, hops and distance</sub></td>
    <td width="50%" valign="top"><a href="doc/src/guide_img/node.jpg"><img src="doc/src/guide_img/node.jpg" alt="A node's page: details, signal history and telemetry"></a><br><sub>A node's page: details, signal history and telemetry</sub></td>
  </tr>
  <tr>
    <td width="50%" valign="top"><a href="doc/src/guide_img/map_links.jpg"><img src="doc/src/guide_img/map_links.jpg" alt="Map with links: who hears whom, coloured by SNR"></a><br><sub>Map with links: who hears whom, coloured by SNR</sub></td>
    <td width="50%" valign="top"><a href="doc/src/guide_img/traceroute.jpg"><img src="doc/src/guide_img/traceroute.jpg" alt="Traceroute: the path in both directions, with history"></a><br><sub>Traceroute: the path in both directions, with history</sub></td>
  </tr>
  <tr>
    <td width="50%" valign="top"><a href="doc/src/guide_img/dark_chat.jpg"><img src="doc/src/guide_img/dark_chat.jpg" alt="Chat with one node, dark theme"></a><br><sub>Chat with one node, dark theme</sub></td>
    <td width="50%" valign="top"><a href="doc/src/guide_img/inbox.jpg"><img src="doc/src/guide_img/inbox.jpg" alt="Inbox with unread messages"></a><br><sub>Inbox with unread messages</sub></td>
  </tr>
</table>

The pictures are the figures of the [user guide](doc/Meshtastic_Gateway_User_Guide.pdf). They are made from an invented demo database and renewed whenever the guide is rebuilt, so they follow the program.


## What it does

### Gateway (WiFi/TCP)

Connects to a Meshtastic device via TCP (WiFi) and subscribes to incoming packets, processing:

- Direct messages
- Broadcast messages on any configured channel (multi-channel)
- Node / user updates (long & short names, hardware model, etc.)
- Positions (for the map and per-node track lines)
- Routing / ACK packets (used to confirm delivery of outgoing direct messages)
- Traffic debug stream
- Message services (METAR, TAF, Solar)

### SQLite database

Stores:

- Inbox / Outbox (direct messages, with unread state)
- Broadcast chat (separate from Inbox/Outbox, per channel)
- Nodes (latest known info, RSSI/SNR, last position)
- Positions (history for the map's track lines, kept 30 days by default — adjustable on the Status page)
- Service log (recent METAR / TAF / Solar queries, status, replies)

The database uses WAL mode, so you will see three files:

```
meshtastic_messages.db
meshtastic_messages.db-wal
meshtastic_messages.db-shm
```

The `-wal` and `-shm` files are normal and required while the database is in WAL mode.

The gateway performs lightweight schema migrations automatically on startup, so upgrading between versions of the script generally does not require touching the database.


## Web UI pages

- **Inbox** — received direct messages on a single compact line per row (name + id + per-message *Hops* + *Chat* / *Reply* links), with unread highlighting and per-message *Mark read* / *Delete* buttons (see *New message notifications* below).
- **Outbox** — sent direct messages on a single compact line per row, with an *Ack* column per outgoing message (`Y` / `S` / `…` / `—`) and optional auto-refresh (default 10 s). Next to a `Y` the number of hops the acknowledgement travelled back is shown (`Y 2 hops`), with the signal of its last hop on hover.
- **Active Nodes** — list of heard nodes with selectable time windows, including a *Pos* indicator (`Y` if a position is known, otherwise `—`) and a *Hops* column showing how many hops away each node is (`0` = direct neighbor, `—` = unknown). A *Distance* column shows how far each node with a known position is from the gateway. Click a column heading (Last seen, Name, RSSI, SNR, Hops, Distance) to sort, click again to reverse; the order is remembered. A node's name opens its **node page** (see *Node page* below). The map button on a row opens the Map zoomed to that node, and the graph button its telemetry graphs (Debug → Telemetry). The number of nodes is shown next to the title (*59 nodes*). Optional auto-refresh (`Off` / `10s` / `30s` / `60s`).
- **Broadcast** — chat-style view of broadcast traffic. It opens with *All channels*: every channel's messages together, each tagged with its channel (`0 · EdgeFastLow`, `1 · Radio` …). The channel selector at the top shows one channel only. You can broadcast from the same page: to the selected channel, or — in the All view — to the channel chosen next to the message box. The navbar's *Broadcast* button turns red whenever a new broadcast has arrived since you last opened the page (across any channel), and reverts to its normal style on the next visit. Received broadcasts show their hops, RSSI and SNR. Optional auto-refresh (`Off` / `10s` / `30s` / `60s`). Broadcast traffic is kept separate from Inbox/Outbox.
- **Chat** — per-node DM thread with newest at the bottom and auto-scroll on open. Includes a node picker dropdown, optional auto-refresh, ACK status on outgoing rows, *Hops* annotation on incoming rows, and auto-marks DMs from the open conversation as read. Reachable from the navbar or from any *Chat* link in Inbox / Outbox / Active Nodes.
- **Map** — last known positions of all heard nodes. Filled circles show node location (green = recent, blue = older); hovering a circle shows a small tooltip with the node's short name, and clicking opens a popup with full details (RSSI, SNR, hop count, last seen, lat/lon). The side list also shows hop count and distance per node, and can be sorted by last seen, distance, name or hops. Optional per-node track lines, either for the last 15 min … 30 days (default 1 hour, live) or for a chosen day and time range, and optional **links** between nodes that hear each other (see *Map* below). The map automatically uses light or dark tiles depending on the theme setting. The dark tiles are CARTO basemaps, which require a free CARTO API key (see *Configure the gateway* below) — without one the tiles still load but show a "API key required" watermark.
- **Traceroute** — the path to a node and back, hop by hop with the SNR of each hop, started with one click from *Active Nodes* (▾ for the hop limit 1–7), from *Chat*, the map popup or the Traceroute page itself. Results are kept in a history (in pages of 10 / 20 / 50 / 100, the choice remembered) and can be drawn on the map (*Show on map*). One traceroute runs at a time, at least 30 s apart.
- **Debug** — three tabs: *Packets*, a terminal-style view of raw JSON packets with pause/copy/filter controls; *Telemetry*, line graphs of the battery, sensor and radio values the nodes send (see *Telemetry graphs* below); and *Statistics*, what the gateway has heard over a day, a week, a month or a year (see *Statistics* below).
- **Status** — best-effort live node info from the interface plus the gateway's own connection state, and a *Maintenance* card with controls to remove "unknown" nodes (no name received) on demand and to remove a specific node chosen from a dropdown.
- **Services** — enable/disable the combined METAR / TAF / Solar service, configure the reply delay, and see the latest service-traffic log.
- **Send** — compose a direct message or a broadcast. When opened via a *Reply* link the reply target is always pre-selected, even if that node hasn't been heard recently.

There is also a global **Theme** menu in the navbar (Auto / Light / Dark; Auto follows the device and is the default), a **UTC / Local** time switch, a **New message** indicator that shows in the top right when there are unread direct messages, and a **✨ What's new** button that opens short notes about each version (from `doc/whats_new.md`) and an About tab. A red dot on the button means there are notes you haven't opened yet; the version (`v.DDMMYYYY`) is also shown in the footer. The technical history is in `CHANGELOG.md`.

The optional **auto-refresh** (`Off` / `10s` / `30s` / `60s`) on Active Nodes, Outbox, Chat and Broadcast is a *soft* refresh: the page is fetched in the background and only its lists are updated, and only when something has changed, so the page does not blink and keeps its sort order, scroll position and anything you are typing. The update waits while a menu is open or you are reading a tooltip. Active Nodes, which can have hundreds of rows, fetches only its rows and the count (`/nodes?live=1`). Pages and data are sent compressed (gzip) when the browser accepts it, so a refresh of a month of nodes is about 26 kB.

All timestamps are stored in **UTC** and shown in UTC by default. The **UTC / Local** switch in the top bar (on a phone: *Time* in the ☰ menu) shows them in the local time of the computer or phone you are viewing on instead; pointing at a time shows it in the other zone, and the footer tells which one is in use. The choice is remembered per browser.

See the [user guide](doc/Meshtastic_Gateway_User_Guide.pdf) for every page explained with screenshots.


## Documentation

- **User guide** — [`doc/Meshtastic_Gateway_User_Guide.pdf`](doc/Meshtastic_Gateway_User_Guide.pdf): every page explained with screenshots, the delivery marks, the services, running on a Raspberry Pi and a quick reference. It is also listed in the web UI under ✨ → *Guides*.
- **What's new** — [`doc/whats_new.md`](doc/whats_new.md), short notes per version (shown in the web UI under ✨).
- **Changelog** — [`CHANGELOG.md`](CHANGELOG.md), the technical history.

To rebuild the guide: `python3 doc/src/guide_shots.py` (needs `pip install playwright` and `playwright install chromium`; makes the screenshots from an invented demo database), then `cd doc/src && pdflatex user_guide.tex` three times, and copy `user_guide.pdf` to `doc/Meshtastic_Gateway_User_Guide.pdf`. PDFs placed in `doc/` appear under *Guides*; `doc/guides.json` gives their titles and descriptions.


## Requirements

- Raspberry Pi OS (or Debian / Ubuntu)
- Python 3.9+ recommended (3.11 has been tested)
- A Meshtastic device with WiFi enabled and reachable on your LAN


## Meshtastic device setup (WiFi)

On the Meshtastic device:

- Enable WiFi and connect it to your LAN (DHCP is fine).
- Confirm you can reach it from the Pi (`ping <device-ip>`).
- The Meshtastic Python library connects using the device's TCP "API" interface over WiFi.


## Installation (Raspberry Pi 3 / 4)

The examples below use the user `oh2gax` and install into `/home/oh2gax/meshtastic_gateway`. Replace the user name if yours is different.

A Raspberry Pi 3 is plenty: the gateway uses well under 100 MB of RAM. Raspberry Pi OS Lite (Bookworm, 64-bit) is recommended. Installing the Python packages the first time takes a few minutes on a Pi 3.

### 1) System packages and time zone

```
sudo apt update
sudo apt install -y git python3 python3-venv python3-pip
sudo timedatectl set-timezone Europe/Helsinki
```

The UI shows times in UTC by default (a *UTC / Local* switch shows them in the viewer's local time instead); the Pi's time zone only affects its own log.

### 2) Clone the repo

```
cd ~
git clone https://github.com/oh2gax/meshtastic_gateway.git
cd meshtastic_gateway
```

### 3) Create virtual environment + install dependencies

```
python3 -m venv venv
venv/bin/pip install --upgrade pip
venv/bin/pip install -r requirements.txt
```

(`requirements.txt` contains `meshtastic`, `flask` and `pypubsub`.)

### 4) Configure the gateway

Per-machine settings live in `local_config.py`, which is gitignored, so updates from GitHub never overwrite them:

```
cp local_config.py.example local_config.py
nano local_config.py
```

Set at least the IP address of your Meshtastic radio:

```
HOST = "192.168.1.197"
```

Optional settings in the same file: `WEB_HOST` (`"0.0.0.0"` = reachable from the LAN, `"127.0.0.1"` = local only), `WEB_PORT` (default `8000`) and `DB_PATH` (default `./meshtastic_messages.db`). Anything you leave out keeps the default from the top of `gateway_web_stable.py`.

API keys (CARTO, and any others added later) live in a separate local file, `api_keys.py`, also gitignored:

```
cp api_keys.py.example api_keys.py
nano api_keys.py
```

```
CARTO_API_KEY = "your-carto-api-key-here"
```

**CARTO Basemaps API key** — used for the dark-mode map tiles on the *Map* page. Get a free key at [carto.com/basemaps/apikey](https://carto.com/basemaps/apikey) (free up to 5,000,000 tile requests/month). Without a key, the dark map tiles still load but show an "API key required" watermark. The light-mode OpenStreetMap tiles don't need a key. If `api_keys.py` doesn't exist, the gateway still starts and just prints a warning.

The database is **not** part of the repository. The gateway creates an empty `meshtastic_messages.db` on first start and fills it from there.

### 5) Test run

```
venv/bin/python3 gateway_web_stable.py
```

Open `http://<raspberry-pi-ip>:8000` in a browser. You should see `[GW] Connected.` in the terminal within a few seconds. Stop with `Ctrl+C`, then install it as a service (next section) so it starts on boot.

Note: the radio's TCP API normally serves only one client at a time. If another gateway (or the Meshtastic app over WiFi) is connected to the same radio, stop it first.


## Common operations

### Inbox — received direct messages

All received direct messages with date/time, RSSI/SNR, and per-message actions. The *From* cell is rendered on a single compact line: the resolved node name (long + short), the node id (only shown when a name was actually received, so we don't duplicate id with id), an optional `· Hops N` annotation showing how many hops *that specific message* travelled (`0` = direct neighbor, omitted entirely if hop info wasn't in the packet), and the `· Chat · Reply` action links — all on one row.

- **Unread highlighting:** newly arrived direct messages are highlighted (light yellow in light mode, dark amber in dark mode), with a small red dot before the timestamp.
- **Mark read:** each unread row has a *Mark read* button that clears the highlight and removes that message from the unread count.
- **Mark all read:** a button at the top of the page marks every unread direct message as read in one click.
- **Delete:** removes the message from the database.

Broadcast messages and incoming service commands (see *Services*) are not stored in the Inbox.

### Outbox — sent direct messages and queue status

All sent direct messages, their destination, and an **Ack** column showing the delivery state of each outgoing message. The *To* cell is rendered compactly on a single line (name + id when available + `· Chat` link). The earlier *Status* column (`queued` / `sent` / `failed`) was removed because the Ack column conveys the meaningful per-message state more clearly and the freed horizontal space lets longer node names and message bodies render without wrapping. The display follows Android-style conventions:

- `Y` (green) — **end-to-end ACK from the recipient**. The routing reply we received was generated by the destination node itself, so we know the message was actually delivered.
- `S` (yellow/orange) — **sent, no end-to-end ACK**. Either no routing reply came back (firmware reported `MAX_RETRANSMIT` / `TIMEOUT` / a routing error), or a "no error" reply came back but it was generated by some *other* node — typically a relay that overheard the packet and forwarded it (Meshtastic firmware synthesizes a local "implicit ACK" in that situation). The destination may or may not have received the message.
- `…` (gray) — waiting for the routing reply. Normal short-lived state right after sending.
- `—` (faded) — not applicable. Used for broadcasts (which don't get end-to-end ACKs) and for entries where the radio hand-off failed before the packet ever went on-air.

To tell `Y` and `S` apart correctly, the gateway compares the `fromId` of each incoming routing reply against the original destination of the matching outbox entry. A match means the recipient genuinely answered; a mismatch means an intermediate relay generated the implicit reply. This avoids the common Meshtastic pitfall where a DM to a powered-off node would otherwise appear to "ACK" simply because one of your own relays forwarded the packet.

The raw retransmission count is no longer shown in the table — it didn't add useful information for normal use. The `last_error` text still appears as a small red row underneath any failed entry, so a true send failure is still obvious. The Pi terminal log line for each ACK event also includes the routing-reply sender's node id (`ack_from=…`), which is handy for diagnosing implicit-ACK behavior.

A *Refresh* dropdown (`Off` / `10s` / `30s` / `60s`) sits next to the page-size links. It defaults to **10 s** because the typical reason to look at the Outbox is to watch a freshly sent DM transition from `…` to `Y` or `S`. The choice is remembered in the browser via `localStorage`.

Each entry has a *Delete* button to remove it from the queue / log.

### Chat — per-node DM thread

The *Chat* page shows the conversation with a single specific node, direct messages only — broadcast traffic that the node may also generate is filtered out. Reachable from the navbar *Chat* button (which lands on the picker with no conversation selected) or from any *Chat* link in the Inbox, Outbox, or Active Nodes lists.

- **Chronological layout.** Messages render oldest-first / newest-last, and the page auto-scrolls to the bottom on every load so you immediately see the latest exchange.
- **Node picker.** A dropdown at the top lists every node currently in the gateway's database (most-recent-first), with the gateway's own node excluded. Picking a different one navigates directly to that conversation.
- **Mark-as-read on open.** Opening a chat with a node marks all unread DMs from that node as read, so the navbar's *New message* indicator and the Inbox row highlight clear automatically.
- **Auto-refresh.** Same `Off / 10s / 30s / 60s` dropdown as Active Nodes / Broadcast / Outbox, with its own `localStorage` slot. Defaults to *Off*; set to 10 s while you're actively waiting for replies.
- **Send-and-stay.** The send form posts to a chat-specific endpoint, so after queuing a message you stay on the same chat rather than being redirected to the Outbox.
- **Per-message annotations.** Each outgoing row carries the same `Y / S / … / —` ACK indicator used in the Outbox (so you can see delivery status inline). Each incoming row carries a `· Hops N` annotation showing how many hops *that specific message* travelled (`0` = direct, omitted when the metadata isn't present).

### Active Nodes

All heard nodes with timestamp, RSSI/SNR and other per-node info, filtered by a selectable time window. RSSI/SNR are the node's own signal from the last time it was heard **directly** (0 hops); when a node is now heard via a relay a small clock icon marks these older direct values (the time is in the tooltip), and nodes only ever heard via relays show the last hop's values in grey italics — that is the relay's signal, not the node's. The page header carries two small mono chips: `window=…` (the active time-window filter) and `count=N` (the number of nodes currently shown), so you can see at a glance how many nodes have been heard inside the chosen window.

**Last heard** next to *Last seen* tells how long ago the node was heard (`< 1 min`, `15 min`, `2 h 5 min`, `3 d 4 h`); it counts on by itself every 30 s using the gateway's clock and sorts like the other columns.

Two compact columns at the right of the table summarize the radio path:

- **Pos** — `Y` if the node has shared a position (which you'll then see on the *Map* page), `—` otherwise. Lat/lon values themselves are intentionally not shown here; the Map page is the right place to look at coordinates.
- **Hops** — how many hops the most recent packet from this node travelled to reach the gateway. `0` means a direct neighbor (heard on-air with no relay); `1`, `2`, … indicate the number of relays involved. `—` means the hop information was not available in the packets seen so far (e.g. older firmware or packet types that don't carry it).

The Hops value reflects the most recent packet from each node. If a relay path changes, the value updates the next time we hear from that node.

**Old IDs after a firmware update.** Firmware 2.8 makes the node ID from the node's public key instead of its MAC address, so an updated device appears with a new ID. When two IDs report the same MAC address and the same long or short name, the older one gets an *old ID* chip (here and in the map list) that links to the device's current ID; the node page of the old ID says which ID is current, and the new ID's page lists its *Earlier ID*. History stays under the ID it was recorded with.

A **search** box in the toolbar shows only the nodes whose long or short name, node id or hardware contains all the typed words (`3 of 12 · show all` next to it). *Enter* opens the first match's node page, *Esc* clears, `/` jumps to the box; the search is kept while the page refreshes and when the window changes (per browser tab).

A *Refresh* dropdown next to the time-window links lets you set the page to auto-refresh at a fixed interval (`10s`, `30s`, `60s`) or leave it `Off` (default). The choice is remembered in the browser via `localStorage`, so it sticks across visits without affecting other pages.

### Broadcast messages

Chat-style view of broadcast traffic. Use the channel selector at the top of the page to switch between any channels configured on your Meshtastic device. You can broadcast a message to the currently selected channel from the same page. Broadcast traffic is kept separate from Inbox/Outbox.

A *Refresh* dropdown next to the channel and page-size selectors lets the page auto-refresh at a fixed interval (`10s`, `30s`, `60s`) or stay at `Off` (default). The choice is persisted in the browser via `localStorage` (under its own key, separate from the Active Nodes and Outbox refresh settings).

When you're not on the Broadcast page, the navbar's *Broadcast* button itself acts as a notification: it tints **red** (outline) as soon as any new broadcast arrives across any channel, with a tooltip showing the unread count (e.g. *"3 new broadcasts since last visit"*). Opening the page records the visit and clears the highlight on the next poll. The check runs every 5 seconds and is independent of the *New message* indicator used for direct messages.

### Map

- Shows last known positions for nodes that have published positions.
- Each node is rendered as a filled circle:
  - **Green** — node was heard recently (within ~15 minutes).
  - **Blue** — node was heard earlier than that.
- **Hovering** a circle shows a small tooltip with the node's *short name* (or full name / id if no short name was reported), so you can identify nodes without clicking through. Tick **Short names on the map** (under the node list; off by default, remembered in the browser) to label every circle with its short name permanently. **Clicking** a circle (or a node entry in the side list) opens a popup with the node's name, hardware, last-seen time, position time, RSSI/SNR, lat/lon, and **hop count** (`0` = direct neighbor, `—` if unknown).
- **Relay links** — with *Links* on, lines also come from relayed packets: each packet names its last relay by the last byte of its node number (firmware 2.6+), which the gateway matches to the nodes it hears directly. That gives *relay → gateway* (with the SNR), and for packets with a hop count of one also *sender → relay* (grey: SNR unknown; routers using Meshtastic's zero-cost hops between favourites are not counted, so behind one counted hop there can be more relays — zero hops always means heard directly). The node page lists the same as **Heard via** (who passed this node's packets on) and **Passes on** (whose packets this node passed on), last 30 days.
- **Nodes at the same point** — nodes that report exactly the same position (common with reduced position precision on public channels, where every node in the same grid square gets its centre) are drawn side by side in a small column next to that point, each with a thin line to a dot at the real position; the popup still shows the real coordinates.
- The side list shows each node's device id with hop count appended (e.g. `!0ac9a768 · Hops 2`), plus its RSSI/SNR, the **distance from the gateway** (great-circle, in km) and, on the right, how long ago it was **last heard** (`6 min`; the popup adds it after *Last seen*). The hop suffix is omitted when no hop data is available yet, so the line stays uncluttered for nodes we haven't fully observed.
- **Search** — the box above the side list filters it by name, short name, node id or hardware (all words must match) and fades the other circles on the map; *Enter* zooms to the first match, *Esc* clears, `/` jumps to the box. With no match it offers longer map windows. The search is kept per browser tab.
- **Track lines** can be enabled per node with its *track* box. The *Tracks* panel above the node list chooses the time:
  - **Last** — the last 15 min, 30 min, 1 h (default), 3 h, 6 h, 12 h, 24 h, 3 d, 7 d or 30 d; the track grows live.
  - **Day / time** — a day from the calendar (‹ › step a day, *Whole day*, *Today*) and a from–to time; an end before the start runs over midnight. The day and times follow the *UTC / Local* switch.

  In both modes the list also includes nodes not heard within the map window that have a track in the chosen time (marked *older*).

  Under each *track* box the list shows how many positions the node has in that time. The panel lists the ticked nodes in their colours with positions and kilometres travelled (click one to zoom to it), *Zoom to tracks*, *Clear* (unticks all tracks and goes back to *Last* 1 h with an empty search; shown also when nothing is ticked but another time is chosen), and a link to tick all nodes with a track. On the map a hollow circle marks a track's start and a filled one its end; the small dots in between show the time of each position on hover; clicking a track shows its summary. Ticked nodes and the chosen time are kept while moving between pages (per browser tab).
- **Position history** is kept by time: 30 days by default, set on the **Status** page (1–3650 days); older positions are removed every hour (the first time 10 minutes after a start). The same node and time is stored once; a fix time more than an hour after the receive time (a node whose clock runs ahead) or more than a week before it is replaced by the receive time, and rows dated more than an hour ahead are removed.
- **Size** — on a computer screen the map fills the window down to its bottom edge and the side column (Tracks, node list, Refresh / Links) is just as tall, with the node list scrolling inside it; on phones the cards and the map are stacked. The map remembers its centre and zoom in the browser and opens where you left it (a node's *map* button or a traceroute route still opens there). Under the zoom buttons: **Home** returns to the gateway's own position (grey until it is known), and **full screen** shows the map alone on the whole screen (*Esc* returns; not offered where the browser has no full-screen support, such as Safari on iPhone). The map buttons are semi-transparent.
- The map switches between standard OSM tiles and a dark CARTO basemap automatically when you toggle the global Theme button. The CARTO dark tiles require a `CARTO_API_KEY` set in the local `api_keys.py` file (see *Configure the gateway*); without one, CARTO still serves the tiles but stamps them with an "API key required" watermark.
- **Links: who hears whom.** The *Links* box under the node list draws a line between nodes that heard each other within the map window: green SNR ≥ 0 dB, amber −10…0 dB, red < −10 dB (the better direction); solid = heard both ways, dashed = one way; the tooltip gives the SNR each way, the source and the age. Sources: packets the gateway hears directly (node → gateway, at most once a minute per node), consecutive hops of traceroutes (earlier traceroutes are added once on the first start), and `NEIGHBORINFO_APP` reports from nodes with the neighbor-info module on. Stored in the `links` table, one row per direction and source (`/map/links?window=`).

### Debug terminal

- Shows raw incoming JSON packet data (*Packets* tab).
- Supports pause/resume, copy-to-clipboard, and basic filtering.

### Statistics

**Debug → Statistics** shows what the gateway has heard over the last *24 h*, *7 d*, *30 d* or *1 y*:

- **Totals** — nodes heard (and how many directly), new nodes, packets heard (and the share that arrived directly), messages received and sent, positions stored, traceroutes and service requests.
- **Graphs** — one bar per hour, six hours, day or week: *Nodes heard* (different nodes per bar, by the fewest hops their packets needed), *Packets heard* (by the hops each packet travelled), *Messages* (direct, channels, sent) and *Channel use* (channel utilization and the gateway's own air time, from its radio). Pointing at a bar shows its numbers. With local time chosen in the top bar, days start at local midnight.
- **Top lists** — most active nodes, busiest relays (the last relay of the packets heard), packets by type, messages per channel, hardware models, service requests and traceroutes, and new nodes.

Nodes and packets per bar come from the signal history, messages and the rest from the main database, so they reach back as far as that data is kept. Three things are counted only from the first start of this version on (`stats_since_ts` in `settings`): packets by type and by hops (`pkt_counts` in `telemetry.db`, half-hour steps, written once a minute) and when a node was first heard (`nodes.first_seen_ts`; *New nodes* counts those that have a name). Data: `/stats/data.json?range=24h|7d|30d|1y&tz=<minutes east of UTC>`.

### Node page

`/node/<id>` (from a node's name in Active Nodes, *Details* in its map popup, or the name at the top of a chat) shows everything about one node:

- **Details** — names, node number, hardware, last heard, hops, signal (last direct values, or the relay's values in grey), position with distance and the number of stored positions; buttons for Chat, Send, Traceroute, Map and Telemetry.
- **Signal history** — the gateway measures every node it hears in 30-minute steps: the mean RSSI and SNR of the packets heard directly (gaps = only heard via relays then), the fewest hops, and the number of packets heard. Stored in `telemetry.db` (metrics 200–203, section *Signal*; same retention as telemetry) and drawn with the telemetry graphs (24 h … 1 y, zoom, CSV), followed by the node's own telemetry graphs. Nodes that only have a signal history are not listed on the Telemetry tab. The half hour being counted is saved when the service stops (SIGTERM, Ctrl+C) and continued at the next start, so updates leave no thin half hours; only a power cut loses it.
- **Neighbours** — nodes that heard this one or that it heard in the last 30 days, with the SNR each way and the source (see *Links* under *Map*).
- **Messages, traceroutes, service requests** — the latest DMs with the node and its broadcasts, the latest traceroutes to it, and the commands it sent to the gateway.

### Telemetry graphs

Nodes send telemetry packets: their device values (battery %, voltage, channel utilization, air time, uptime) every 30 minutes by default, and environment, power or air-quality values when they have such sensors. The gateway stores every value it hears and shows them under **Debug → Telemetry**:

- **Node list** — every node that has sent telemetry, with the kinds of data (*Device*, *Environment*, *Power*, *Air quality*, *Radio stats* …), its latest values (battery or *powered*, voltage, temperature, humidity, pressure), the last report and how many values are stored since when. Click a node to see its graphs.
- **Graphs** — one line graph per measurement, related values together (e.g. *Channel use* = channel utilization + air time, *Wind* = speed + gust + lull, *Particulate matter* = PM1.0 / PM2.5 / PM10). Periods *24 h*, *7 d*, *30 d* and *1 y*. Up to about 1 500 values a graph shows every value as received; over longer periods it shows means per time bucket (e.g. 12 hours for a year) with the minimum–maximum range as a shaded band. Under each graph: min, mean, max, last and the number of values for the period. Pointing at a graph shows the values at that time in all graphs; dragging across a graph zooms all of them (with finer data), double-click or *Reset zoom* goes back. Gaps where no data came are left empty. The graphs follow the *UTC / Local* switch and the theme. *CSV* downloads the values of the period shown.
- **Gateway's own radio** — when the connected radio reports its local statistics, they are shown too (*Radio stats*: packets sent / received / bad, online and known nodes, relaying, noise floor, memory).
- **From Active Nodes** — the graph button on a row opens that node's graphs (grey when no telemetry has been received from it).

Graphs are drawn with [uPlot](https://github.com/leeoniya/uPlot) (MIT), loaded from the jsDelivr CDN like Bootstrap and Leaflet.

**Storage.** Telemetry has its own SQLite database, `telemetry.db`, next to the main database (another path can be set with `TELEMETRY_DB_PATH` in `local_config.py`). Each value is one row of about 25 bytes; at the usual 30-minute interval that is roughly 40–90 MB per year for 15–30 nodes, depending on how many sensors they have. Values older than the retention are removed automatically every hour; the retention is set on the **Status** page (default **365 days**, 7–3650), which also shows the file size, the number of nodes and values, the oldest value and the growth rate per year. `update.sh` does not copy `telemetry.db` into its backups (it is not touched by updates and would slow every update down).

### Status

Basic status of the gateway and the Meshtastic device it's connected to (connection state, local node summary, best-effort live node info), plus a *Maintenance* card, a *Position history* card (number and size of the stored positions, how long they are kept — default 30 days) and a *Telemetry storage* card (size of `telemetry.db`, how long telemetry is kept — default 365 days).

#### System

Health of the computer (Pi model and OS, CPU temperature — amber from 70 °C, red from 80 °C —, under-voltage and throttling now or since boot from `vcgencmd get_throttled`, load, memory, free disk — red below 10 % —, uptime), of the gateway (version, running time, memory, database sizes, Python, meshtastic and Flask versions) and of the radio (firmware, hardware, region, modem preset, role, hop limit, reboot count, from the library's metadata and local config).

#### Connection

The badge shows the real state of the radio link as the Meshtastic library reports it, and *Last packet* when anything was last received. The library reconnects by itself after a clean drop; if the link stays down for a minute anyway (for example the radio was still rebooting when the library tried), or nothing at all is received for an hour (a silently dead WiFi link), the gateway closes the connection and connects again (`[GW] reconnecting: …` in the log).

#### Messages and logs

How long broadcasts, direct messages (with their Outbox rows), and the service log with the traceroute history are kept, in days; `0` keeps everything, which is the default for messages; the log and traceroutes default to 365 days. Older rows are removed every hour; queued messages always stay. Each field shows how many rows there are and the oldest.

#### Maintenance — Remove unknown nodes

Meshtastic radios can pick up the *node number* of a remote node from any packet, but the human-readable name and hardware information only arrive with that node's *NodeInfo* broadcast. If the gateway hears traffic from a distant node but never receives its NodeInfo, the entry sits in the Active Nodes list with no name (the Android app shows it as "unknown"). These can accumulate over time and are usually not actionable.

The Status page has two cleanup mechanisms:

- **Automatic.** A background task in the gateway scans the database periodically (every 30 minutes) and removes any unknown node — defined as having no `long_name` and no `short_name` — that hasn't been heard for at least **24 hours**. Removal sends an admin command to the connected device telling it to drop the node from its NodeDB, and also clears the row from the gateway's SQLite. The library's in-memory node cache is evicted at the same time so the entry doesn't reappear on the next refresh cycle.
- **Manual button.** *Remove unknown nodes now* on the Status page runs the same cleanup immediately and without the 24-hour age filter, for when you want a clean slate before the timer fires. The result of the last manual run (scanned / removed / skipped / failed counts) is shown above the button. The gateway's own node is always skipped.

A removed unknown node can come back if it transmits again and the device re-learns it from a packet — that is normal and matches the Android app's behavior. There is no "ignore forever" in the standard Meshtastic admin API.

#### Maintenance — Remove specific node

Below the unknown-node controls, the Maintenance card has a *Remove specific node* section for one-off cleanups of a particular node — useful for stale entries that aren't matched by the unknown rule (for example, a node that has full NodeInfo but no longer exists in the device's NodeDB and keeps getting re-added by the gateway from on-air packets).

The dropdown lists every node currently in the gateway's database, sorted with the most recently heard first. Picking one and clicking *Remove selected node* sends the admin `removeNode` command to the connected device, evicts the entry from the library's in-memory cache, and deletes the row from the gateway's SQLite — even if the device-side removal reports nothing was there to remove. The gateway's own node is never offered in the dropdown. A small banner above the dropdown shows the result of the last removal (success / message). All actions are logged to the Debug stream.

This action is also subject to the same caveat as the unknown cleanup: a node that's still actively transmitting on the air can be re-learned from a future packet and reappear. For the typical "stuck" entries, though, removal sticks.

### Services

The Services page has a card for each service — **METAR, TAF, Solar, WSPR, Traceroute, Ping and Forecast** — with its own on/off switch, the command, a description, the data source and the number of requests today. An **All services** switch turns every service off at once (the individual switches keep their positions), and all services share one reply-delay setting. A command for a service that is switched off gets no reply, but is logged with the status `off`. **Flood protection:** the same command from the same node is answered at most once a minute, and one node gets at most 6 answers in 10 minutes; requests over that get no reply (no airtime) and are logged as `limited`. Replies are prepared on a background thread, so fetching the data never holds up the radio. Currently implemented commands (sent to the gateway as private direct messages):

- **`wx <ICAO>`** — replies with the latest METAR for that airport. Any four-letter ICAO code worldwide works (e.g. `wx efhk` for Helsinki-Vantaa, `wx kjfk` for JFK). Source: NOAA TGFTP.
- **`taf <ICAO>`** — replies with the latest TAF (Terminal Aerodrome Forecast). The leading `TAF EFHK` keyword is stripped to save bytes (you already know the ICAO from your query) but the issuance timestamp (`ddhhmmZ`) is kept so you can see when the forecast was generated. Same source. TAF replies are truncated to fit one Meshtastic packet (~220 chars); trailing characters that don't fit are dropped and an `…` is appended.
- **`cmd solar`** — replies with a compact one-line solar / propagation summary built from `hamqsl.com/solarxml.php`. The reply uses short labels in this order, omitting any field the source didn't report: `SFI` (10.7 cm flux), `SN` (sunspot number), `X` (X-ray class), `A` (A index), `K` (K index), `AU` (aurora), `BZE` (interplanetary magnetic field Bz), `SW` (solar wind, km/s), `Pf` (proton flux), `Ef` (electron flux). Example: `SFI 143 SN 160 X B9.7 A 4 K 1 AU 4 BZE -4.0 SW 377.2 Pf 14 Ef 2360`. The same 220-char truncation applies.
- **`cmd wspr`** — replies with the current WSPR propagation from the [OH2GAX WSPR Logger](https://wspr.oh2gax.org/) ([source](https://github.com/oh2gax/wspr_logger)), read from its public JSON API (`/api/latest` and `/api/typical_day?days=7`). The reply gives the propagation level on the WSPR Logger scale (*Very low*, *Low*, *Normal*, *Good*, *Very good*, *Extremely good*, *Exceptional*; *& DX* when two or more stations beyond 6000 km hear the transmitter), the number of stations heard in the last 60 minutes, and whether that is **ABOVE** (over the 75th percentile), **SAME** or **BELOW** (under the 25th percentile) the typical day of the last 7 days at the current UTC hour. Small differences at night count as SAME, as on the WSPR Logger page. Example: `WSPR 20m 10:15Z: Very good & DX. 60 rptr/60m (3 >6000km), 7d typ 99 (90-139) BELOW. MUF 21.3 Loc KP20jg`. When nobody has heard the transmitter for an hour the reply is `No propagation` (or `No propagation or TX Fail` at an hour when the band is usually open), with the time, locator and reporters of the last spot. The server address is `WSPR_API_BASE` (default `https://wspr.oh2gax.org`) and can be changed in `local_config.py`.
- **`cmd ping`** — a signal report: `Pong from GAX0: heard you direct, SNR 6.5 dB, RSSI -95 dBm.`, or `… heard you via 2 hops; last hop SNR -3.25 dB, RSSI -112 dBm (the relay).` A quick test from the field.
- **`cmd fcast <place>`** — a three-day forecast from the [Finnish Meteorological Institute's open data](https://en.ilmatieteenlaitos.fi/open-data) (free, no key; [CC BY 4.0](https://creativecommons.org/licenses/by/4.0/), so the reply names FMI): `Fcast Vantaa (FMI): Sat -4..-3°C light snow 0.5mm NE 5m/s | Sun -5..-4°C light snow 0.9mm NE 5m/s | Mon -9..-6°C cloudy NE 3m/s`. Per day (Finnish time; after 18:00 starting tomorrow): lowest and highest temperature, the most significant daytime weather (from `WeatherSymbol3`), total precipitation and the strongest wind with direction. Uses the stored query `fmi::forecast::edited::weather::scandinavia::point::simple` with `place=` (any place name FMI knows, also `Pori, Yyteri`) or, for plain `cmd fcast`, `latlon=` of the asking node's position (else the gateway's). Unknown places get `Fcast: place 'X' not found.`; answers are cached for 30 minutes per place.
- **`cmd trace`** — runs a traceroute from the gateway back to the node that asked and replies with the route in both directions, short names with the SNR of each hop: `Trace 1 hop: GAX0>HILL(6.5)>GAX4(2.5) | back: GAX4>HILL(3)>GAX0(5.5)`. The reply is sent when the answer arrives (or `Trace to you: no answer.`). If a traceroute is already running, the reply is `Trace busy, try again in 30 s.`

Other Services controls:

- **`cmd help`** — always answers (even when the services are off) with the commands of the services that are on: `Services: wx ICAO, taf ICAO, cmd solar, cmd wspr, cmd trace. Send as a private message.`

- **Reply delay.** A configurable delay (seconds, 0–60) before any service reply is sent, useful for nodes that are slow to switch RX/TX state. Shared by all commands.
- **Service log.** One shared table with the latest 100 requests of all services: time, service, the asking node, the query, the status (`req` / `ok` / `queued` / `off` / `fail`) and the reply. Filter chips show one service at a time.

Service-command messages (e.g. `wx EFHK`, `taf EFHK`, `cmd solar`, `cmd wspr`) are **not** stored in the Inbox or counted toward the unread count — they are treated as commands rather than chat. Commands are listed in one table in the code (`SERVICE_COMMANDS`, pattern + service name), with a reply function per service in `SERVICE_REPLY_BUILDERS` and the card text and switch in `SERVICES`, so adding a new `cmd <name>` is a line in each.

### Send a direct message

Use the web UI's *Send* page for one-off messages, or the *Chat* page (via the navbar button or any per-row *Chat* link) for an ongoing thread with a specific node. ACK status appears in the Outbox column and inline next to each outgoing chat line.

A message can be at most **233 bytes** — the most one Meshtastic packet carries (`DATA_PAYLOAD_LEN`); ä, ö and å take two bytes. The counter under each message box shows the bytes used; when the text is too long it turns red and the send button is disabled. The server checks it too (a too-long message is not queued, and the page says why), the Outbox worker fails such a row at once with the reason instead of retrying, and service replies are shortened to fit. If the radio cannot take a message, the Outbox tries again after 15 s and 30 s (three tries in all) before marking it failed.

### Theme (Auto / Light / Dark)

The **Theme** button in the navbar switches the theme with each click: **Auto** → **Light** → **Dark** → **Auto**. Its icon shows the current choice (half circle, sun, moon) and its tooltip the next one.

- **Auto** (the default) follows the light or dark setting of the computer or phone you are using, and changes with it.
- **Light** and **Dark** keep that theme regardless of the device.

The choice is remembered in the browser. The map follows the theme (OpenStreetMap tiles in light, CARTO Dark Matter in dark).

### New message notifications

Whenever there are unread direct messages, a **New message** indicator appears in the top-right of the navbar. The indicator is a link to the Inbox; clicking it takes you straight there. The page polls the unread count every few seconds, so the indicator updates without needing a manual refresh. Broadcasts and service-command messages do not trigger the indicator.

To clear the indicator, mark the relevant messages as read on the Inbox page (per message or all at once).


## Running as a service (systemd)

The repository includes a ready-made unit file, `meshtastic-gateway.service`, for user `oh2gax` and folder `/home/oh2gax/meshtastic_gateway`. If your user or folder is different, edit `User=`, `Group=`, `WorkingDirectory=` and `ExecStart=` first.

Install, enable on boot and start:

```
cd ~/meshtastic_gateway
sudo cp meshtastic-gateway.service /etc/systemd/system/
sudo systemctl daemon-reload
sudo systemctl enable --now meshtastic-gateway
```

Everyday commands:

```
systemctl status meshtastic-gateway        # running?
journalctl -u meshtastic-gateway -f        # follow the log (Ctrl+C to stop)
journalctl -u meshtastic-gateway -n 100    # last 100 log lines
sudo systemctl restart meshtastic-gateway
sudo systemctl stop meshtastic-gateway
sudo systemctl disable meshtastic-gateway  # don't start on boot
```

The service restarts the gateway automatically if it crashes (after 5 s), and the gateway itself reconnects to the radio if the WiFi link drops.


## Updating (update.sh)

To update to the latest version from GitHub:

```
cd ~/meshtastic_gateway
./update.sh
```

(First time only, if you get "Permission denied": `bash update.sh` — the script fixes its own permissions.)

What it does:

1. Checks GitHub; if there's nothing new it just says *Already up to date*.
2. Stops the service.
3. Backs up the database, `api_keys.py` and `local_config.py` to `~/meshtastic_backups/<date-time>/` (the last 5 backups are kept).
4. Updates the code to the latest `main`. The database, `api_keys.py`, `local_config.py` and `venv/` are never touched.
5. Installs Python packages if `requirements.txt` changed.
6. Checks the new code; if it's broken it rolls back to the previous version automatically.
7. Starts the service again and shows the last log lines.

Options:

```
./update.sh --deps    # also upgrade Python packages (e.g. a newer meshtastic library)
./update.sh --force   # update even if up to date, or if files were edited on the Pi
```

If you have edited `gateway_web_stable.py` (or any other tracked file) directly on the Pi, `update.sh` stops and lists the files instead of overwriting them. Move the settings into `local_config.py`, or run with `--force` (your edits are saved as `local_changes.patch` in the backup folder).


## Database files

```
meshtastic_messages.db
meshtastic_messages.db-wal
meshtastic_messages.db-shm
telemetry.db
telemetry.db-wal
telemetry.db-shm
```

That's expected. SQLite WAL mode uses these for performance and safe concurrency while the app is running. Do not delete them while the gateway is running.

The database holds private messages and position history, so it is listed in `.gitignore` and never pushed to GitHub. Each install starts with its own empty database. `update.sh` makes a backup before every update; to back up by hand, stop the service and copy the three files. `telemetry.db` holds the telemetry graphs (see *Telemetry graphs*); it is also gitignored, and it is not part of the `update.sh` backup — copy it by hand with the service stopped if you want to keep it.


## Security notes

The web UI has no authentication by default: anyone who can open it can send messages through your radio. Keep it on your own network; if it must be reachable from outside, put it behind a reverse proxy with authentication or a VPN (e.g. Tailscale), or bind it to `127.0.0.1` and use an SSH tunnel.

- **Cross-site forms are refused.** Every request that changes something (POST) must come from the gateway's own pages: the browser's `Origin` (or `Referer`) header has to match the address the page was opened with, otherwise the gateway answers *403 Forbidden* and logs `[WEB] refused …`. This stops a web page you happen to visit from sending a hidden form to the gateway on your LAN (sending messages, changing settings, removing nodes). Tools like `curl` send no such header and still work. Behind a reverse proxy that changes the host name, the `X-Forwarded-Host` header is accepted too; otherwise list the public address in `ALLOWED_ORIGINS` in `local_config.py`, e.g. `ALLOWED_ORIGINS = ["https://mesh.example.org"]`.
- **Values from the address are checked** before they are used on a page (e.g. the time window must be one of `2h 6h 1d 1w 1m`), and everything that comes from the mesh (names, messages) is escaped.


## License

Copyright © 2026 Otso Laakso (OH2GAX)

This project is licensed under the **GNU General Public License v3.0**. You are free to use, study, modify and distribute this software under the terms of the GPLv3. Any derivative work must also be distributed under the same license.

See the [LICENSE](LICENSE) file for the full license text, or visit [https://www.gnu.org/licenses/gpl-3.0.html](https://www.gnu.org/licenses/gpl-3.0.html).

The project uses several open-source libraries which retain their own respective licenses: the [Meshtastic Python library](https://github.com/meshtastic/python) (GPLv3), [Flask](https://flask.palletsprojects.com/) (BSD-3-Clause), [PyPubSub](https://github.com/schollii/pypubsub) (BSD-2-Clause), [Bootstrap](https://getbootstrap.com/) and [Bootstrap Icons](https://icons.getbootstrap.com/) (MIT), [Leaflet](https://leafletjs.com/) (BSD-2-Clause) and [uPlot](https://github.com/leeoniya/uPlot) (MIT). Map data © [OpenStreetMap](https://www.openstreetmap.org/copyright) contributors (ODbL); dark map tiles © [CARTO](https://carto.com/attributions). Service data: METAR / TAF from [NOAA](https://tgftp.nws.noaa.gov/) (National Weather Service), forecasts from the [Finnish Meteorological Institute's open data](https://en.ilmatieteenlaitos.fi/open-data) ([CC BY 4.0](https://creativecommons.org/licenses/by/4.0/)), solar-terrestrial data from [hamqsl.com](https://www.hamqsl.com/solar.html) (N0NBH) and WSPR propagation from the [OH2GAX WSPR Logger](https://wspr.oh2gax.org/). The About tab of the web page lists the same. Meshtastic® is a registered trademark of Meshtastic LLC; this project is not affiliated with it.

### Credit and commercial use

Meshtastic Gateway is free software: you may use it — also commercially — under the terms of the GPLv3. If you build on it, for example as the base of a product, a service, a publication or a research project, a mention of the original project and its author is much appreciated, for example in the documentation, the "About" page or the credits:

> Based on Meshtastic Gateway by Otso Laakso (OH2GAX) — https://github.com/oh2gax/meshtastic_gateway

A short note to the author (a GitHub issue is fine) is also welcome — it is always nice to hear where the work is being used. For publications and research, GitHub's **Cite this repository** button (from [CITATION.cff](CITATION.cff)) gives a ready-made citation.

When you distribute the software or a work based on it, the GPLv3 itself requires, in short (the [LICENSE](LICENSE) text is what counts):

- keeping the copyright notice above and the license notices intact;
- marking your changes, with a date;
- releasing the whole work under the GPLv3 and giving its recipients the source code — so a closed-source (proprietary) product cannot include this code.

If you are interested in other licensing terms, please contact the author via GitHub.

73 — Otso, OH2GAX.
