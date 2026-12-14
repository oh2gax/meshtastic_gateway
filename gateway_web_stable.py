#!/usr/bin/env python3
"""
gateway_web_stable.py

Web-based Meshtastic gateway: Flask UI + SQLite store, connecting to a
Meshtastic device over TCP/WiFi.

Highlights:
- UI uses templates/ + static/ (CSS extracted) to prevent accidental UI drift.
- Light/dark theme toggle persisted in localStorage; map tiles follow the theme.
- Multi-channel broadcast support; broadcasts kept separate from Inbox/Outbox.
- ACK tracking for outgoing direct messages (Y / retries / pending / unknown).
- Map: filled circles, freshness coloring (green <= 15 min, blue older),
  per-node track lines, distance-from-gateway in the side list.
- Services: METAR weather replies to direct messages like "wx EFHK", with
  configurable reply delay and a service log. Service-command DMs are
  filtered out of the Inbox.
- Inbox: unread DMs are highlighted with a "New message" indicator in the
  navbar; per-message and bulk Mark-read controls.
- Lightweight schema migrations on startup, so upgrading the script
  generally does not require touching the database.

Run:
  python3 gateway_web_stable.py

Folder layout (keep together):
  gateway_web_stable.py
  api_keys.py              (local secrets, gitignored -- copy from api_keys.py.example)
  meshtastic_messages.db   (optional; default path set in DB_PATH below)
  templates/
  static/
"""

import csv
import gzip
import io
import json
import math
import os
import queue
import sqlite3
import time
import threading
import urllib.parse
import urllib.request
import urllib.error
import re
from collections import deque
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, Optional, List, Tuple

from flask import (Flask, request, redirect, url_for, render_template, jsonify, abort, send_from_directory, make_response,
                   Response)
from meshtastic.tcp_interface import TCPInterface
from pubsub import pub

# -------------------------
# Configuration
# -------------------------
HOST = "192.168.1.197"

# Default DB path. Kept relative so it works regardless of the folder name
# the repo is checked out into (e.g. ~/meshtastic_gateway on the Pi) -- it
# just needs meshtastic_messages.db to sit next to this script.
DB_PATH = "./meshtastic_messages.db"

# CARTO Basemaps API key, used for the dark-mode map tiles (see templates/map.html).
# CARTO now requires a key on raster tile requests or a watermark is shown.
# The real key lives in the local, gitignored api_keys.py (see
# api_keys.py.example for the template) -- never hardcode it here, since
# this file is the one that gets pushed to GitHub.
try:
    from api_keys import CARTO_API_KEY
except ImportError:
    CARTO_API_KEY = ""
    print("[config] api_keys.py not found -- CARTO_API_KEY is unset. "
          "Copy api_keys.py.example to api_keys.py and add your key "
          "(https://carto.com/basemaps/apikey), otherwise the dark map "
          "tiles will show a CARTO 'API key required' watermark.")

# WSPR Logger (https://github.com/oh2gax/wspr_logger) used by the "cmd wspr"
# service. Its public JSON API is read: /api/latest and /api/typical_day.
WSPR_API_BASE = "https://wspr.oh2gax.org"
WSPR_TYPICAL_DAYS = 7          # "typical day" window for the comparison (7, 14, 30, 90)

WEB_HOST = "0.0.0.0"
WEB_PORT = 8000

# Extra addresses the web page may be used from, e.g. behind a reverse proxy:
# ["https://mesh.example.org"]. The gateway's own address always works.
ALLOWED_ORIGINS: List[str] = []

# Telemetry graphs (Debug -> Telemetry) are stored in their own database.
# Empty = "telemetry.db" next to DB_PATH.
TELEMETRY_DB_PATH = ""

# Optional per-machine overrides. Create local_config.py next to this script
# (see local_config.py.example; it is gitignored) to set HOST / DB_PATH /
# WEB_HOST / WEB_PORT without editing this file. That way update.sh can pull
# new versions from GitHub without clashing with local edits.
try:
    import local_config as _local_config  # type: ignore
    for _k in ("HOST", "DB_PATH", "WEB_HOST", "WEB_PORT", "WSPR_API_BASE", "WSPR_TYPICAL_DAYS",
               "TELEMETRY_DB_PATH", "ALLOWED_ORIGINS"):
        if hasattr(_local_config, _k):
            globals()[_k] = getattr(_local_config, _k)
    print(f"[config] local_config.py loaded (HOST={HOST}, WEB_PORT={WEB_PORT})")
except ImportError:
    pass
if not TELEMETRY_DB_PATH:
    TELEMETRY_DB_PATH = os.path.join(os.path.dirname(DB_PATH) or ".", "telemetry.db")

DEFAULT_ACTIVE_WINDOW = "2h"   # 2h, 6h, 1d, 1w, 1m supported
DEFAULT_CHAT_LIMIT = 20
DEFAULT_MAP_TRACK_POINTS = 60          # default track on the map: the last 60 minutes

# Position history (map tracks) is kept by time: rows older than the retention
# (Status page, default 30 days) are removed by the retention thread every hour.
POSITION_RETENTION_KEY = "position_retention_days"
POSITION_RETENTION_DEFAULT = 30
POSITION_RETENTION_MIN = 1
POSITION_RETENTION_MAX = 3650
RETENTION_INTERVAL_SEC = 3600          # how often old positions / telemetry are removed

# Messages and logs: how long to keep them (days; 0 = keep everything). Set on
# the Status page. Messages are kept by default; the service log and the
# traceroute history for a year.
MSG_RETENTION = {   # setting key -> (default days, max days)
    "bc_retention_days": (0, 36500),
    "dm_retention_days": (0, 36500),
    "log_retention_days": (365, 36500),
}
TRACK_MAX_POINTS = 20000               # per node and request; longer tracks are thinned

# Connection watchdog: reconnect when the library reports the radio lost for
# this long, or when nothing at all has been received for this long.
CONNECTION_LOST_GRACE_SEC = 60
CONNECTION_SILENCE_SEC = 3600

# How often we re-scan iface.nodes to pick up late-arriving / changed names & HW fields
NODE_REFRESH_INTERVAL_SEC = 30

OUTBOX_MAX_TRIES = 3
OUTBOX_RETRY_DELAY_SEC = 15            # wait 15 s, then 30 s, before trying a failed send again

# The largest text the radio takes in one packet (mesh_pb2.Constants.DATA_PAYLOAD_LEN).
# Counted in bytes: ä, ö and å take two.
MAX_TEXT_BYTES = 233

DEBUG_BUFFER_MAX = 300
DEBUG_SHOW_DEFAULT = 40

BROADCAST_IDS = {"^all", "!ffffffff", "ffffffff", "0xffffffff"}

# -------------------------
# Utilities
# -------------------------
def utc_ts() -> int:
    return int(time.time())

def iso_utc(ts: int) -> str:
    return datetime.fromtimestamp(ts, tz=timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")


def iso_now() -> str:
    return iso_utc(utc_ts())


def derive_node_id(from_id: Optional[str], from_num: Any) -> Optional[str]:
    """Return Meshtastic-style node id like '!db29583c' from fromId or numeric from."""
    if from_id:
        try:
            s = str(from_id).strip()
            return s if s else None
        except Exception:
            return None
    try:
        if isinstance(from_num, int):
            return f"!{from_num & 0xFFFFFFFF:08x}"
        # sometimes numeric is str
        if isinstance(from_num, str) and from_num.isdigit():
            n = int(from_num)
            return f"!{n & 0xFFFFFFFF:08x}"
    except Exception:
        pass
    return None


WINDOWS = ("2h", "6h", "1d", "1w", "1m")
NODE_ID_RE = re.compile(r"![0-9a-fA-F]{8}")


def normalize_window(window: Optional[str]) -> str:
    """One of the known time windows, otherwise the default. The value is shown
    on the pages, so nothing else from the address may pass through."""
    w = (window or "").strip().lower()
    return w if w in WINDOWS else DEFAULT_ACTIVE_WINDOW


def text_bytes(text: Optional[str]) -> int:
    return len((text or "").encode("utf-8"))


def fit_text(text: str, max_bytes: int = MAX_TEXT_BYTES) -> str:
    """Shorten text to max_bytes of UTF-8 (ending with "…"), never splitting a character."""
    if text_bytes(text) <= max_bytes:
        return text
    cut = (text or "").encode("utf-8")[:max_bytes - 3].decode("utf-8", errors="ignore").rstrip()
    return cut + "…"


def parse_window_to_seconds(window: str) -> int:
    w = (window or "").strip().lower()
    m = {"2h": 2 * 3600, "6h": 6 * 3600, "1d": 24 * 3600, "1w": 7 * 24 * 3600, "1m": 30 * 24 * 3600}
    return m.get(w, 6 * 3600)

def haversine_km(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    """Great-circle distance between two points (km)."""
    R = 6371.0
    phi1 = math.radians(lat1)
    phi2 = math.radians(lat2)
    dphi = math.radians(lat2 - lat1)
    dlam = math.radians(lon2 - lon1)
    a = math.sin(dphi / 2) ** 2 + math.cos(phi1) * math.cos(phi2) * math.sin(dlam / 2) ** 2
    c = 2 * math.atan2(math.sqrt(a), math.sqrt(1 - a))
    return R * c

def safe_get(d: Dict[str, Any], *path, default=None):
    cur: Any = d
    for p in path:
        if not isinstance(cur, dict) or p not in cur:
            return default
        cur = cur[p]
    return cur


def int_to_node_id(v) -> Optional[str]:
    """Convert a numeric node id to Meshtastic !xxxxxxxx form."""
    try:
        if v is None:
            return None
        i = int(v)
        if i < 0:
            return None
        return f"!{i:08x}"
    except Exception:
        return None


def node_display(long_name: Optional[str], short_name: Optional[str], node_id: Optional[str]) -> str:
    node_id = node_id or ""
    ln = (long_name or "").strip()
    sn = (short_name or "").strip()
    if ln and sn:
        return f"{ln} ({sn})"
    if ln:
        return ln
    if sn:
        return sn
    return node_id

def is_broadcast_id(to_id: Optional[str]) -> bool:
    if to_id is None:
        return True
    tid = str(to_id).strip().lower()
    return tid == "" or tid in BROADCAST_IDS

def parse_position_from_node(node: Dict[str, Any]) -> Optional[Dict[str, Any]]:
    if not isinstance(node, dict):
        return None
    pos = node.get("position")
    if not isinstance(pos, dict):
        return None
    lat = pos.get("latitude")
    lon = pos.get("longitude")
    alt = pos.get("altitude")
    t = pos.get("time")
    if lat is None or lon is None:
        return None
    return {"lat": float(lat), "lon": float(lon), "alt": alt, "time": t}

def parse_position_from_packet(packet: Dict[str, Any]) -> Optional[Dict[str, Any]]:
    if not isinstance(packet, dict):
        return None
    pos = packet.get("position")
    if isinstance(pos, dict) and "latitude" in pos and "longitude" in pos:
        try:
            return {"lat": float(pos["latitude"]), "lon": float(pos["longitude"]),
                    "alt": pos.get("altitude"), "time": pos.get("time", packet.get("rxTime"))}
        except Exception:
            pass

    decoded = packet.get("decoded")
    if not isinstance(decoded, dict):
        return None

    for candidate in (decoded, decoded.get("position"), decoded.get("payload")):
        if isinstance(candidate, dict):
            lat = candidate.get("latitude")
            lon = candidate.get("longitude")
            if lat is not None and lon is not None:
                try:
                    return {"lat": float(lat), "lon": float(lon),
                            "alt": candidate.get("altitude"), "time": candidate.get("time", packet.get("rxTime"))}
                except Exception:
                    pass
    return None

def packet_type(packet: Dict[str, Any]) -> str:
    try:
        dec = packet.get("decoded", {})
        port = dec.get("portnum")
        if port == "TEXT_MESSAGE_APP" or dec.get("text") is not None:
            return "text"
        if parse_position_from_packet(packet) is not None:
            return "position"
    except Exception:
        pass
    return "other"

def pretty_packet(packet: Dict[str, Any]) -> str:
    try:
        if isinstance(packet, dict):
            return json.dumps(packet, ensure_ascii=False, indent=2, default=str)
        return str(packet)
    except Exception:
        return str(packet)


# Prevent duplicate logging if both on_any_packet and on_text fire for same packet id
RECENT_TEXT_IDS_LOCK = threading.Lock()
RECENT_TEXT_IDS: Dict[int, int] = {}   # packet_id -> last_seen_ts
RECENT_TEXT_TTL_SEC = 300              # keep 5 minutes

def _seen_text_packet_id(packet_id: Optional[int]) -> bool:
    """Return True if we've already processed this packet_id recently."""
    if packet_id is None:
        return False
    now = utc_ts()
    with RECENT_TEXT_IDS_LOCK:
        # prune old
        old = [pid for pid, ts in RECENT_TEXT_IDS.items() if now - ts > RECENT_TEXT_TTL_SEC]
        for pid in old:
            RECENT_TEXT_IDS.pop(pid, None)

        if packet_id in RECENT_TEXT_IDS:
            return True
        RECENT_TEXT_IDS[packet_id] = now
        return False

# -------------------------

# --------------------------------------------------------------------------------------
# METAR (Services)
# --------------------------------------------------------------------------------------

METAR_BASE_URL = "https://tgftp.nws.noaa.gov/data/observations/metar/stations/{icao}.TXT"
METAR_DELAY_KEY = "metar_delay_sec"
METAR_ENABLED_KEY = "metar_enabled"

# Tracks the last time the user opened the Broadcast page; the navbar uses
# this to decide whether to highlight the Broadcast button (red outline).
BROADCAST_LAST_VIEWED_KEY = "broadcast_last_viewed_ts"

# TAF (Terminal Aerodrome Forecast) — same NOAA TGFTP host, different path.
TAF_BASE_URL = "https://tgftp.nws.noaa.gov/data/forecasts/taf/stations/{icao}.TXT"
TAF_MAX_LEN = 220  # truncate to fit a single Meshtastic DM payload comfortably

# Solar / propagation summary from hamqsl.com (XML, free, no auth).
SOLAR_BASE_URL = "https://www.hamqsl.com/solarxml.php"
SOLAR_MAX_LEN = 220

# Service commands: (pattern, service name). The first regex group, if any,
# is passed to the reply builder as the query (e.g. the ICAO code).
# Service commands are NOT stored in the inbox. To add a new command, add a
# line here and a matching builder in SERVICE_REPLY_BUILDERS (further down).
SERVICE_COMMANDS = (
    (re.compile(r"^\s*wx\s+([A-Za-z]{4})\s*$", re.IGNORECASE), "metar"),  # "wx EFHK"
    (re.compile(r"^\s*taf\s+([A-Za-z]{4})\s*$", re.IGNORECASE), "taf"),   # "taf EFHK"
    (re.compile(r"^\s*cmd\s+solar\s*$", re.IGNORECASE), "solar"),         # "cmd solar"
    (re.compile(r"^\s*cmd\s+wspr\s*$", re.IGNORECASE), "wspr"),           # "cmd wspr"
    (re.compile(r"^\s*cmd\s+trace\s*$", re.IGNORECASE), "trace"),         # "cmd trace"
    (re.compile(r"^\s*cmd\s+ping\s*$", re.IGNORECASE), "ping"),           # "cmd ping"
    (re.compile(r"^\s*cmd\s+fcast(?:\s+(.{1,40}?))?\s*$", re.IGNORECASE), "fcast"),  # "cmd fcast Vantaa"
    (re.compile(r"^\s*cmd\s+help\s*$", re.IGNORECASE), "help"),           # "cmd help"
)
SERVICE_COMMAND_PATTERNS = tuple(p for p, _ in SERVICE_COMMANDS)


def match_service_command(text: Optional[str]) -> Optional[Tuple[str, str]]:
    """Return (service, query) if text is a service command, else None."""
    if not text:
        return None
    s = str(text)
    for pat, service in SERVICE_COMMANDS:
        m = pat.match(s)
        if m:
            if service == "fcast":            # a place name keeps its spelling
                return service, (m.group(1) or "").strip()
            query = ((m.group(1) or "").upper() if m.groups() else service)
            return service, query
    return None

def is_service_command(text: Optional[str]) -> bool:
    """Return True if the text matches any known service-command pattern."""
    if not text:
        return False
    s = str(text)
    for pat in SERVICE_COMMAND_PATTERNS:
        if pat.match(s):
            return True
    return False


def fetch_metar_text(icao: str, timeout_sec: int = 8) -> Optional[str]:
    """Fetch latest METAR for ICAO (e.g. EFHK). Returns the METAR line or None."""
    icao = (icao or "").strip().upper()
    if not re.fullmatch(r"[A-Z]{4}", icao):
        return None
    url = METAR_BASE_URL.format(icao=icao)
    try:
        req = urllib.request.Request(url, headers={"User-Agent": "MeshtasticGateway/1.0"})
        with urllib.request.urlopen(req, timeout=timeout_sec) as resp:
            data = resp.read().decode("utf-8", errors="replace")
    except Exception:
        return None

    lines = [ln.strip() for ln in data.splitlines() if ln.strip()]
    if not lines:
        return None
    metar = lines[1] if len(lines) >= 2 else lines[0]
    return metar.strip()


def compact_metar(metar: str, icao: str) -> str:
    """Remove some unnecessary parts and keep message short."""
    s = (metar or "").strip()
    if not s:
        return ""
    s = re.sub(r"=\s*$", "", s).strip()
    icao = (icao or "").strip().upper()
    if icao and s.upper().startswith(icao + " "):
        s = s[len(icao):].lstrip()
    if s.upper().startswith("METAR "):
        s = s[6:].lstrip()
    if len(s) > 200:
        s = s[:200].rstrip() + "…"
    return s

def fetch_taf_text(icao: str, timeout_sec: int = 8) -> Optional[str]:
    """Fetch latest TAF for ICAO (e.g. EFHK). Returns the raw TAF body
    (without the leading 'YYYY/MM/DD HH:MM' timestamp line and with
    multiline forecasts collapsed to a single line) or None on failure."""
    icao = (icao or "").strip().upper()
    if not re.fullmatch(r"[A-Z]{4}", icao):
        return None
    url = TAF_BASE_URL.format(icao=icao)
    try:
        req = urllib.request.Request(url, headers={"User-Agent": "MeshtasticGateway/1.0"})
        with urllib.request.urlopen(req, timeout=timeout_sec) as resp:
            data = resp.read().decode("utf-8", errors="replace")
    except Exception:
        return None

    lines = [ln.strip() for ln in data.splitlines() if ln.strip()]
    if not lines:
        return None
    # First line is the issue timestamp "YYYY/MM/DD HH:MM"; drop it.
    if re.match(r"^\d{4}/\d{2}/\d{2}\s+\d{2}:\d{2}$", lines[0]):
        body_lines = lines[1:]
    else:
        body_lines = lines
    if not body_lines:
        return None
    # Collapse continuation lines (BECMG/TEMPO blocks etc.) into one line.
    body = " ".join(part.strip() for part in body_lines if part.strip())
    body = re.sub(r"\s+", " ", body).strip()
    return body or None


def compact_taf(taf: str, icao: str) -> str:
    """Strip the 'TAF EFHK' prefix to save bytes (the user already knows
    the airport from their query) but keep the ddhhmmZ issuance timestamp
    that follows it. Truncate to TAF_MAX_LEN chars with an ellipsis."""
    s = (taf or "").strip()
    if not s:
        return ""
    s = re.sub(r"=\s*$", "", s).strip()
    icao = (icao or "").strip().upper()
    # Drop a leading "TAF " or "TAF AMD " / "TAF COR ".
    s = re.sub(r"^TAF(?:\s+(?:AMD|COR))?\s+", "", s, flags=re.IGNORECASE)
    # Drop the ICAO that immediately follows the keyword.
    if icao and s.upper().startswith(icao + " "):
        s = s[len(icao):].lstrip()
    if len(s) > TAF_MAX_LEN:
        s = s[:TAF_MAX_LEN].rstrip() + "…"
    return s


def fetch_solar_data(timeout_sec: int = 10) -> Optional[Dict[str, str]]:
    """Fetch hamqsl solar XML and return a dict of the relevant tag values.
    Values are stripped of whitespace; tags whose value is "No Report" or
    empty are omitted. Returns None on transport failure."""
    try:
        req = urllib.request.Request(SOLAR_BASE_URL, headers={"User-Agent": "MeshtasticGateway/1.0"})
        with urllib.request.urlopen(req, timeout=timeout_sec) as resp:
            data = resp.read().decode("utf-8", errors="replace")
    except Exception:
        return None

    # Tags we care about. The hamqsl XML uses these names verbatim.
    wanted = (
        "solarflux", "sunspots", "xray",
        "aindex", "kindex", "aurora",
        "magneticfield", "solarwind",
        "protonflux", "electonflux",
    )
    out: Dict[str, str] = {}
    for tag in wanted:
        m = re.search(r"<" + tag + r">\s*([^<]+?)\s*</" + tag + r">",
                      data, flags=re.IGNORECASE)
        if not m:
            continue
        val = m.group(1).strip()
        if not val or val.lower() == "no report":
            continue
        out[tag] = val
    return out or None


def compact_solar(data: Optional[Dict[str, str]]) -> str:
    """Build a compact one-line propagation summary from hamqsl XML data.
    Field order (only included when present):
      SFI SN X A K AU BZE SW Pf Ef"""
    if not data:
        return ""
    parts: List[str] = []
    def add(label: str, key: str) -> None:
        v = data.get(key)
        if v:
            parts.append(f"{label} {v}")
    add("SFI", "solarflux")
    add("SN",  "sunspots")
    add("X",   "xray")
    add("A",   "aindex")
    add("K",   "kindex")
    add("AU",  "aurora")
    add("BZE", "magneticfield")
    add("SW",  "solarwind")
    add("Pf",  "protonflux")
    add("Ef",  "electonflux")
    s = " ".join(parts)
    if len(s) > SOLAR_MAX_LEN:
        s = s[:SOLAR_MAX_LEN].rstrip() + "…"
    return s


WSPR_MAX_LEN = 220
_WSPR_BANDS = {1: "160m", 3: "80m", 5: "60m", 7: "40m", 10: "30m", 14: "20m",
               18: "17m", 21: "15m", 24: "12m", 28: "10m", 50: "6m"}


def _http_get_json(url: str, timeout_sec: int = 10) -> Optional[Any]:
    try:
        req = urllib.request.Request(url, headers={"User-Agent": "MeshtasticGateway/1.0"})
        with urllib.request.urlopen(req, timeout=timeout_sec) as resp:
            return json.loads(resp.read().decode("utf-8", errors="replace"))
    except Exception:
        return None


def _n(v: Any) -> str:
    """Compact whole number for the reply: 118.5 -> "118"."""
    try:
        return str(int(round(float(v))))
    except Exception:
        return "?"


def wspr_compare(live_n: Optional[float], prof_hour: Optional[Dict[str, Any]]) -> Optional[Tuple[str, Dict[str, Any]]]:
    """Compare the live reporter count with one hour of the typical-day profile.
    ABOVE > p75, BELOW < p25, else SAME; a difference smaller than
    max(2, sqrt(median)) also counts as SAME (small numbers at night), the
    same rule WSPR Logger uses for its own verdict."""
    if live_n is None or not isinstance(prof_hour, dict):
        return None
    med, p25, p75 = prof_hour.get("median"), prof_hour.get("p25"), prof_hour.get("p75")
    if med is None or p25 is None or p75 is None:
        return None
    if live_n > p75:
        v = "ABOVE"
    elif live_n < p25:
        v = "BELOW"
    else:
        v = "SAME"
    if v != "SAME" and abs(live_n - med) < max(2.0, math.sqrt(max(float(med), 1.0))):
        v = "SAME"
    return v, {"median": med, "p25": p25, "p75": p75}


def wspr_condition(n: Optional[float]) -> str:
    """Propagation level from the number of reporters, same scale as the
    WSPR Logger Propagation card (getPropCondition in static/js/live.js)."""
    n = n or 0
    if n <= 5:
        return "Very low"
    if n <= 10:
        return "Low"
    if n <= 20:
        return "Normal"
    if n <= 40:
        return "Good"
    if n <= 60:
        return "Very good"
    if n <= 100:
        return "Extremely good"
    return "Exceptional"


def build_wspr_reply(latest: Optional[Dict[str, Any]], typical: Optional[Dict[str, Any]],
                     now: Optional[datetime] = None, days: int = 7) -> str:
    """One-packet WSPR propagation summary from WSPR Logger's /api/latest and
    /api/typical_day JSON. Follows the WSPR Logger Propagation card:
      - wspr.live down             -> "wspr.live unreachable"
      - no spot within 60 minutes  -> "No propagation" ("... or TX Fail" when
                                      the band is usually open at this hour)
      - otherwise                  -> level (Very low .. Exceptional, "& DX"
                                      with 2+ stations beyond 6000 km), the
                                      60-minute count and the comparison with
                                      the typical day.
    Pure function (no network) so it can be tested."""
    if not isinstance(latest, dict):
        return "WSPR data unavailable"
    now = now or datetime.now(timezone.utc)
    hhmm = now.strftime("%H:%MZ")
    spot = latest.get("spot") or {}
    prop = latest.get("prop") or {}
    band = _WSPR_BANDS.get(spot.get("band"), f"{spot.get('band')}MHz" if spot.get("band") else "")
    head = " ".join(f"WSPR {band} {hhmm}:".split())
    muf = latest.get("muf")
    muf_s = f" MUF {float(muf):.1f}" if isinstance(muf, (int, float)) else ""

    def done(text: str) -> str:
        text = " ".join(text.split())
        return text if len(text) <= WSPR_MAX_LEN else text[:WSPR_MAX_LEN].rstrip() + "…"

    if latest.get("wspr_down"):
        return done(f"{head} wspr.live unreachable, no live data.{muf_s}")

    ts = spot.get("timestamp") or ""
    age_min = None
    try:
        t = datetime.strptime(ts, "%Y-%m-%d %H:%M:%S").replace(tzinfo=timezone.utc)
        age_min = (now - t).total_seconds() / 60.0
    except Exception:
        pass
    loc = spot.get("tx_loc") or ""
    live_n = prop.get("live_n")
    n = live_n if isinstance(live_n, (int, float)) else spot.get("reporter_count")

    # Nobody has heard the transmitter in the last hour (same 1 h rule as the
    # WSPR Logger page): "No propagation", or "... or TX Fail" when the band
    # is normally open at this hour.
    if age_min is None or age_min > 60 or not n:
        suspect = bool(prop.get("tx_suspect") or prop.get("busy_now"))
        state = "No propagation or TX Fail" if suspect else "No propagation"
        last = ""
        if ts:
            last = (f" Last spot {ts[11:16]}Z {loc} {spot.get('reporter_count', '?')} rptr"
                    f" DX {spot.get('max_distance', '?')}km.")
        usual = prop.get("usual_now")
        usual_s = f" Usually {_n(usual)} rptr now." if suspect and isinstance(usual, (int, float)) and usual > 0 else ""
        return done(f"{head} {state}.{last}{usual_s}{muf_s}")

    dx6 = latest.get("dx6") if isinstance(latest.get("dx6"), int) else 0
    level = wspr_condition(n) + (" & DX" if dx6 >= 2 else "")
    dx_s = f" ({dx6} >6000km)" if dx6 else ""

    if prop.get("tx_suspect"):
        cmp_s = "no reports 20 min, TX off?"
    elif prop.get("warming"):
        cmp_s = "TX back on, compared after 1h"
    else:
        cmp_s = f"{days}d typ n/a"
        prof = typical.get("profile") if isinstance(typical, dict) else None
        if isinstance(prof, list) and len(prof) > now.hour:
            c = wspr_compare(float(n), prof[now.hour])
            if c:
                v, r = c
                cmp_s = f"{days}d typ {_n(r['median'])} ({_n(r['p25'])}-{_n(r['p75'])}) {v}"
    return done(f"{head} {level}. {_n(n)} rptr/60m{dx_s}, {cmp_s}.{muf_s} Loc {loc}".replace("?.", "?"))


def _reply_wspr(_query: str) -> str:
    base = (WSPR_API_BASE or "").rstrip("/")
    if not base:
        return "WSPR service not configured"
    latest = _http_get_json(f"{base}/api/latest")
    if latest is None:
        return "WSPR data unavailable"
    typical = _http_get_json(f"{base}/api/typical_day?days={int(WSPR_TYPICAL_DAYS)}", timeout_sec=15)
    return build_wspr_reply(latest, typical, days=int(WSPR_TYPICAL_DAYS))


def _reply_metar(icao: str) -> str:
    m = fetch_metar_text(icao)
    return compact_metar(m, icao) if m else f"No METAR for {icao}"


def _reply_taf(icao: str) -> str:
    t = fetch_taf_text(icao)
    return compact_taf(t, icao) if t else f"No TAF for {icao}"


def _reply_solar(_query: str) -> str:
    d = fetch_solar_data()
    return compact_solar(d) if d else "Solar data unavailable"


# -------------------------
# FMI forecast ("cmd fcast PLACE" / "cmd fcast")
# -------------------------
# Finnish Meteorological Institute open data (free, no key): the edited point
# forecast for a place name, or for coordinates. Summarised to three days in
# Finnish time, one short line each: temperature range, weather, precipitation
# and the strongest wind. Answers are cached for 30 minutes per place.
FMI_WFS_URL = "https://opendata.fmi.fi/wfs"
FMI_FORECAST_QUERY = "fmi::forecast::edited::weather::scandinavia::point::simple"
FMI_PARAMS = ("Temperature", "WindSpeedMS", "WindDirection", "Precipitation1h", "WeatherSymbol3")
FMI_CACHE_SEC = 1800
FMI_CACHE_MAX = 200
FMI_DAYS = 3
_FMI_CACHE: Dict[str, Tuple[float, str]] = {}
_FMI_CACHE_LOCK = threading.Lock()

# FMI WeatherSymbol3 -> a short word. Higher "weight" wins as the day's weather.
_FMI_SYMBOLS = {
    1: ("clear", 1), 2: ("partly cloudy", 2), 3: ("cloudy", 3),
    21: ("light showers", 5), 22: ("showers", 6), 23: ("heavy showers", 7),
    31: ("light rain", 5), 32: ("rain", 6), 33: ("heavy rain", 7),
    41: ("light snow showers", 5), 42: ("snow showers", 6), 43: ("heavy snow showers", 7),
    51: ("light snow", 5), 52: ("snow", 6), 53: ("heavy snow", 7),
    61: ("thunder", 8), 62: ("heavy thunder", 9), 63: ("thunder", 8), 64: ("heavy thunder", 9),
    71: ("light sleet showers", 5), 72: ("sleet showers", 6), 73: ("heavy sleet showers", 7),
    81: ("light sleet", 5), 82: ("sleet", 6), 83: ("heavy sleet", 7),
    91: ("fog", 4), 92: ("fog", 4),
}
_COMPASS = ("N", "NE", "E", "SE", "S", "SW", "W", "NW")

try:
    from zoneinfo import ZoneInfo
    _FI_TZ = ZoneInfo("Europe/Helsinki")
except Exception:          # very old Python: the Pi's own time zone
    _FI_TZ = None


def _fi_local(ts: int) -> datetime:
    return datetime.fromtimestamp(ts, _FI_TZ) if _FI_TZ else datetime.fromtimestamp(ts).astimezone()


def fetch_fmi_forecast(place: Optional[str] = None, latlon: Optional[Tuple[float, float]] = None,
                       hours: int = 96, timeout_sec: int = 15) -> Tuple[Optional[Dict[int, Dict[str, float]]], str]:
    """Hourly forecast {epoch: {param: value}} and "" -- or (None, reason)."""
    now = utc_ts()
    q = {
        "service": "WFS", "version": "2.0.0", "request": "getFeature",
        "storedquery_id": FMI_FORECAST_QUERY, "parameters": ",".join(FMI_PARAMS), "timestep": "60",
        "starttime": datetime.fromtimestamp(now - now % 3600, timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "endtime": datetime.fromtimestamp(now + hours * 3600, timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
    }
    if latlon:
        q["latlon"] = f"{latlon[0]:.4f},{latlon[1]:.4f}"
    else:
        q["place"] = place or ""
    url = FMI_WFS_URL + "?" + urllib.parse.urlencode(q)
    try:
        req = urllib.request.Request(url, headers={"User-Agent": "MeshtasticGateway/1.0"})
        with urllib.request.urlopen(req, timeout=timeout_sec) as resp:
            data = resp.read()
    except urllib.error.HTTPError as e:
        body = ""
        try:
            body = e.read().decode("utf-8", errors="replace")
        except Exception:
            pass
        if "No locations found" in body or "not found" in body.lower():
            return None, "notfound"
        return None, f"FMI error {e.code}"
    except Exception as e:
        return None, f"FMI not reachable ({e.__class__.__name__})"
    try:
        return parse_fmi_simple(data), ""
    except Exception as e:          # not the XML we expect (e.g. an error page)
        return None, f"FMI answer not understood ({e.__class__.__name__})"


def parse_fmi_simple(xml_bytes: bytes) -> Dict[int, Dict[str, float]]:
    import xml.etree.ElementTree as ET
    ns = {"BsWfs": "http://xml.fmi.fi/schema/wfs/2.0"}
    out: Dict[int, Dict[str, float]] = {}
    root = ET.fromstring(xml_bytes)
    for el in root.iter("{http://xml.fmi.fi/schema/wfs/2.0}BsWfsElement"):
        t = el.findtext("BsWfs:Time", default="", namespaces=ns)
        name = el.findtext("BsWfs:ParameterName", default="", namespaces=ns)
        val = el.findtext("BsWfs:ParameterValue", default="", namespaces=ns)
        try:
            ts = int(datetime.strptime(t, "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=timezone.utc).timestamp())
            v = float(val)
        except (ValueError, TypeError):
            continue
        if v != v:            # NaN: no value
            continue
        out.setdefault(ts, {})[name] = v
    return out


def summarize_fmi(hourly: Dict[int, Dict[str, float]], now: Optional[int] = None,
                  days: int = FMI_DAYS) -> List[str]:
    """One short line per day: 'Sat -3..-1°C snow 2mm NW 6m/s'. Days in Finnish time;
    after 18:00 the forecast starts from tomorrow."""
    now = utc_ts() if now is None else now
    loc_now = _fi_local(now)
    first = loc_now.date() if loc_now.hour < 18 else (loc_now + timedelta(days=1)).date()
    by_day: Dict[Any, List[Tuple[int, Dict[str, float]]]] = {}
    for ts in sorted(hourly):
        d = _fi_local(ts).date()
        by_day.setdefault(d, []).append((ts, hourly[ts]))
    lines = []
    for i in range(days):
        d = first + timedelta(days=i)
        rows = by_day.get(d, [])
        if not rows:
            continue
        temps = [r["Temperature"] for _, r in rows if "Temperature" in r]
        rain = sum(r.get("Precipitation1h", 0) or 0 for _, r in rows)
        wind = [(r["WindSpeedMS"], r.get("WindDirection")) for _, r in rows if "WindSpeedMS" in r]
        # Weather: the most significant symbol in daytime (07-21), else any time.
        day_syms = [int(r["WeatherSymbol3"]) for ts, r in rows
                    if "WeatherSymbol3" in r and 7 <= _fi_local(ts).hour <= 21] or \
                   [int(r["WeatherSymbol3"]) for _, r in rows if "WeatherSymbol3" in r]
        weather = ""
        if day_syms:
            counts: Dict[int, int] = {}
            for sy in day_syms:
                counts[sy] = counts.get(sy, 0) + 1
            # precipitation that lasts at least 2 hours beats cloud cover; otherwise the commonest sky
            wet = [sy for sy, n in counts.items() if _FMI_SYMBOLS.get(sy, ("", 0))[1] >= 5 and n >= 2]
            pick = max(wet, key=lambda sy: (_FMI_SYMBOLS[sy][1], counts[sy])) if wet else \
                max(counts, key=lambda sy: (counts[sy], -sy))
            weather = _FMI_SYMBOLS.get(pick, ("", 0))[0]
        parts = [_fi_local(rows[0][0]).strftime("%a")]
        if temps:
            lo, hi = round(min(temps)), round(max(temps))
            parts.append(f"{lo}..{hi}°C" if lo != hi else f"{lo}°C")
        if weather:
            parts.append(weather)
        if rain >= 0.1:
            parts.append(f"{rain:.1f}mm" if rain < 10 else f"{rain:.0f}mm")
        if wind:
            sp, dr = max(wind, key=lambda w: w[0])
            parts.append((f"{_COMPASS[int(((dr % 360) + 22.5) // 45) % 8]} " if dr is not None else "") +
                         f"{round(sp)}m/s")
        lines.append(" ".join(parts))
    return lines


def _reply_fcast(query: str) -> str:
    """query: a place name, or '@lat,lon' for a node's own position."""
    q = (query or "").strip()
    latlon = None
    label = q
    if q.startswith("@"):
        try:
            a, b = q[1:].split("#")[0].split(",")
            latlon = (float(a), float(b))
            label = "the gateway" if q.endswith("#gw") else "your position"
        except ValueError:
            latlon = None
    if not latlon and not q:
        return "Fcast: send cmd fcast PLACE, e.g. cmd fcast Vantaa (or share your position)."
    key = q.lower()
    with _FMI_CACHE_LOCK:
        hit = _FMI_CACHE.get(key)
        if hit and time.time() - hit[0] < FMI_CACHE_SEC:
            return hit[1]
    hourly, err = fetch_fmi_forecast(place=None if latlon else q, latlon=latlon)
    if err == "notfound":
        return f"Fcast: place '{q}' not found. Try e.g. cmd fcast Vantaa"
    if err or not hourly:
        return f"Fcast: forecast unavailable ({err or 'no data'})."
    lines = summarize_fmi(hourly)
    if not lines:
        return "Fcast: forecast unavailable (no data)."
    name = label if latlon else " ".join(w[:1].upper() + w[1:] for w in label.split())
    reply = fit_text(f"Fcast {name} (FMI): " + " | ".join(lines))     # FMI open data, CC BY 4.0
    with _FMI_CACHE_LOCK:
        now_f = time.time()
        for k in [k for k, v in _FMI_CACHE.items() if now_f - v[0] >= FMI_CACHE_SEC]:
            _FMI_CACHE.pop(k, None)             # places whose answer is too old to use anyway
        if len(_FMI_CACHE) >= FMI_CACHE_MAX:
            _FMI_CACHE.clear()
        _FMI_CACHE[key] = (now_f, reply)
    return reply


def ping_reply(packet: Dict[str, Any], gw_short: str) -> str:
    """Reply to "cmd ping": how the gateway heard the request."""
    hs, hl = packet.get("hopStart"), packet.get("hopLimit")
    snr, rssi = packet.get("rxSnr"), packet.get("rxRssi")
    try:
        hops = int(hs) - int(hl) if hs is not None and hl is not None else None
    except (TypeError, ValueError):
        hops = None
    if hops is not None and hops < 0:      # fields that do not fit together: unknown
        hops = None
    sig = []
    if snr is not None:
        sig.append(f"SNR {float(snr):g} dB")
    if rssi is not None:
        sig.append(f"RSSI {int(rssi)} dBm")
    sig_s = ", ".join(sig) if sig else "no signal values"
    who = f"Pong from {gw_short}" if gw_short else "Pong"
    if hops == 0:
        return f"{who}: heard you direct, {sig_s}."
    if hops is not None:
        return f"{who}: heard you via {hops} hop{'s' if hops != 1 else ''}; last hop {sig_s} (the relay)."
    return f"{who}: heard you, hops unknown, {sig_s}."



SERVICE_REPLY_BUILDERS = {
    "fcast": _reply_fcast,
    "metar": _reply_metar,
    "taf": _reply_taf,
    "solar": _reply_solar,
    "wspr": _reply_wspr,
}
SERVICE_QUEUE_MAX = 50
# Flood protection: the same command from the same node is answered at most
# once a minute, and one node gets at most 6 answers in 10 minutes. Requests
# over the limit get no reply (no airtime) and are logged as "limited".
SERVICE_COOLDOWN_SEC = 60
SERVICE_NODE_MAX = 6
SERVICE_NODE_WINDOW_SEC = 600
_SERVICE_RECENT: Dict[str, List[Tuple[float, str]]] = {}     # sender -> [(time, service)]
_SERVICE_RECENT_LOCK = threading.Lock()


def service_rate_ok(sender_id: str, service: str, now: Optional[float] = None) -> bool:
    """True when a reply to this node is allowed now (and counts it)."""
    now = time.time() if now is None else now
    with _SERVICE_RECENT_LOCK:
        for k in [k for k, v in _SERVICE_RECENT.items() if not v or now - v[-1][0] > SERVICE_NODE_WINDOW_SEC]:
            _SERVICE_RECENT.pop(k, None)
        recent = [(t, svc) for t, svc in _SERVICE_RECENT.get(sender_id, []) if now - t < SERVICE_NODE_WINDOW_SEC]
        if any(svc == service and now - t < SERVICE_COOLDOWN_SEC for t, svc in recent):
            _SERVICE_RECENT[sender_id] = recent
            return False
        if len(recent) >= SERVICE_NODE_MAX:
            _SERVICE_RECENT[sender_id] = recent
            return False
        recent.append((now, service))
        _SERVICE_RECENT[sender_id] = recent
        return True

# The services shown on the Services page, each with its own on/off switch
# (setting "svc_<name>_enabled", "1" when missing). A service answers only when
# both the master switch (METAR_ENABLED_KEY, kept for older databases) and its
# own switch are on. "cmd help" is not a service of its own: it always answers
# with the list of the services that are on.
SERVICES: List[Dict[str, str]] = [
    {"name": "metar", "label": "METAR", "icon": "bi-cloud-sun", "command": "wx <ICAO>", "example": "wx EFHK",
     "description": "The latest weather observation of any airport by its four-letter ICAO code.",
     "source": "NOAA TGFTP", "help": "wx ICAO"},
    {"name": "taf", "label": "TAF", "icon": "bi-cloud-drizzle", "command": "taf <ICAO>", "example": "taf EFHK",
     "description": "The latest aerodrome forecast, cut to one packet.",
     "source": "NOAA TGFTP", "help": "taf ICAO"},
    {"name": "solar", "label": "Solar", "icon": "bi-sun", "command": "cmd solar", "example": "cmd solar",
     "description": "Solar flux, sunspots, X-ray, A and K index, aurora, Bz, solar wind and particle flux.",
     "source": "hamqsl.com", "help": "cmd solar"},
    {"name": "wspr", "label": "WSPR", "icon": "bi-broadcast", "command": "cmd wspr", "example": "cmd wspr",
     "description": "20 m propagation of the OH2GAX WSPR beacon: level, stations in 60 min, and ABOVE / SAME / BELOW the typical day.",
     "source": "OH2GAX WSPR Logger", "help": "cmd wspr"},
    {"name": "trace", "label": "Traceroute", "icon": "bi-signpost-split", "command": "cmd trace", "example": "cmd trace",
     "description": "A traceroute from the gateway back to the asking node; the route both ways is sent when the answer arrives.",
     "source": "the mesh", "help": "cmd trace"},
    {"name": "ping", "label": "Ping", "icon": "bi-reception-4", "command": "cmd ping", "example": "cmd ping",
     "description": "A signal report: whether the gateway heard the node directly (with SNR and RSSI) or via how many hops.",
     "source": "the gateway's radio", "help": "cmd ping"},
    {"name": "fcast", "label": "Forecast", "icon": "bi-cloud-sun-fill", "command": "cmd fcast <place>", "example": "cmd fcast Vantaa",
     "description": "A three-day weather forecast for a place in Finland or nearby (by name), or without a place for the asking node's own position.",
     "source": "Finnish Meteorological Institute (FMI) open data, CC BY 4.0", "help": "cmd fcast PLACE"},
]
SERVICE_NAMES = [x["name"] for x in SERVICES]


def _on(v: Optional[str]) -> bool:
    return str(v or "").strip().lower() in ("1", "true", "yes", "on")


# Debug buffer
# -------------------------
@dataclass
class DebugEntry:
    ts: int
    from_id: str
    typ: str
    text: str

DEBUG_LOCK = threading.Lock()
DEBUG_BUFFER: deque[DebugEntry] = deque(maxlen=DEBUG_BUFFER_MAX)

# Prevent duplicate logging if both on_any_packet and on_text fire for same packet id


def debug_add(packet: Dict[str, Any]) -> None:
    try:
        entry = DebugEntry(ts=utc_ts(),
                           from_id=str(packet.get("fromId") or ""),
                           typ=packet_type(packet),
                           text=pretty_packet(packet))
    except Exception:
        entry = DebugEntry(ts=utc_ts(), from_id="", typ="other", text=str(packet))
    with DEBUG_LOCK:
        DEBUG_BUFFER.appendleft(entry)

def debug_clear() -> None:
    with DEBUG_LOCK:
        DEBUG_BUFFER.clear()

def debug_filtered(n: int, typ: str, node_id: str) -> List[DebugEntry]:
    n = max(1, min(n, DEBUG_BUFFER_MAX))
    t = (typ or "all").strip().lower()
    node_id = (node_id or "").strip()
    with DEBUG_LOCK:
        entries = list(DEBUG_BUFFER)
    out: List[DebugEntry] = []
    for e in entries:
        if t != "all" and e.typ != t:
            continue
        if node_id and e.from_id != node_id:
            continue
        out.append(e)
        if len(out) >= n:
            break
    return out

# -------------------------
# Database layer
# -------------------------
DB_LOCK = threading.Lock()

def db_connect() -> sqlite3.Connection:
    conn = sqlite3.connect(DB_PATH, check_same_thread=False)
    conn.execute("PRAGMA journal_mode=WAL;")
    conn.execute("PRAGMA synchronous=NORMAL;")
    return conn

def _col_exists(cur: sqlite3.Cursor, table: str, col: str) -> bool:
    cur.execute(f"PRAGMA table_info({table});")
    return any(r[1] == col for r in cur.fetchall())

def init_db(conn: sqlite3.Connection) -> None:
    with DB_LOCK:
        cur = conn.cursor()
        cur.execute("""
        CREATE TABLE IF NOT EXISTS messages (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            ts INTEGER NOT NULL,
            ts_iso TEXT NOT NULL,
            direction TEXT NOT NULL,
            from_id TEXT,
            to_id TEXT,
            from_num INTEGER,
            to_num INTEGER,
            channel INTEGER,
            channel_name TEXT,
            text TEXT,
            rx_rssi REAL,
            rx_snr REAL,
            hop_limit INTEGER,
            hop_start INTEGER,
            want_ack INTEGER,
            packet_id INTEGER,
            raw_json TEXT,
            is_read INTEGER DEFAULT 0
        );
        """)
        cur.execute("CREATE INDEX IF NOT EXISTS idx_messages_ts ON messages(ts);")
        cur.execute("CREATE INDEX IF NOT EXISTS idx_messages_dir_ts ON messages(direction, ts);")
        cur.execute("CREATE INDEX IF NOT EXISTS idx_messages_from ON messages(from_id, ts);")
        cur.execute("CREATE INDEX IF NOT EXISTS idx_messages_to ON messages(to_id, ts);")

        cur.execute("""
        CREATE TABLE IF NOT EXISTS outbox (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            created_ts INTEGER NOT NULL,
            created_ts_iso TEXT NOT NULL,
            status TEXT NOT NULL,
            to_id TEXT,
            channel INTEGER,
            channel_name TEXT,
            text TEXT NOT NULL,
            tries INTEGER NOT NULL DEFAULT 0,
            last_error TEXT
        );
        """)
        cur.execute("CREATE INDEX IF NOT EXISTS idx_outbox_status ON outbox(status, created_ts);")

        cur.execute("""
        CREATE TABLE IF NOT EXISTS nodes (
            node_id TEXT PRIMARY KEY,
            node_num INTEGER,
            long_name TEXT,
            short_name TEXT,
            hw_model TEXT,
            macaddr TEXT,
            last_seen_ts INTEGER,
            last_seen_iso TEXT,
            last_rssi REAL,
            last_snr REAL,
            last_lat REAL,
            last_lon REAL,
            last_alt REAL,
            last_pos_ts INTEGER,
            last_pos_iso TEXT,
            last_hops INTEGER
        );
        """)
        cur.execute("CREATE INDEX IF NOT EXISTS idx_nodes_last_seen ON nodes(last_seen_ts);")

        cur.execute("""
        CREATE TABLE IF NOT EXISTS settings (
                key TEXT PRIMARY KEY,
                value TEXT
            )
            """
        )

        cur.execute(
            """
            CREATE TABLE IF NOT EXISTS positions (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            node_id TEXT NOT NULL,
            ts INTEGER NOT NULL,
            ts_iso TEXT NOT NULL,
            lat REAL NOT NULL,
            lon REAL NOT NULL,
            alt REAL
        );
        """)
        cur.execute("CREATE INDEX IF NOT EXISTS idx_positions_node_ts ON positions(node_id, ts);")

        # migrations for older DBs
        for col, typ in [
            ("last_lat", "REAL"),
            ("last_lon", "REAL"),
            ("last_alt", "REAL"),
            ("last_pos_ts", "INTEGER"),
            ("last_pos_iso", "TEXT"),
            ("last_hops", "INTEGER"),
        ]:
            if not _col_exists(cur, "nodes", col):
                try:
                    cur.execute(f"ALTER TABLE nodes ADD COLUMN {col} {typ};")
                except Exception:
                    pass

        # Statistics: when a node was heard for the first time. Nodes known before
        # this column existed keep NULL ("before the statistics began").
        if not _col_exists(cur, "nodes", "first_seen_ts"):
            try:
                cur.execute("ALTER TABLE nodes ADD COLUMN first_seen_ts INTEGER;")
            except Exception as e:
                print(f"[DB] first_seen_ts: {e}")
        cur.execute("CREATE TABLE IF NOT EXISTS settings (key TEXT PRIMARY KEY, value TEXT)")
        cur.execute("INSERT OR IGNORE INTO settings(key, value) VALUES('stats_since_ts', ?)", (str(utc_ts()),))

        # Signal of the last packet heard DIRECTLY (0 hops) from each node. The
        # last_rssi/last_snr columns describe the last hop, which for a relayed
        # packet is the relay, not the node.
        if not _col_exists(cur, "nodes", "direct_ts"):
            try:
                for col, typ in (("direct_rssi", "REAL"), ("direct_snr", "REAL"), ("direct_ts", "INTEGER")):
                    if not _col_exists(cur, "nodes", col):
                        cur.execute(f"ALTER TABLE nodes ADD COLUMN {col} {typ};")
                # one-time fill from earlier messages that were heard directly
                cur.execute("""
                UPDATE nodes SET
                  direct_ts   = (SELECT m.ts FROM messages m WHERE m.from_id = nodes.node_id AND m.direction = 'in'
                                   AND m.hop_start IS NOT NULL AND m.hop_start = m.hop_limit AND m.rx_rssi IS NOT NULL
                                 ORDER BY m.ts DESC LIMIT 1),
                  direct_rssi = (SELECT m.rx_rssi FROM messages m WHERE m.from_id = nodes.node_id AND m.direction = 'in'
                                   AND m.hop_start IS NOT NULL AND m.hop_start = m.hop_limit AND m.rx_rssi IS NOT NULL
                                 ORDER BY m.ts DESC LIMIT 1),
                  direct_snr  = (SELECT m.rx_snr FROM messages m WHERE m.from_id = nodes.node_id AND m.direction = 'in'
                                   AND m.hop_start IS NOT NULL AND m.hop_start = m.hop_limit AND m.rx_rssi IS NOT NULL
                                 ORDER BY m.ts DESC LIMIT 1)
                """)
                # nodes whose latest packet was direct: their current values are direct ones
                cur.execute("""
                UPDATE nodes SET direct_rssi = last_rssi, direct_snr = last_snr, direct_ts = last_seen_ts
                WHERE last_hops = 0 AND last_rssi IS NOT NULL
                  AND (direct_ts IS NULL OR direct_ts < last_seen_ts)
                """)
            except Exception as e:
                print(f"[DB] direct-signal migration: {e}")

        # Position history used to keep the newest 2000 rows per node and stored the
        # same fix again on every reconnect (node DB seeding). Remove those duplicates
        # once; insert_position() skips them from now on.
        cur.execute("CREATE TABLE IF NOT EXISTS settings (key TEXT PRIMARY KEY, value TEXT)")
        if not cur.execute("SELECT 1 FROM settings WHERE key='positions_dedup_v1'").fetchone():
            try:
                cur.execute("""
                DELETE FROM positions WHERE id NOT IN (
                    SELECT MIN(id) FROM positions GROUP BY node_id, ts)
                """)
                if cur.rowcount:
                    print(f"[DB] removed {cur.rowcount} duplicate position rows")
                cur.execute("INSERT OR REPLACE INTO settings(key, value) VALUES('positions_dedup_v1', '1')")
            except Exception as e:
                print(f"[DB] position dedup: {e}")

        # Links between nodes (who hears whom), see link_upsert()
        cur.execute("""
        CREATE TABLE IF NOT EXISTS links (
            a TEXT NOT NULL, b TEXT NOT NULL, source TEXT NOT NULL,
            snr REAL, ts INTEGER NOT NULL,
            PRIMARY KEY (a, b, source)
        )""")
        cur.execute("CREATE INDEX IF NOT EXISTS idx_links_ts ON links(ts)")

        # Who passed a node's packets on to the gateway, per day: relayer is a
        # node ID, "=" (heard directly), "?xx" (relay byte xx, not one known
        # node) or "?" (hops > 0 but no relay byte reported).
        cur.execute("""
        CREATE TABLE IF NOT EXISTS relays (
            src TEXT NOT NULL, relayer TEXT NOT NULL, day INTEGER NOT NULL,
            n INTEGER NOT NULL DEFAULT 0, n1 INTEGER NOT NULL DEFAULT 0,
            last_ts INTEGER, last_snr REAL,
            PRIMARY KEY (src, relayer, day)
        ) WITHOUT ROWID""")
        cur.execute("CREATE INDEX IF NOT EXISTS idx_relays_relayer ON relays(relayer, day)")

        # migrate channel_name onto messages/outbox for older DBs
        for tbl in ("messages", "outbox"):
            if not _col_exists(cur, tbl, "channel_name"):
                try:
                    cur.execute(f"ALTER TABLE {tbl} ADD COLUMN channel_name TEXT;")
                except Exception:
                    pass

        # migrate is_read onto messages for older DBs; mark existing inbox
        # rows as already read so the user isn't flooded with stale unreads.
        if not _col_exists(cur, "messages", "is_read"):
            try:
                cur.execute("ALTER TABLE messages ADD COLUMN is_read INTEGER DEFAULT 0;")
                cur.execute("UPDATE messages SET is_read = 1 WHERE direction = 'in';")
            except Exception:
                pass
        cur.execute("CREATE INDEX IF NOT EXISTS idx_messages_is_read ON messages(is_read, direction);")

        # ACK tracking on outbox
        for col, typ in [
            ("packet_id",   "INTEGER"),
            ("ack_status",  "TEXT"),
            ("ack_ts",      "INTEGER"),
            ("ack_ts_iso",  "TEXT"),
            ("sent_ts",     "INTEGER"),
            ("sent_ts_iso", "TEXT"),
            ("ack_hops",    "INTEGER"),   # hops the end-to-end ACK travelled back
            ("ack_rssi",    "REAL"),      # signal of the ACK's last hop
            ("ack_snr",     "REAL"),
            ("next_try_ts", "INTEGER"),   # after a failed send: not before this time
        ]:
            if not _col_exists(cur, "outbox", col):
                try:
                    cur.execute(f"ALTER TABLE outbox ADD COLUMN {col} {typ};")
                except Exception:
                    pass
        cur.execute("CREATE INDEX IF NOT EXISTS idx_outbox_packet_id ON outbox(packet_id);")
        cur.execute("CREATE INDEX IF NOT EXISTS idx_outbox_ack_status ON outbox(ack_status);")

        # per-device channel map (index <-> friendly name, scoped to the gateway radio)
        cur.execute("""
        CREATE TABLE IF NOT EXISTS channels (
            device_id TEXT NOT NULL,
            ch_index INTEGER NOT NULL,
            name TEXT,
            role TEXT,
            updated_ts INTEGER,
            PRIMARY KEY (device_id, ch_index)
        );
        """)
        cur.execute("CREATE INDEX IF NOT EXISTS idx_channels_device ON channels(device_id);")

        if _col_exists(cur, "nodes", "last_pos_ts"):
            cur.execute("CREATE INDEX IF NOT EXISTS idx_nodes_last_pos ON nodes(last_pos_ts);")

        # traceroute requests and their results
        cur.execute("""
        CREATE TABLE IF NOT EXISTS traceroutes (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            created_ts INTEGER NOT NULL,
            created_ts_iso TEXT NOT NULL,
            target_id TEXT NOT NULL,
            hop_limit INTEGER,
            source TEXT,
            requested_by TEXT,
            status TEXT NOT NULL,
            packet_id INTEGER,
            sent_ts INTEGER,
            done_ts INTEGER,
            done_ts_iso TEXT,
            route_json TEXT,
            snr_towards_json TEXT,
            route_back_json TEXT,
            snr_back_json TEXT,
            error TEXT
        );
        """)
        cur.execute("CREATE INDEX IF NOT EXISTS idx_traceroutes_created ON traceroutes(created_ts);")
        cur.execute("CREATE INDEX IF NOT EXISTS idx_traceroutes_packet ON traceroutes(packet_id);")

        # Service log. log_service_event() also creates it, but the node page and the
        # statistics read it before the first request has been logged.
        cur.execute("""CREATE TABLE IF NOT EXISTS service_log (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            ts INTEGER NOT NULL,
            ts_iso TEXT NOT NULL,
            service TEXT NOT NULL,
            from_id TEXT,
            to_id TEXT,
            query TEXT,
            status TEXT,
            note TEXT
        );""")
        cur.execute("CREATE INDEX IF NOT EXISTS idx_service_log_ts ON service_log(ts);")
        cur.execute("CREATE INDEX IF NOT EXISTS idx_service_log_service_ts ON service_log(service, ts);")

        conn.commit()


def get_setting(conn: sqlite3.Connection, key: str, default: str) -> str:
    """Read a setting from DB. If table doesn't exist yet, create it and return default."""
    conn.row_factory = sqlite3.Row
    with DB_LOCK:
        cur = conn.cursor()
        try:
            cur.execute("SELECT value FROM settings WHERE key=? LIMIT 1", (key,))
            row = cur.fetchone()
        except sqlite3.OperationalError:
            # DB upgraded from older version: create settings table lazily
            cur.execute(
                """
                CREATE TABLE IF NOT EXISTS settings (
                    key TEXT PRIMARY KEY,
                    value TEXT
                )
                """
            )
            conn.commit()
            row = None
    if row and row[0] is not None:
        return str(row[0])
    return default


def set_setting(conn: sqlite3.Connection, key: str, value: str) -> None:
    """Write a setting into DB, creating table if needed."""
    with DB_LOCK:
        cur = conn.cursor()
        try:
            cur.execute(
                "INSERT INTO settings(key, value) VALUES(?, ?) "
                "ON CONFLICT(key) DO UPDATE SET value=excluded.value",
                (key, str(value)),
            )
        except sqlite3.OperationalError:
            cur.execute(
                """
                CREATE TABLE IF NOT EXISTS settings (
                    key TEXT PRIMARY KEY,
                    value TEXT
                )
                """
            )
            cur.execute(
                "INSERT INTO settings(key, value) VALUES(?, ?) "
                "ON CONFLICT(key) DO UPDATE SET value=excluded.value",
                (key, str(value)),
            )
        conn.commit()


def services_master_on(conn: sqlite3.Connection) -> bool:
    return _on(get_setting(conn, METAR_ENABLED_KEY, "1"))


def service_switch_on(conn: sqlite3.Connection, name: str) -> bool:
    """The service's own switch (ignores the master switch)."""
    return _on(get_setting(conn, f"svc_{name}_enabled", "1"))


def service_enabled(conn: sqlite3.Connection, name: str) -> bool:
    """True when the service answers: master switch and its own switch both on."""
    return services_master_on(conn) and service_switch_on(conn, name)


def help_text(conn: sqlite3.Connection) -> str:
    """Reply to "cmd help": the commands of the services that are on."""
    on = [x["help"] for x in SERVICES if service_enabled(conn, x["name"])]
    if not on:
        return "Gateway services are off at the moment."
    return "Services: " + ", ".join(on) + ". Send as a private message."


def log_service_event(conn: sqlite3.Connection, service: str, from_id: Optional[str], to_id: Optional[str],
                      query: Optional[str], status: str, note: str = "") -> None:
    """Lightweight service usage log (best-effort)."""
    try:
        ts = utc_ts()
        ts_iso = iso_utc(ts)
        with DB_LOCK:
            cur = conn.cursor()
            cur.execute("""CREATE TABLE IF NOT EXISTS service_log (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                ts INTEGER NOT NULL,
                ts_iso TEXT NOT NULL,
                service TEXT NOT NULL,
                from_id TEXT,
                to_id TEXT,
                query TEXT,
                status TEXT,
                note TEXT
            );""")
            cur.execute("CREATE INDEX IF NOT EXISTS idx_service_log_ts ON service_log(ts);")
            cur.execute("CREATE INDEX IF NOT EXISTS idx_service_log_service_ts ON service_log(service, ts);")
            cur.execute(
                "INSERT INTO service_log(ts, ts_iso, service, from_id, to_id, query, status, note) VALUES(?,?,?,?,?,?,?,?)",
                (ts, ts_iso, service, from_id, to_id, query, status, (note or "")[:200]),
            )
            conn.commit()
    except Exception:
        pass


def upsert_node(conn: sqlite3.Connection,
                node_id: str,
                node_num: Optional[int] = None,
                long_name: Optional[str] = None,
                short_name: Optional[str] = None,
                hw_model: Optional[str] = None,
                macaddr: Optional[str] = None,
                last_seen_ts: Optional[int] = None,
                last_rssi: Optional[float] = None,
                last_snr: Optional[float] = None,
                lat: Optional[float] = None,
                lon: Optional[float] = None,
                alt: Optional[float] = None,
                pos_ts: Optional[int] = None,
                last_hops: Optional[int] = None) -> None:
    if not node_id:
        return

    seen_ts = last_seen_ts if last_seen_ts is not None else utc_ts()
    seen_iso = iso_utc(seen_ts)

    if pos_ts is None and (lat is not None and lon is not None):
        pos_ts = seen_ts
    if pos_ts and pos_ts > utc_ts() + 3600:     # a node whose clock runs ahead
        pos_ts = seen_ts
    pos_iso = iso_utc(pos_ts) if pos_ts else None

    with DB_LOCK:
        cur = conn.cursor()
        cur.execute("""
        INSERT INTO nodes(node_id, node_num, long_name, short_name, hw_model, macaddr,
                          last_seen_ts, last_seen_iso, last_rssi, last_snr,
                          last_lat, last_lon, last_alt, last_pos_ts, last_pos_iso,
                          last_hops, first_seen_ts)
        VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
        ON CONFLICT(node_id) DO UPDATE SET
            node_num = COALESCE(excluded.node_num, nodes.node_num),
            long_name = COALESCE(excluded.long_name, nodes.long_name),
            short_name = COALESCE(excluded.short_name, nodes.short_name),
            hw_model = COALESCE(excluded.hw_model, nodes.hw_model),
            macaddr = COALESCE(excluded.macaddr, nodes.macaddr),
            last_seen_ts = CASE
    WHEN excluded.last_seen_ts IS NULL THEN nodes.last_seen_ts
    WHEN nodes.last_seen_ts IS NULL THEN excluded.last_seen_ts
    WHEN excluded.last_seen_ts > nodes.last_seen_ts THEN excluded.last_seen_ts
    ELSE nodes.last_seen_ts
END,
last_seen_iso = CASE
    WHEN excluded.last_seen_ts IS NULL THEN nodes.last_seen_iso
    WHEN nodes.last_seen_ts IS NULL THEN excluded.last_seen_iso
    WHEN excluded.last_seen_ts > nodes.last_seen_ts THEN excluded.last_seen_iso
    ELSE nodes.last_seen_iso
END,
            last_rssi = COALESCE(excluded.last_rssi, nodes.last_rssi),
            last_snr = COALESCE(excluded.last_snr, nodes.last_snr),
            last_lat = COALESCE(excluded.last_lat, nodes.last_lat),
            last_lon = COALESCE(excluded.last_lon, nodes.last_lon),
            last_alt = COALESCE(excluded.last_alt, nodes.last_alt),
            last_pos_ts = CASE
    WHEN excluded.last_pos_ts IS NULL THEN nodes.last_pos_ts
    WHEN nodes.last_pos_ts IS NULL THEN excluded.last_pos_ts
    WHEN excluded.last_pos_ts > nodes.last_pos_ts THEN excluded.last_pos_ts
    ELSE nodes.last_pos_ts
END,
last_pos_iso = CASE
    WHEN excluded.last_pos_ts IS NULL THEN nodes.last_pos_iso
    WHEN nodes.last_pos_ts IS NULL THEN excluded.last_pos_iso
    WHEN excluded.last_pos_ts > nodes.last_pos_ts THEN excluded.last_pos_iso
    ELSE nodes.last_pos_iso
END,
            last_hops = COALESCE(excluded.last_hops, nodes.last_hops)
        """, (node_id, node_num, long_name, short_name, hw_model, macaddr,
              seen_ts, seen_iso, last_rssi, last_snr,
              lat, lon, alt, pos_ts, pos_iso,
              last_hops, min(seen_ts, utc_ts())))
        conn.commit()

def update_node_direct_signal(conn: sqlite3.Connection, node_id: str, rssi: Optional[float],
                              snr: Optional[float], ts: int) -> None:
    """Remember the signal of a packet heard directly (0 hops) from node_id."""
    if not node_id or (rssi is None and snr is None):
        return
    with DB_LOCK:
        conn.execute("""
        UPDATE nodes SET direct_rssi = ?, direct_snr = ?, direct_ts = ?
        WHERE node_id = ? AND (direct_ts IS NULL OR direct_ts <= ?)
        """, (rssi, snr, int(ts), node_id, int(ts)))
        conn.commit()


def insert_position(conn: sqlite3.Connection, node_id: str, ts: int, lat: float, lon: float,
                    alt: Optional[float]) -> bool:
    """Add one point to the position history (map tracks). The same node and
    time is stored once, and times more than an hour in the future (a node with
    a wrong clock) are not stored. Old rows are removed by positions_prune()."""
    if not node_id or ts is None:
        return False
    ts = int(ts)
    if ts > utc_ts() + 3600 or ts <= 0:
        return False
    with DB_LOCK:
        cur = conn.cursor()
        cur.execute("""
        INSERT INTO positions(node_id, ts, ts_iso, lat, lon, alt)
        SELECT ?, ?, ?, ?, ?, ?
        WHERE NOT EXISTS (SELECT 1 FROM positions WHERE node_id = ? AND ts = ?)
        """, (node_id, ts, iso_utc(ts), lat, lon, alt, node_id, ts))
        added = cur.rowcount > 0
        conn.commit()
    return added


def position_retention_days(conn: sqlite3.Connection) -> int:
    try:
        d = int(get_setting(conn, POSITION_RETENTION_KEY, str(POSITION_RETENTION_DEFAULT)))
    except (TypeError, ValueError):
        d = POSITION_RETENTION_DEFAULT
    return max(POSITION_RETENTION_MIN, min(POSITION_RETENTION_MAX, d))


def positions_prune(conn: sqlite3.Connection, retention_days: int, now: Optional[int] = None) -> int:
    """Remove position rows older than the retention (and rows dated more than an
    hour in the future), one node at a time so the database is never locked long.
    Also repairs a node's position time that lies in the future."""
    now = int(now if now is not None else utc_ts())
    cutoff = now - int(retention_days) * 86400
    with DB_LOCK:
        ids = [r[0] for r in conn.execute("SELECT DISTINCT node_id FROM positions")]
    removed = 0
    for nid in ids:
        with DB_LOCK:
            cur = conn.cursor()
            cur.execute("DELETE FROM positions WHERE node_id = ? AND (ts < ? OR ts > ?)",
                        (nid, cutoff, now + 3600))
            removed += cur.rowcount or 0
            conn.commit()
    with DB_LOCK:
        conn.execute("""
        UPDATE nodes SET last_pos_ts = MIN(COALESCE(last_seen_ts, ?), ?),
                         last_pos_iso = CASE WHEN last_seen_ts IS NOT NULL AND last_seen_ts <= ?
                                             THEN last_seen_iso ELSE ? END
        WHERE last_pos_ts > ?
        """, (now, now, now, iso_utc(now), now + 3600))
        conn.commit()
    return removed


# Same rule as the Broadcast page: a message to ^all / !ffffffff, or with no destination.
BROADCAST_SQL = """((to_id IS NOT NULL AND lower(to_id) IN ('^all','!ffffffff','ffffffff','0xffffffff'))
                   OR (to_id IS NULL AND (to_num IS NULL OR to_num = 4294967295)))"""


def msg_retention_days(conn: sqlite3.Connection) -> Dict[str, int]:
    out = {}
    for key, (default, mx) in MSG_RETENTION.items():
        try:
            d = int(get_setting(conn, key, str(default)))
        except (TypeError, ValueError):
            d = default
        out[key] = max(0, min(mx, d))
    return out


def messages_prune(conn: sqlite3.Connection, now: Optional[int] = None) -> Dict[str, int]:
    """Remove broadcasts, direct messages, service log rows and traceroutes older
    than their retention (0 days = keep). Queued or unanswered items stay."""
    now = int(now if now is not None else utc_ts())
    days = msg_retention_days(conn)
    removed = {"broadcasts": 0, "direct": 0, "service_log": 0, "traceroutes": 0}
    with DB_LOCK:
        cur = conn.cursor()
        if days["bc_retention_days"]:
            cut = now - days["bc_retention_days"] * 86400
            cur.execute(f"DELETE FROM messages WHERE ts < ? AND {BROADCAST_SQL}", (cut,))
            removed["broadcasts"] = cur.rowcount or 0
            cur.execute("DELETE FROM outbox WHERE created_ts < ? AND to_id IS NULL AND status != 'queued'", (cut,))
        if days["dm_retention_days"]:
            cut = now - days["dm_retention_days"] * 86400
            cur.execute(f"DELETE FROM messages WHERE ts < ? AND NOT {BROADCAST_SQL}", (cut,))
            removed["direct"] = cur.rowcount or 0
            cur.execute("DELETE FROM outbox WHERE created_ts < ? AND to_id IS NOT NULL AND status != 'queued'", (cut,))
        if days["log_retention_days"]:
            cut = now - days["log_retention_days"] * 86400
            try:
                cur.execute("DELETE FROM service_log WHERE ts < ?", (cut,))
                removed["service_log"] = cur.rowcount or 0
            except sqlite3.OperationalError:
                pass
            cur.execute("DELETE FROM traceroutes WHERE created_ts < ? AND status NOT IN ('queued', 'sent')", (cut,))
            removed["traceroutes"] = cur.rowcount or 0
        conn.commit()
    return removed


def messages_storage_info(conn: sqlite3.Connection) -> Dict[str, Any]:
    with DB_LOCK:
        bc = conn.execute(f"SELECT COUNT(*), MIN(ts) FROM messages WHERE {BROADCAST_SQL}").fetchone()
        dm = conn.execute(f"SELECT COUNT(*), MIN(ts) FROM messages WHERE NOT {BROADCAST_SQL}").fetchone()
        try:
            lg = conn.execute("SELECT COUNT(*) FROM service_log").fetchone()[0]
        except sqlite3.OperationalError:
            lg = 0
        tr = conn.execute("SELECT COUNT(*) FROM traceroutes").fetchone()[0]
    return {"bc_count": bc[0] or 0, "bc_first": bc[1], "dm_count": dm[0] or 0, "dm_first": dm[1],
            "log_count": lg or 0, "tr_count": tr or 0, **msg_retention_days(conn)}


def positions_storage_info(conn: sqlite3.Connection) -> Dict[str, Any]:
    with DB_LOCK:
        rows, nodes, first = conn.execute(
            "SELECT COUNT(*), COUNT(DISTINCT node_id), MIN(ts) FROM positions").fetchone()
        size = None
        try:   # exact size of the table and its index, when SQLite has the dbstat table
            size = conn.execute("SELECT SUM(pgsize) FROM dbstat WHERE name IN ('positions', 'idx_positions_node_ts')"
                                ).fetchone()[0]
        except sqlite3.Error:
            size = None
    if size is None:
        size = int((rows or 0) * 110)          # about 110 bytes per row with its index
    try:
        db_size = sum(os.path.getsize(p) for p in (DB_PATH, DB_PATH + "-wal") if os.path.exists(p))
    except OSError:
        db_size = 0
    info = {"rows": rows or 0, "nodes": nodes or 0, "first_ts": first, "size_bytes": size,
            "db_size_bytes": db_size, "per_year_bytes": None}
    if first:
        age = utc_ts() - int(first)
        if age >= 2 * 86400 and size:
            info["per_year_bytes"] = int(size / age * 365 * 86400)
    return info

def _is_broadcast_target(to_id: Optional[str], to_num: Optional[int]) -> bool:
    """Match the broadcast markers used by list_inbox so DMs and broadcasts
    are classified consistently here and on the inbox page."""
    if to_id is not None:
        if str(to_id).lower() in ("^all", "!ffffffff", "ffffffff", "0xffffffff"):
            return True
        return False
    if to_num is not None:
        return to_num == 4294967295
    return True  # unknown -> treat as non-DM


def log_incoming_text(conn: sqlite3.Connection, packet: Dict[str, Any],
                      channel_name: Optional[str] = None) -> None:
    ts = utc_ts()
    from_id = packet.get("fromId")
    to_id = packet.get("toId")
    from_num = packet.get("from")
    to_num = packet.get("to")
    text = safe_get(packet, "decoded", "text")
    channel = safe_get(packet, "channel", default=None)

    rx_rssi = packet.get("rxRssi")
    rx_snr = packet.get("rxSnr")
    rx_time = packet.get("rxTime", ts)

    upsert_node(conn,
                node_id=str(from_id) if from_id else "",
                node_num=from_num,
                last_seen_ts=rx_time,
                last_rssi=rx_rssi,
                last_snr=rx_snr)

    # Direct messages start unread; broadcasts/unknown targets are pre-read so
    # they never trigger the "New message" indicator.
    is_read_val = 0 if not _is_broadcast_target(to_id, to_num) else 1

    with DB_LOCK:
        cur = conn.cursor()
        cur.execute("""
        INSERT INTO messages(
            ts, ts_iso, direction,
            from_id, to_id, from_num, to_num,
            channel, channel_name, text,
            rx_rssi, rx_snr, hop_limit, hop_start, want_ack,
            packet_id, raw_json, is_read
        ) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
        """, (
            ts, iso_utc(ts), "in",
            from_id, to_id, from_num, to_num,
            channel, channel_name, text,
            rx_rssi, rx_snr,
            packet.get("hopLimit"), packet.get("hopStart"),
            1 if packet.get("wantAck") else 0,
            packet.get("id"),
            json.dumps(packet, ensure_ascii=False, default=str),
            is_read_val,
        ))
        conn.commit()

def log_outgoing_message(conn: sqlite3.Connection, to_id: Optional[str], channel: Optional[int],
                        text: str, status: str, err: Optional[str] = None,
                        channel_name: Optional[str] = None) -> None:
    ts = utc_ts()
    with DB_LOCK:
        cur = conn.cursor()
        cur.execute("""
        INSERT INTO messages(
            ts, ts_iso, direction,
            from_id, to_id, channel, channel_name, text, raw_json
        ) VALUES(?,?,?,?,?,?,?,?,?)
        """, (ts, iso_utc(ts), "out", None, to_id, channel, channel_name, text,
              json.dumps({"status": status, "err": err}, ensure_ascii=False)))
        conn.commit()

def queue_outbox(conn: sqlite3.Connection, to_id: Optional[str], channel: Optional[int], text: str,
                 channel_name: Optional[str] = None) -> None:
    ts = utc_ts()
    with DB_LOCK:
        cur = conn.cursor()
        cur.execute("""
        INSERT INTO outbox(created_ts, created_ts_iso, status, to_id, channel, channel_name, text, tries, last_error)
        VALUES(?,?,?,?,?,?,?,0,NULL)
        """, (ts, iso_utc(ts), "queued", to_id, channel, channel_name, text))
        conn.commit()

def fetch_one_outbox(conn: sqlite3.Connection) -> Optional[sqlite3.Row]:
    conn.row_factory = sqlite3.Row
    with DB_LOCK:
        cur = conn.cursor()
        cur.execute("""
        SELECT * FROM outbox
        WHERE status='queued' AND COALESCE(next_try_ts, 0) <= ?
        ORDER BY created_ts ASC
        LIMIT 1
        """, (utc_ts(),))
        return cur.fetchone()

def mark_outbox(conn: sqlite3.Connection, row_id: int, status: str, tries: int, last_error: Optional[str],
                packet_id: Optional[int] = None, ack_status: Optional[str] = None,
                sent_ts: Optional[int] = None, next_try_ts: Optional[int] = None) -> None:
    sent_iso = iso_utc(sent_ts) if sent_ts else None
    with DB_LOCK:
        cur = conn.cursor()
        # COALESCE keeps the existing value when the new one is None
        cur.execute("""
        UPDATE outbox
        SET status=?, tries=?, last_error=?,
            packet_id   = COALESCE(?, packet_id),
            ack_status  = COALESCE(?, ack_status),
            sent_ts     = COALESCE(?, sent_ts),
            sent_ts_iso = COALESCE(?, sent_ts_iso),
            next_try_ts = ?
        WHERE id=?
        """, (status, tries, last_error, packet_id, ack_status, sent_ts, sent_iso, next_try_ts, row_id))
        conn.commit()


def update_outbox_ack_by_packet(conn: sqlite3.Connection, packet_id: int, ack_status: str,
                                ack_hops: Optional[int] = None, ack_rssi: Optional[float] = None,
                                ack_snr: Optional[float] = None) -> int:
    """Called from the ACK response callback. Returns number of rows updated.
    An end-to-end ACK ('acked') is never downgraded by a later routing packet,
    and its hops / RSSI / SNR are stored with it."""
    if packet_id is None:
        return 0
    ts = utc_ts()
    with DB_LOCK:
        cur = conn.cursor()
        if ack_status == "acked":
            cur.execute("""
            UPDATE outbox
            SET ack_status = 'acked', ack_ts = ?, ack_ts_iso = ?,
                ack_hops = ?, ack_rssi = ?, ack_snr = ?
            WHERE packet_id = ?
            """, (ts, iso_utc(ts), ack_hops, ack_rssi, ack_snr, int(packet_id)))
        else:
            cur.execute("""
            UPDATE outbox
            SET ack_status = ?, ack_ts = ?, ack_ts_iso = ?
            WHERE packet_id = ? AND COALESCE(ack_status, '') != 'acked'
            """, (ack_status, ts, iso_utc(ts), int(packet_id)))
        conn.commit()
        return cur.rowcount or 0


def get_outbox_destination_by_packet(conn: sqlite3.Connection,
                                    packet_id: int) -> Optional[str]:
    """Return the original to_id for the outbox row matching this packet_id,
    so we can compare it to the routing reply's fromId and tell apart an
    explicit destination ACK from an implicit relay ACK."""
    if packet_id is None:
        return None
    with DB_LOCK:
        cur = conn.cursor()
        cur.execute("SELECT to_id FROM outbox WHERE packet_id = ? LIMIT 1",
                    (int(packet_id),))
        row = cur.fetchone()
    if not row:
        return None
    return row[0]


def sweep_stale_pending_acks(conn: sqlite3.Connection, max_age_sec: int = 180) -> int:
    """Mark any pending outbox rows older than max_age_sec as 'no_ack'. Returns rows affected."""
    cutoff = utc_ts() - max_age_sec
    with DB_LOCK:
        cur = conn.cursor()
        cur.execute("""
        UPDATE outbox
        SET ack_status = 'no_ack'
        WHERE ack_status = 'pending'
          AND COALESCE(sent_ts, created_ts) < ?
        """, (cutoff,))
        conn.commit()
        return cur.rowcount or 0

def delete_message(conn: sqlite3.Connection, msg_id: int) -> None:
    with DB_LOCK:
        cur = conn.cursor()
        cur.execute("DELETE FROM messages WHERE id=?", (msg_id,))
        conn.commit()

def delete_outbox(conn: sqlite3.Connection, out_id: int) -> None:
    with DB_LOCK:
        cur = conn.cursor()
        cur.execute("DELETE FROM outbox WHERE id=?", (out_id,))
        conn.commit()

def list_inbox(conn: sqlite3.Connection, limit: int = 50) -> List[sqlite3.Row]:
    conn.row_factory = sqlite3.Row
    with DB_LOCK:
        cur = conn.cursor()
        cur.execute("""
        SELECT m.id, m.ts, m.ts_iso, m.from_id, m.to_id, m.text, m.rx_rssi, m.rx_snr, m.hop_limit,
               COALESCE(m.is_read, 0) AS is_read,
               CASE
                 WHEN m.hop_start IS NOT NULL AND m.hop_limit IS NOT NULL
                      AND m.hop_start >= m.hop_limit
                 THEN m.hop_start - m.hop_limit
                 ELSE NULL
               END AS hops,
               nf.long_name AS from_long, nf.short_name AS from_short
        FROM messages m
        LEFT JOIN nodes nf ON nf.node_id = m.from_id
        WHERE m.direction='in'
          AND (
                -- normal case: to_id exists and is not broadcast
                (m.to_id IS NOT NULL AND lower(m.to_id) NOT IN ('^all','!ffffffff','ffffffff','0xffffffff'))
                OR
                -- fallback case: to_id missing, use to_num to detect non-broadcast
                (m.to_id IS NULL AND m.to_num IS NOT NULL AND m.to_num != 4294967295)
              )
        ORDER BY m.ts DESC
        LIMIT ?
        """, (limit,))
        return cur.fetchall()


def count_unread_dm(conn: sqlite3.Connection) -> int:
    with DB_LOCK:
        cur = conn.cursor()
        cur.execute("""
        SELECT COUNT(*) FROM messages
        WHERE direction='in'
          AND COALESCE(is_read, 0) = 0
          AND (
                (to_id IS NOT NULL AND lower(to_id) NOT IN ('^all','!ffffffff','ffffffff','0xffffffff'))
                OR
                (to_id IS NULL AND to_num IS NOT NULL AND to_num != 4294967295)
              )
        """)
        row = cur.fetchone()
        return int(row[0] if row else 0)


def count_unread_broadcasts(conn: sqlite3.Connection) -> int:
    """Count incoming broadcast messages newer than the stored
    'broadcast_last_viewed_ts' setting. Used by the navbar to tint the
    Broadcast button when something has arrived since the user last
    looked at the Broadcast page."""
    try:
        last_viewed = int(get_setting(conn, BROADCAST_LAST_VIEWED_KEY, "0") or "0")
    except Exception:
        last_viewed = 0
    with DB_LOCK:
        cur = conn.cursor()
        cur.execute("""
        SELECT COUNT(*) FROM messages
        WHERE direction='in'
          AND ts > ?
          AND (
                (to_id IS NOT NULL AND lower(to_id) IN ('^all','!ffffffff','ffffffff','0xffffffff'))
                OR
                (to_id IS NULL AND (to_num IS NULL OR to_num = 4294967295))
              )
        """, (last_viewed,))
        row = cur.fetchone()
        return int(row[0] if row else 0)


def mark_message_read(conn: sqlite3.Connection, msg_id: int) -> None:
    with DB_LOCK:
        cur = conn.cursor()
        cur.execute("UPDATE messages SET is_read=1 WHERE id=?", (msg_id,))
        conn.commit()


def mark_all_inbox_read(conn: sqlite3.Connection) -> None:
    with DB_LOCK:
        cur = conn.cursor()
        cur.execute("""
        UPDATE messages SET is_read=1
        WHERE direction='in' AND COALESCE(is_read, 0) = 0
        """)
        conn.commit()


def mark_inbox_read_from_node(conn: sqlite3.Connection, node_id: str) -> int:
    """Mark all unread incoming DMs from a specific node as read. Returns
    the number of rows affected. Broadcast traffic is left alone."""
    if not node_id:
        return 0
    with DB_LOCK:
        cur = conn.cursor()
        cur.execute("""
        UPDATE messages SET is_read=1
        WHERE direction='in'
          AND from_id = ?
          AND COALESCE(is_read, 0) = 0
          AND (
                (to_id IS NOT NULL AND lower(to_id) NOT IN ('^all','!ffffffff','ffffffff','0xffffffff'))
                OR
                (to_id IS NULL AND to_num IS NOT NULL AND to_num != 4294967295)
              )
        """, (node_id,))
        conn.commit()
        return cur.rowcount or 0

def list_outbox(conn: sqlite3.Connection, limit: int = 50) -> List[sqlite3.Row]:
    conn.row_factory = sqlite3.Row
    with DB_LOCK:
        cur = conn.cursor()
        cur.execute("""
        SELECT o.id, o.created_ts, o.created_ts_iso, o.status, o.to_id, o.channel, o.channel_name,
               o.text, o.tries, o.last_error,
               o.packet_id, o.ack_status, o.ack_ts_iso, o.sent_ts_iso,
               o.ack_hops, o.ack_rssi, o.ack_snr,
               nt.long_name AS to_long, nt.short_name AS to_short
        FROM outbox o
        LEFT JOIN nodes nt ON nt.node_id = o.to_id
        WHERE o.to_id IS NOT NULL
        ORDER BY o.created_ts DESC
        LIMIT ?
        """, (limit,))
        return cur.fetchall()

def list_active_nodes(conn: sqlite3.Connection, window_seconds: int) -> List[sqlite3.Row]:
    conn.row_factory = sqlite3.Row
    cutoff = utc_ts() - window_seconds
    with DB_LOCK:
        cur = conn.cursor()
        cur.execute("""
        SELECT node_id, node_num, long_name, short_name, hw_model, macaddr,
               last_seen_ts, last_seen_iso, last_rssi, last_snr,
               last_lat, last_lon, last_alt, last_pos_ts, last_pos_iso,
               last_hops, direct_rssi, direct_snr, direct_ts
        FROM nodes
        WHERE last_seen_ts IS NOT NULL AND last_seen_ts >= ?
        ORDER BY last_seen_ts DESC
        """, (cutoff,))
        return cur.fetchall()


# ---------------------------------------------------------------------------
# Unknown-node cleanup
# ---------------------------------------------------------------------------
# A node is "unknown" if we have its node_num but never received a NodeInfo
# packet that would tell us its long/short name. Such rows accumulate when we
# overhear traffic from distant nodes whose NodeInfo doesn't reach us.

UNKNOWN_NODE_AUTO_CLEAN_AGE_SEC = 24 * 3600           # 24 hours
UNKNOWN_NODE_AUTO_CLEAN_INTERVAL_SEC = 30 * 60        # check twice an hour


def find_unknown_node_rows(conn: sqlite3.Connection,
                           min_age_seconds: Optional[int] = None) -> List[sqlite3.Row]:
    """Return rows for nodes with no long_name and no short_name. If
    min_age_seconds is given, only rows older than that (by last_seen_ts)
    are returned."""
    conn.row_factory = sqlite3.Row
    with DB_LOCK:
        cur = conn.cursor()
        sql = """
        SELECT node_id, node_num, last_seen_ts
        FROM nodes
        WHERE (long_name IS NULL OR long_name = '')
          AND (short_name IS NULL OR short_name = '')
        """
        params: List[Any] = []
        if min_age_seconds is not None:
            sql += " AND last_seen_ts IS NOT NULL AND last_seen_ts <= ?"
            params.append(utc_ts() - int(min_age_seconds))
        cur.execute(sql, params)
        return cur.fetchall()


def list_all_nodes_for_picker(conn: sqlite3.Connection) -> List[sqlite3.Row]:
    """Return every node row, most recently seen first, suitable for a
    UI dropdown. Includes id, num, names and last-seen for display."""
    conn.row_factory = sqlite3.Row
    with DB_LOCK:
        cur = conn.cursor()
        cur.execute("""
        SELECT node_id, node_num, long_name, short_name, last_seen_iso, last_seen_ts
        FROM nodes
        ORDER BY last_seen_ts DESC NULLS LAST
        """)
        return cur.fetchall()


def remove_node_from_device(node_num: Optional[int],
                            node_id: Optional[str] = None) -> Tuple[bool, str]:
    """Send an admin command to the local Meshtastic device asking it to
    remove the given node from its NodeDB. Also evict the node from the
    Python library's in-memory caches (iface.nodes / iface.nodesByNum) so
    the gateway's periodic refresh doesn't immediately re-create the row.
    Returns (ok, error_msg)."""
    try:
        if gateway.iface is None:
            return False, "no interface"
        if node_num is None:
            return False, "missing node_num"
        ln = getattr(gateway.iface, "localNode", None)
        if ln is None:
            return False, "no localNode"
        try:
            ln.removeNode(int(node_num))
        except AttributeError:
            # Older library versions used deleteNode
            ln.deleteNode(int(node_num))  # type: ignore[attr-defined]
        # Evict from the library's caches so refresh_nodes_from_iface
        # doesn't resurrect the node a few seconds later.
        try:
            iface_nodes = getattr(gateway.iface, "nodes", None)
            if isinstance(iface_nodes, dict):
                if node_id:
                    iface_nodes.pop(node_id, None)
                # Also clean any cache entry that just matches by num,
                # in case the key form differs.
                for k, v in list(iface_nodes.items()):
                    try:
                        if isinstance(v, dict) and v.get("num") == int(node_num):
                            iface_nodes.pop(k, None)
                    except Exception:
                        pass
        except Exception:
            pass
        try:
            iface_nodes_by_num = getattr(gateway.iface, "nodesByNum", None)
            if isinstance(iface_nodes_by_num, dict):
                iface_nodes_by_num.pop(int(node_num), None)
        except Exception:
            pass
        return True, ""
    except Exception as e:
        return False, str(e)


def delete_node_from_db(conn: sqlite3.Connection, node_id: str) -> None:
    if not node_id:
        return
    with DB_LOCK:
        cur = conn.cursor()
        cur.execute("DELETE FROM nodes WHERE node_id = ?", (node_id,))
        conn.commit()


def remove_unknown_nodes(min_age_seconds: Optional[int] = None) -> Dict[str, int]:
    """Find unknown nodes and remove each from the device's NodeDB and the
    gateway's local DB. Refuses to touch the gateway's own node. Returns a
    summary dict with counts."""
    rows = find_unknown_node_rows(DB_CONN, min_age_seconds=min_age_seconds)
    own = getattr(gateway, "my_id", None)
    removed = failed = skipped = 0
    for r in rows:
        node_id = r["node_id"]
        node_num = r["node_num"]
        if node_id and own and str(node_id) == str(own):
            skipped += 1
            continue
        ok, err = remove_node_from_device(node_num, node_id=node_id)
        if ok:
            delete_node_from_db(DB_CONN, node_id)
            removed += 1
            try:
                debug_add({"ts": iso_now(), "type": "admin",
                           "note": f"removed unknown node {node_id} (num={node_num})"})
            except Exception:
                pass
        else:
            failed += 1
            try:
                debug_add({"ts": iso_now(), "type": "admin",
                           "note": f"remove failed for {node_id}: {err}"})
            except Exception:
                pass
    return {"scanned": len(rows), "removed": removed,
            "failed": failed, "skipped": skipped}


def _unknown_node_cleanup_loop() -> None:
    """Background loop: periodically purge unknown nodes older than the
    configured age threshold."""
    while True:
        try:
            time.sleep(UNKNOWN_NODE_AUTO_CLEAN_INTERVAL_SEC)
            res = remove_unknown_nodes(min_age_seconds=UNKNOWN_NODE_AUTO_CLEAN_AGE_SEC)
            if res.get("removed") or res.get("failed"):
                print(f"[GW] unknown-cleanup: {res}")
        except Exception as e:
            print(f"[GW] unknown-cleanup loop error: {e}")


def start_unknown_cleanup_thread() -> threading.Thread:
    t = threading.Thread(target=_unknown_node_cleanup_loop,
                         name="unknown-cleanup", daemon=True)
    t.start()
    return t

def list_nodes_with_position(conn: sqlite3.Connection, window_seconds: int,
                             extra_ids: Optional[set] = None) -> List[sqlite3.Row]:
    """Nodes with a known position heard within the window, plus the nodes in
    extra_ids (e.g. the ones with a track in the chosen period) even if older."""
    conn.row_factory = sqlite3.Row
    cutoff = utc_ts() - window_seconds
    with DB_LOCK:
        cur = conn.cursor()
        cur.execute("""
        SELECT node_id, long_name, short_name, hw_model,
               last_seen_iso, last_rssi, last_snr,
               last_lat, last_lon, last_alt, last_pos_iso, last_pos_ts, last_seen_ts,
               last_hops, direct_rssi, direct_snr, direct_ts
        FROM nodes
        WHERE last_lat IS NOT NULL AND last_lon IS NOT NULL
          AND last_seen_ts IS NOT NULL
        ORDER BY last_seen_ts DESC
        """)
        rows = cur.fetchall()
    extra = extra_ids or set()
    return [r for r in rows if (r["last_seen_ts"] or 0) >= cutoff or r["node_id"] in extra]

def get_track(conn: sqlite3.Connection, node_id: str, t0: int, t1: int,
              max_points: int = TRACK_MAX_POINTS) -> Dict[str, Any]:
    """Track of one node between t0 and t1 (epoch seconds): points [lat, lon, ts]
    in time order, the distance travelled along them, first and last time. A
    very long track is thinned to max_points (the first and last point stay)."""
    with DB_LOCK:
        rows = conn.execute("""
        SELECT lat, lon, ts FROM positions
        WHERE node_id = ? AND ts BETWEEN ? AND ?
        ORDER BY ts ASC, id ASC
        """, (node_id, int(t0), int(t1))).fetchall()
    pts = [[round(float(r[0]), 6), round(float(r[1]), 6), int(r[2])] for r in rows]
    km = 0.0
    for a, b in zip(pts, pts[1:]):
        km += haversine_km(a[0], a[1], b[0], b[1])
    n = len(pts)
    if n > max_points:
        step = n / float(max_points)
        keep = [pts[int(i * step)] for i in range(max_points - 1)] + [pts[-1]]
        pts = keep
    return {"pts": pts, "n": n, "km": round(km, 2),
            "first_ts": rows[0][2] if rows else None, "last_ts": rows[-1][2] if rows else None}


def track_counts(conn: sqlite3.Connection, t0: int, t1: int) -> Dict[str, int]:
    """Number of stored positions per node between t0 and t1 (only nodes with a
    known position can have any). One index range per node, so it stays quick
    however long the history is."""
    with DB_LOCK:
        ids = [r[0] for r in conn.execute("SELECT node_id FROM nodes WHERE last_lat IS NOT NULL")]
        out = {}
        for nid in ids:
            n = conn.execute("SELECT COUNT(*) FROM positions WHERE node_id = ? AND ts BETWEEN ? AND ?",
                             (nid, int(t0), int(t1))).fetchone()[0]
            if n:
                out[nid] = n
    return out


def node_position(conn: sqlite3.Connection, node_id: Optional[str]) -> Optional[Tuple[float, float]]:
    if not node_id:
        return None
    with DB_LOCK:
        r = conn.execute("SELECT last_lat, last_lon FROM nodes WHERE node_id = ?", (node_id,)).fetchone()
    if r and r[0] is not None and r[1] is not None:
        return float(r[0]), float(r[1])
    return None


# A MAC that is all zeros (or missing) says nothing about the device.
_NO_MAC = {"", "AAAAAAAA", "AAAAAAAAAAAA", "000000000000", "00:00:00:00:00:00"}


def node_id_links(conn: sqlite3.Connection) -> Dict[str, Dict[str, List[Dict[str, Any]]]]:
    """Earlier and later node IDs of the same device.

    Firmware 2.8 derives the node number from the node's public key instead of
    the MAC address, so an update gives a device a new ID and the mesh sees a
    new node. Two IDs are taken as one device when they report the same MAC
    address AND the same long or short name (some boards share a default MAC,
    so the MAC alone is not enough); the one heard most recently is current.
    Returns {node_id: {"newer": [...], "older": [...]}} only for IDs that have
    such a partner; each entry is {node_id, name, last_seen_ts, last_seen_iso}."""
    with DB_LOCK:
        rows = conn.execute("""
            SELECT node_id, long_name, short_name, macaddr, last_seen_ts, last_seen_iso
            FROM nodes WHERE macaddr IS NOT NULL AND macaddr != ''""").fetchall()
    by_mac: Dict[str, List[Any]] = {}
    for r in rows:
        if (r[3] or "").strip() in _NO_MAC:
            continue
        by_mac.setdefault(r[3], []).append(r)
    out: Dict[str, Dict[str, List[Dict[str, Any]]]] = {}
    for group in by_mac.values():
        if len(group) < 2:
            continue
        for a in group:
            mates = [b for b in group if b[0] != a[0] and (
                ((a[1] or "").strip() and (a[1] or "").strip() == (b[1] or "").strip()) or
                ((a[2] or "").strip() and (a[2] or "").strip() == (b[2] or "").strip()))]
            if not mates:
                continue
            entry: Dict[str, List[Dict[str, Any]]] = {"newer": [], "older": []}
            for b in sorted(mates, key=lambda x: x[4] or 0, reverse=True):
                info = {"node_id": b[0], "name": node_display(b[1], b[2], b[0]),
                        "last_seen_ts": b[4], "last_seen_iso": b[5]}
                entry["newer" if (b[4] or 0) > (a[4] or 0) else "older"].append(info)
            out[a[0]] = entry
    return out


def newer_node_ids(conn: sqlite3.Connection) -> Dict[str, str]:
    """{old ID: the device's current ID} for IDs that a device no longer uses."""
    try:
        links = node_id_links(conn)
    except Exception as e:
        print(f"[DB] node id links: {e}")
        return {}
    return {k: v["newer"][0]["node_id"] for k, v in links.items() if v["newer"]}


def positions_oldest_ts(conn: sqlite3.Connection) -> Optional[int]:
    with DB_LOCK:
        r = conn.execute("SELECT MIN(ts) FROM positions").fetchone()
    return int(r[0]) if r and r[0] is not None else None

def chat_messages(conn: sqlite3.Connection, node_id: str, limit: int) -> List[Dict[str, Any]]:
    """Return chat history with the given node, direct messages only.

    Incoming rows come from the messages table (DMs from this node only;
    broadcasts excluded). Outgoing rows come from the outbox table so we
    can attach the per-message ack_status (Y / S / pending / na). The two
    streams are merged by timestamp, the most recent `limit` rows are
    kept, and the result is returned chronologically (oldest first) so
    the caller can render newest-at-bottom directly."""
    conn.row_factory = sqlite3.Row
    limit = max(5, min(int(limit), 2000))
    with DB_LOCK:
        cur = conn.cursor()

        # Incoming DMs from this node.
        cur.execute("""
        SELECT m.id, m.ts, m.ts_iso, m.direction, m.from_id, m.to_id, m.text,
               m.rx_rssi, m.rx_snr,
               CASE
                 WHEN m.hop_start IS NOT NULL AND m.hop_limit IS NOT NULL
                      AND m.hop_start >= m.hop_limit
                 THEN m.hop_start - m.hop_limit
                 ELSE NULL
               END AS hops,
               nf.long_name AS from_long, nf.short_name AS from_short,
               nt.long_name AS to_long, nt.short_name AS to_short,
               NULL AS ack_status, NULL AS ack_hops, NULL AS ack_rssi, NULL AS ack_snr
        FROM messages m
        LEFT JOIN nodes nf ON nf.node_id = m.from_id
        LEFT JOIN nodes nt ON nt.node_id = m.to_id
        WHERE m.direction='in' AND m.from_id=?
          AND (
                (m.to_id IS NOT NULL AND lower(m.to_id) NOT IN ('^all','!ffffffff','ffffffff','0xffffffff'))
                OR
                (m.to_id IS NULL AND m.to_num IS NOT NULL AND m.to_num != 4294967295)
              )
        ORDER BY m.ts DESC
        LIMIT ?
        """, (node_id, limit))
        in_rows = [dict(r) for r in cur.fetchall()]

        # Outgoing DMs to this node, sourced from outbox so ack_status is available.
        cur.execute("""
        SELECT o.id, o.created_ts AS ts, o.created_ts_iso AS ts_iso,
               'out' AS direction,
               NULL AS from_id, o.to_id, o.text,
               NULL AS rx_rssi, NULL AS rx_snr,
               NULL AS hops,
               NULL AS from_long, NULL AS from_short,
               nt.long_name AS to_long, nt.short_name AS to_short,
               o.ack_status, o.ack_hops, o.ack_rssi, o.ack_snr
        FROM outbox o
        LEFT JOIN nodes nt ON nt.node_id = o.to_id
        WHERE o.to_id = ?
        ORDER BY o.created_ts DESC
        LIMIT ?
        """, (node_id, limit))
        out_rows = [dict(r) for r in cur.fetchall()]

    combined = in_rows + out_rows
    # Sort newest-first by ts so we can apply the limit, then reverse.
    combined.sort(key=lambda r: (r.get("ts") or 0), reverse=True)
    combined = combined[:limit]
    combined.reverse()
    return combined

def node_label_for_id(conn: sqlite3.Connection, node_id: str) -> str:
    conn.row_factory = sqlite3.Row
    with DB_LOCK:
        cur = conn.cursor()
        cur.execute("SELECT long_name, short_name FROM nodes WHERE node_id=? LIMIT 1", (node_id,))
        r = cur.fetchone()
    if r:
        return node_display(r["long_name"], r["short_name"], node_id)
    return node_id


def list_debug_nodes(conn: sqlite3.Connection, limit: int = 200) -> List[sqlite3.Row]:
    """Nodes for the Debug dropdown."""
    conn.row_factory = sqlite3.Row
    with DB_LOCK:
        cur = conn.cursor()
        cur.execute("""
        SELECT node_id, long_name, short_name, hw_model, last_seen_ts
        FROM nodes
        ORDER BY COALESCE(last_seen_ts, 0) DESC
        LIMIT ?
        """, (limit,))
        return cur.fetchall()


# --------------------------------------------------------------------------------------
# Channels (per-device channel map)
# --------------------------------------------------------------------------------------
def upsert_channel(conn: sqlite3.Connection, device_id: str, ch_index: int,
                   name: Optional[str], role: Optional[str]) -> None:
    if not device_id:
        return
    ts = utc_ts()
    with DB_LOCK:
        cur = conn.cursor()
        cur.execute("""
        INSERT INTO channels(device_id, ch_index, name, role, updated_ts)
        VALUES(?,?,?,?,?)
        ON CONFLICT(device_id, ch_index) DO UPDATE SET
            name = excluded.name,
            role = excluded.role,
            updated_ts = excluded.updated_ts
        """, (device_id, int(ch_index), (name or ""), (role or ""), ts))
        conn.commit()


def list_channels_for_device(conn: sqlite3.Connection, device_id: Optional[str]) -> List[sqlite3.Row]:
    if not device_id:
        return []
    conn.row_factory = sqlite3.Row
    with DB_LOCK:
        cur = conn.cursor()
        cur.execute("""
        SELECT ch_index, name, role
        FROM channels
        WHERE device_id = ?
        ORDER BY ch_index ASC
        """, (device_id,))
        return cur.fetchall()


def channel_name_for(conn: sqlite3.Connection, device_id: Optional[str], ch_index: Any) -> Optional[str]:
    """Return the friendly channel name for (device_id, ch_index), or None."""
    if not device_id or ch_index is None:
        return None
    try:
        idx = int(ch_index)
    except Exception:
        return None
    conn.row_factory = sqlite3.Row
    with DB_LOCK:
        cur = conn.cursor()
        cur.execute("""
        SELECT name FROM channels
        WHERE device_id = ? AND ch_index = ?
        LIMIT 1
        """, (device_id, idx))
        row = cur.fetchone()
    if row and row["name"]:
        return str(row["name"])
    return None


def _channel_label(idx: int, name: str, role: str) -> str:
    """Render a short label like '0 · OH2AAV' or '0 · Primary' or 'ch 3'."""
    name = (name or "").strip()
    role_u = (role or "").strip().upper()
    if name:
        return f"{idx} · {name}"
    if role_u == "PRIMARY":
        return f"{idx} · Primary"
    return f"ch {idx}"


def build_channel_options(conn: sqlite3.Connection, device_id: Optional[str]) -> List[Dict[str, Any]]:
    """Return a list of channel dicts suitable for template dropdowns.
    Disabled slots are hidden. Falls back to a single primary entry if the
    device's channel list is not yet known."""
    opts: List[Dict[str, Any]] = []
    for r in list_channels_for_device(conn, device_id):
        role = (r["role"] or "").upper()
        if role == "DISABLED":
            continue
        idx = int(r["ch_index"])
        name = r["name"] or ""
        opts.append({
            "index": idx,
            "name": name,
            "role": role,
            "label": _channel_label(idx, name, role),
        })
    if not opts:
        opts = [{"index": 0, "name": "", "role": "PRIMARY", "label": "0 · Primary"}]
    return opts
# -------------------------
# Traceroute
# -------------------------
# A traceroute asks the target node for the path in both directions. Every
# traceroute is flooded through the mesh, so they are kept rare: one at a time
# and at least TRACEROUTE_MIN_INTERVAL_SEC between two of them (the Meshtastic
# apps use the same 30 s limit).
TRACEROUTE_MIN_INTERVAL_SEC = 30
TRACEROUTE_DEFAULT_HOPS = 3
TRACEROUTE_HOPS_KEY = "traceroute_hop_limit"        # last hop limit chosen in the UI
TRACEROUTE_UNKNOWN_NUM = 0xFFFFFFFF                 # relay that could not be identified
TRACEROUTE_UNKNOWN_SNR = -128                       # "SNR not known" in RouteDiscovery


def traceroute_timeout_sec(hop_limit: Optional[int]) -> int:
    """How long to wait for the answer: 30 s + 15 s per allowed hop."""
    try:
        h = int(hop_limit or TRACEROUTE_DEFAULT_HOPS)
    except Exception:
        h = TRACEROUTE_DEFAULT_HOPS
    return 30 + 15 * max(1, min(h, 7))


def _mesh_protos():
    """mesh_pb2 / portnums_pb2 from the installed meshtastic library (new and old layout)."""
    try:
        from meshtastic.protobuf import mesh_pb2, portnums_pb2  # type: ignore
    except ImportError:
        from meshtastic import mesh_pb2, portnums_pb2  # type: ignore
    return mesh_pb2, portnums_pb2


def parse_route_discovery(packet: Dict[str, Any]) -> Optional[Dict[str, Any]]:
    """Return {route, snr_towards, route_back, snr_back} (node ids, dB or None)
    from a TRACEROUTE_APP response packet, or None if it holds no route."""
    dec = packet.get("decoded") or {}
    d = dec.get("traceroute") if isinstance(dec.get("traceroute"), dict) else None
    if d is None and dec.get("payload") is not None:
        try:
            import google.protobuf.json_format as jf  # type: ignore
            mesh_pb2, _ = _mesh_protos()
            rd = mesh_pb2.RouteDiscovery()
            payload = dec["payload"]
            rd.ParseFromString(payload if isinstance(payload, (bytes, bytearray)) else bytes(payload))
            d = jf.MessageToDict(rd)
        except Exception:
            d = None
    if d is None:
        return None

    def ids(lst):
        out = []
        for n in lst or []:
            try:
                n = int(n)
            except Exception:
                out.append(None)
                continue
            out.append(None if n == TRACEROUTE_UNKNOWN_NUM else int_to_node_id(n))
        return out

    def snrs(lst):
        out = []
        for v in lst or []:
            try:
                v = int(v)
            except Exception:
                out.append(None)
                continue
            out.append(None if v == TRACEROUTE_UNKNOWN_SNR else round(v / 4.0, 2))
        return out

    return {"route": ids(d.get("route")), "snr_towards": snrs(d.get("snrTowards")),
            "route_back": ids(d.get("routeBack")), "snr_back": snrs(d.get("snrBack"))}


def tr_insert(conn: sqlite3.Connection, target_id: str, hop_limit: int,
              source: str = "web", requested_by: Optional[str] = None) -> int:
    ts = utc_ts()
    with DB_LOCK:
        cur = conn.cursor()
        cur.execute("""INSERT INTO traceroutes(created_ts, created_ts_iso, target_id, hop_limit,
                       source, requested_by, status) VALUES(?,?,?,?,?,?, 'queued')""",
                    (ts, iso_utc(ts), target_id, int(hop_limit), source, requested_by))
        conn.commit()
        return int(cur.lastrowid)


def tr_get(conn: sqlite3.Connection, tr_id: int) -> Optional[sqlite3.Row]:
    conn.row_factory = sqlite3.Row
    with DB_LOCK:
        cur = conn.cursor()
        cur.execute("SELECT * FROM traceroutes WHERE id = ?", (int(tr_id),))
        return cur.fetchone()


def tr_list(conn: sqlite3.Connection, limit: int = 50, offset: int = 0) -> List[sqlite3.Row]:
    conn.row_factory = sqlite3.Row
    with DB_LOCK:
        cur = conn.cursor()
        cur.execute("""SELECT t.*, n.long_name AS target_long, n.short_name AS target_short
                       FROM traceroutes t LEFT JOIN nodes n ON n.node_id = t.target_id
                       ORDER BY t.created_ts DESC, t.id DESC LIMIT ? OFFSET ?""", (int(limit), max(0, int(offset))))
        return cur.fetchall()


def tr_count(conn: sqlite3.Connection) -> int:
    with DB_LOCK:
        return int(conn.execute("SELECT COUNT(*) FROM traceroutes").fetchone()[0])


TR_PAGE_SIZES = (10, 20, 50, 100)
TR_PAGE_DEFAULT = 20
TR_PAGE_COOKIE = "mg_tr_per_page"


def page_links(page: int, pages: int, around: int = 2) -> List[Optional[int]]:
    """Page numbers to show: the first, the last and a few around the current
    one; None marks a gap (shown as an ellipsis)."""
    want = {1, pages} | set(range(page - around, page + around + 1))
    out: List[Optional[int]] = []
    for p in range(1, pages + 1):
        if p in want:
            if out and out[-1] is not None and p - out[-1] > 1:
                out.append(None)
            out.append(p)
    return out


def tr_update(conn: sqlite3.Connection, tr_id: int, **fields: Any) -> None:
    if not fields:
        return
    cols = ", ".join(f"{k} = ?" for k in fields)
    with DB_LOCK:
        conn.execute(f"UPDATE traceroutes SET {cols} WHERE id = ?", (*fields.values(), int(tr_id)))
        conn.commit()


def tr_busy(conn: sqlite3.Connection) -> Tuple[bool, int]:
    """(busy, seconds_to_wait): busy while one is queued / waiting for its answer,
    otherwise the seconds left of the minimum interval since the last one was sent."""
    with DB_LOCK:
        cur = conn.cursor()
        cur.execute("SELECT COUNT(*) FROM traceroutes WHERE status IN ('queued', 'sent')")
        active = int(cur.fetchone()[0] or 0)
        cur.execute("SELECT MAX(sent_ts) FROM traceroutes")
        last = cur.fetchone()[0]
    wait = 0
    if last:
        wait = max(0, int(last) + TRACEROUTE_MIN_INTERVAL_SEC - utc_ts())
    return active > 0, wait


def _node_brief(conn: sqlite3.Connection, node_id: Optional[str]) -> Dict[str, Any]:
    if not node_id:
        return {"id": None, "name": "unknown", "short": "?", "lat": None, "lon": None}
    conn.row_factory = sqlite3.Row
    with DB_LOCK:
        cur = conn.cursor()
        cur.execute("SELECT long_name, short_name, last_lat, last_lon FROM nodes WHERE node_id = ?", (node_id,))
        r = cur.fetchone()
    if not r:
        return {"id": node_id, "name": node_id, "short": node_id[-4:], "lat": None, "lon": None}
    return {"id": node_id, "name": node_display(r["long_name"], r["short_name"], node_id),
            "short": (r["short_name"] or "").strip() or node_id[-4:],
            "lat": r["last_lat"], "lon": r["last_lon"]}


def tr_view(conn: sqlite3.Connection, row: sqlite3.Row, my_id: Optional[str]) -> Dict[str, Any]:
    """A traceroute row with both paths resolved to node names and positions.
    towards: gateway -> relays -> target; back: target -> relays -> gateway.
    Each hop carries the SNR at which that node heard the previous one."""
    def load(col):
        try:
            v = json.loads(row[col]) if row[col] else []
            return v if isinstance(v, list) else []
        except Exception:
            return []
    route, st, back, sb = load("route_json"), load("snr_towards_json"), load("route_back_json"), load("snr_back_json")
    done = row["status"] == "done"
    towards: List[Dict[str, Any]] = []
    back_path: List[Dict[str, Any]] = []
    if done:
        towards.append(dict(_node_brief(conn, my_id), snr=None))
        for i, nid in enumerate(route):
            towards.append(dict(_node_brief(conn, nid), snr=st[i] if i < len(st) else None))
        towards.append(dict(_node_brief(conn, row["target_id"]), snr=st[len(route)] if len(st) > len(route) else None))
        if sb or back:   # firmware 2.3+ also reports the way back
            back_path.append(dict(_node_brief(conn, row["target_id"]), snr=None))
            for i, nid in enumerate(back):
                back_path.append(dict(_node_brief(conn, nid), snr=sb[i] if i < len(sb) else None))
            back_path.append(dict(_node_brief(conn, my_id), snr=sb[len(back)] if len(sb) > len(back) else None))
    target = _node_brief(conn, row["target_id"])
    timeout = traceroute_timeout_sec(row["hop_limit"])
    left = None
    if row["status"] == "sent" and row["sent_ts"]:
        left = max(0, int(row["sent_ts"]) + timeout - utc_ts())
    return {"id": row["id"], "created": row["created_ts_iso"], "created_ts": row["created_ts"],
            "status": row["status"],
            "target": target, "hop_limit": row["hop_limit"], "source": row["source"],
            "requested_by": row["requested_by"], "error": row["error"],
            "done": row["done_ts_iso"], "towards": towards, "back": back_path,
            "hops_out": len(route) if done else None,
            "hops_back": (len(back) if (sb or back) else None) if done else None,
            "seconds_left": left}


def tr_text(view: Dict[str, Any]) -> str:
    """One-packet summary for the cmd trace reply, using short names."""
    def chain(path):
        parts = []
        for i, h in enumerate(path):
            label = h["short"] if h["id"] else "?"
            if i and h.get("snr") is not None:
                label += f"({h['snr']:g})"
            parts.append(label)
        return ">".join(parts)
    if view["status"] != "done":
        why = view.get("error") or "no answer"
        return f"Trace to you: {why}."
    s = f"Trace {view['hops_out']} hop{'s' if view['hops_out'] != 1 else ''}: {chain(view['towards'])}"
    if view["back"]:
        s += f" | back: {chain(view['back'])}"
    s = " ".join(s.split())
    return s if len(s) <= 220 else s[:220].rstrip() + "…"


# -------------------------
# Meshtastic gateway thread
# -------------------------
# -------------------------
# Telemetry (own database: telemetry.db)
# -------------------------
# Nodes send TELEMETRY_APP packets: device metrics (battery, voltage, channel
# use, uptime) every 30 min by default, and environment / power / air quality
# sensors when fitted. Every value is stored as one row
#     samples(node_num, metric, ts, value)        -- WITHOUT ROWID, PK = (node_num, metric, ts)
# so one graph is a single contiguous range read. series() keeps one summary
# row per node and metric (first / last time, last value, number of rows) for
# the node list. Rows older than the retention (Status page, default 365 days)
# are removed by a background thread. The file sits next to the main database
# and is not copied by update.sh's backup (it can grow to some 100 MB).
TELEMETRY_RETENTION_KEY = "telemetry_retention_days"
TELEMETRY_RETENTION_DEFAULT = 365
TELEMETRY_RETENTION_MIN = 7
TELEMETRY_RETENTION_MAX = 3650
TELEMETRY_RAW_MAX_POINTS = 1500       # more rows than this in a graph -> averages per time bucket
TELEMETRY_TARGET_POINTS = 800
TELEMETRY_BUCKETS = (300, 600, 900, 1800, 3600, 7200, 10800, 21600, 43200, 86400, 172800, 604800)
TELEMETRY_RANGES = {"24h": 86400, "7d": 7 * 86400, "30d": 30 * 86400, "1y": 365 * 86400}

TELEMETRY_SECTIONS = {
    "deviceMetrics": ("device", "Device"),
    "environmentMetrics": ("environment", "Environment"),
    "powerMetrics": ("power", "Power"),
    "airQualityMetrics": ("air", "Air quality"),
    "localStats": ("local", "Radio statistics"),
    "healthMetrics": ("health", "Health"),
    "hostMetrics": ("host", "Host"),
    "_signal": ("signal", "Signal"),          # not from packets: the gateway's own measurements
}
_KIB, _MIB, _GIB = 1.0 / 1024, 1.0 / (1024 * 1024), 1.0 / (1024 ** 3)

# Metric registry. The numbers are stored in the database: never renumber or
# reuse one, only append. Fields: (id, proto field, label, unit, chart group, scale)
# -- values are stored as sent and multiplied by `scale` for display.
_TM_DEF: Dict[str, List[Tuple[int, str, str, str, str, float]]] = {
    "deviceMetrics": [
        (1, "batteryLevel", "Battery", "%", "battery", 1),
        (2, "voltage", "Voltage", "V", "voltage", 1),
        (3, "channelUtilization", "Channel utilization", "%", "chan", 1),
        (4, "airUtilTx", "Air time (TX)", "%", "chan", 1),
        (5, "uptimeSeconds", "Uptime", "d", "uptime", 1 / 86400),
    ],
    "environmentMetrics": [
        (20, "temperature", "Temperature", "°C", "temp", 1),
        (21, "relativeHumidity", "Humidity", "%", "hum", 1),
        (22, "barometricPressure", "Pressure", "hPa", "press", 1),
        (23, "gasResistance", "Gas resistance", "MΩ", "gas", 1),
        (24, "voltage", "Voltage", "V", "env_v", 1),
        (25, "current", "Current", "mA", "env_i", 1),
        (26, "iaq", "Air quality index (IAQ)", "", "iaq", 1),
        (27, "distance", "Distance", "mm", "dist", 1),
        (28, "lux", "Light", "lx", "light", 1),
        (29, "whiteLux", "White light", "lx", "light", 1),
        (30, "irLux", "Infrared light", "lx", "light", 1),
        (31, "uvLux", "UV light", "lx", "light", 1),
        (32, "windDirection", "Wind direction", "°", "wdir", 1),
        (33, "windSpeed", "Wind speed", "m/s", "wind", 1),
        (34, "weight", "Weight", "kg", "weight", 1),
        (35, "windGust", "Wind gust", "m/s", "wind", 1),
        (36, "windLull", "Wind lull", "m/s", "wind", 1),
        (37, "radiation", "Radiation", "µR/h", "rad", 1),
        (38, "rainfall1h", "Rain 1 h", "mm", "rain", 1),
        (39, "rainfall24h", "Rain 24 h", "mm", "rain", 1),
        (40, "soilMoisture", "Soil moisture", "%", "soil_m", 1),
        (41, "soilTemperature", "Soil temperature", "°C", "soil_t", 1),
    ],
    "powerMetrics": [x for ch in range(1, 9) for x in (
        (58 + 2 * ch, f"ch{ch}Voltage", f"Ch {ch} voltage", "V", "pwr_v", 1),
        (59 + 2 * ch, f"ch{ch}Current", f"Ch {ch} current", "mA", "pwr_i", 1),
    )],
    "airQualityMetrics": [
        (80, "pm10Standard", "PM1.0", "µg/m³", "pm_std", 1),
        (81, "pm25Standard", "PM2.5", "µg/m³", "pm_std", 1),
        (82, "pm100Standard", "PM10", "µg/m³", "pm_std", 1),
        (83, "pm10Environmental", "PM1.0 (env.)", "µg/m³", "pm_env", 1),
        (84, "pm25Environmental", "PM2.5 (env.)", "µg/m³", "pm_env", 1),
        (85, "pm100Environmental", "PM10 (env.)", "µg/m³", "pm_env", 1),
        (86, "particles03um", "> 0.3 µm", "/0.1 L", "particles", 1),
        (87, "particles05um", "> 0.5 µm", "/0.1 L", "particles", 1),
        (88, "particles10um", "> 1.0 µm", "/0.1 L", "particles", 1),
        (89, "particles25um", "> 2.5 µm", "/0.1 L", "particles", 1),
        (90, "particles50um", "> 5.0 µm", "/0.1 L", "particles", 1),
        (91, "particles100um", "> 10 µm", "/0.1 L", "particles", 1),
        (92, "co2", "CO₂", "ppm", "co2", 1),
        (93, "co2Temperature", "CO₂ sensor temperature", "°C", "co2_t", 1),
        (94, "co2Humidity", "CO₂ sensor humidity", "%", "co2_h", 1),
        (95, "formFormaldehyde", "Formaldehyde", "ppb", "hcho", 1),
        (96, "formHumidity", "HCHO sensor humidity", "%", "hcho_h", 1),
        (97, "formTemperature", "HCHO sensor temperature", "°C", "hcho_t", 1),
        (98, "pm40Standard", "PM4.0", "µg/m³", "pm_std", 1),
        (99, "particles40um", "> 4.0 µm", "/0.1 L", "particles", 1),
        (100, "pmTemperature", "PM sensor temperature", "°C", "pm_t", 1),
        (101, "pmHumidity", "PM sensor humidity", "%", "pm_h", 1),
        (102, "pmVocIdx", "VOC index", "", "voc", 1),
        (103, "pmNoxIdx", "NOx index", "", "nox", 1),
        (104, "particlesTps", "Typical particle size", "µm", "tps", 1),
    ],
    "localStats": [
        (120, "uptimeSeconds", "Uptime", "d", "l_uptime", 1 / 86400),
        (121, "channelUtilization", "Channel utilization", "%", "l_chan", 1),
        (122, "airUtilTx", "Air time (TX)", "%", "l_chan", 1),
        (123, "numPacketsTx", "Packets sent", "", "l_pkts", 1),
        (124, "numPacketsRx", "Packets received", "", "l_pkts", 1),
        (125, "numPacketsRxBad", "Bad packets received", "", "l_bad", 1),
        (126, "numOnlineNodes", "Online nodes", "", "l_nodes", 1),
        (127, "numTotalNodes", "Known nodes", "", "l_nodes", 1),
        (128, "numRxDupe", "Duplicates received", "", "l_relay", 1),
        (129, "numTxRelay", "Packets relayed", "", "l_relay", 1),
        (130, "numTxRelayCanceled", "Relays cancelled", "", "l_relay", 1),
        (131, "heapTotalBytes", "Heap total", "kB", "l_heap", _KIB),
        (132, "heapFreeBytes", "Heap free", "kB", "l_heap", _KIB),
        (133, "numTxDropped", "Packets dropped", "", "l_bad", 1),
        (134, "noiseFloor", "Noise floor", "dBm", "l_noise", 1),
    ],
    "healthMetrics": [
        (140, "heartBpm", "Heart rate", "bpm", "hr", 1),
        (141, "spO2", "SpO₂", "%", "spo2", 1),
        (142, "temperature", "Body temperature", "°C", "btemp", 1),
    ],
    "hostMetrics": [
        (150, "uptimeSeconds", "Uptime", "d", "h_uptime", 1 / 86400),
        (151, "freememBytes", "Free memory", "MB", "h_mem", _MIB),
        (152, "diskfree1Bytes", "Free disk 1", "GB", "h_disk", _GIB),
        (153, "diskfree2Bytes", "Free disk 2", "GB", "h_disk", _GIB),
        (154, "diskfree3Bytes", "Free disk 3", "GB", "h_disk", _GIB),
        (155, "load1", "Load 1 min", "", "h_load", 0.01),
        (156, "load5", "Load 5 min", "", "h_load", 0.01),
        (157, "load15", "Load 15 min", "", "h_load", 0.01),
    ],
    # Measured by the gateway for every node (signal_note): 30-minute buckets.
    "_signal": [
        (200, "rssi", "RSSI, heard directly", "dBm", "sig_rssi", 1),
        (201, "snr", "SNR, heard directly", "dB", "sig_snr", 1),
        (202, "hops", "Hops (fewest)", "", "sig_hops", 1),
        (203, "packets", "Packets heard", "/30 min", "sig_pkts", 1),
    ],
}
TELEMETRY_GROUP_TITLES = {
    "chan": "Channel use", "l_chan": "Channel use", "light": "Light", "wind": "Wind",
    "rain": "Rain", "pwr_v": "Power channels — voltage", "pwr_i": "Power channels — current",
    "pm_std": "Particulate matter", "pm_env": "Particulate matter (environmental)",
    "particles": "Particle counts", "l_pkts": "Packets", "l_bad": "Bad and dropped packets",
    "l_nodes": "Nodes", "l_relay": "Duplicates and relaying", "l_heap": "Memory",
    "h_disk": "Free disk", "h_load": "Load average",
}
# metric id -> dict(id, section, section_title, field, label, unit, group, scale)
TELEMETRY_METRICS: Dict[int, Dict[str, Any]] = {}
for _sec_key, _rows in _TM_DEF.items():
    for (_mid, _field, _label, _unit, _group, _scale) in _rows:
        assert _mid not in TELEMETRY_METRICS, _mid
        TELEMETRY_METRICS[_mid] = {
            "id": _mid, "section": TELEMETRY_SECTIONS[_sec_key][0],
            "section_title": TELEMETRY_SECTIONS[_sec_key][1], "field": _field, "label": _label,
            "unit": _unit, "group": _group, "scale": _scale,
        }

TELEM_LOCK = threading.Lock()
_TELEM_SEEN: Dict[Tuple[int, int], float] = {}     # (from, packet id) -> time, against duplicates


def node_num_from_id(node_id: Optional[str]) -> Optional[int]:
    s = (node_id or "").strip()
    if s.startswith("!"):
        try:
            return int(s[1:], 16)
        except ValueError:
            return None
    return None


def node_id_from_num(num: int) -> str:
    return "!%08x" % (int(num) & 0xFFFFFFFF)


def telemetry_connect(path: Optional[str] = None) -> sqlite3.Connection:
    conn = sqlite3.connect(path or TELEMETRY_DB_PATH, check_same_thread=False)
    conn.execute("PRAGMA journal_mode=WAL;")
    conn.execute("PRAGMA synchronous=NORMAL;")
    with TELEM_LOCK:
        conn.execute("""
            CREATE TABLE IF NOT EXISTS samples (
                node_num INTEGER NOT NULL,
                metric   INTEGER NOT NULL,
                ts       INTEGER NOT NULL,
                value    REAL,
                PRIMARY KEY (node_num, metric, ts)
            ) WITHOUT ROWID""")
        conn.execute("""
            CREATE TABLE IF NOT EXISTS series (
                node_num   INTEGER NOT NULL,
                metric     INTEGER NOT NULL,
                first_ts   INTEGER,
                last_ts    INTEGER,
                last_value REAL,
                n          INTEGER NOT NULL DEFAULT 0,
                PRIMARY KEY (node_num, metric)
            ) WITHOUT ROWID""")
        # Statistics: packets heard per half hour by type and by hops, see stats_note()
        conn.execute("""
            CREATE TABLE IF NOT EXISTS pkt_counts (
                bucket INTEGER NOT NULL,
                kind   TEXT NOT NULL,
                n      INTEGER NOT NULL DEFAULT 0,
                PRIMARY KEY (bucket, kind)
            ) WITHOUT ROWID""")
        conn.commit()
    return conn


def telemetry_extract(packet: Dict[str, Any]) -> Optional[Tuple[int, int, List[Tuple[int, float]]]]:
    """(node_num, ts, [(metric, value)]) of a TELEMETRY_APP packet, or None."""
    dec = packet.get("decoded")
    if not isinstance(dec, dict) or dec.get("portnum") != "TELEMETRY_APP":
        return None
    tel = dec.get("telemetry")
    if not isinstance(tel, dict):
        return None
    num = packet.get("from")
    try:
        num = int(num) if num is not None else node_num_from_id(packet.get("fromId"))
    except (TypeError, ValueError):
        num = node_num_from_id(packet.get("fromId"))
    if num is None:
        return None
    try:
        ts = int(packet.get("rxTime") or utc_ts())
    except (TypeError, ValueError):
        ts = utc_ts()
    items: List[Tuple[int, float]] = []
    for sec_key, rows in _TM_DEF.items():
        sec = tel.get(sec_key)
        if not isinstance(sec, dict):
            continue
        for (mid, field, _l, _u, _g, _s) in rows:
            v = sec.get(field)
            if isinstance(v, bool) or not isinstance(v, (int, float)):
                continue
            v = float(v)
            if v != v or v in (float("inf"), float("-inf")):
                continue
            items.append((mid, v))
    if not items:
        return None
    return int(num) & 0xFFFFFFFF, ts, items


def telemetry_store(conn: sqlite3.Connection, node_num: int, ts: int,
                    items: List[Tuple[int, float]]) -> None:
    with TELEM_LOCK:
        cur = conn.cursor()
        cur.executemany("INSERT OR REPLACE INTO samples(node_num, metric, ts, value) VALUES (?, ?, ?, ?)",
                        [(node_num, m, ts, v) for m, v in items])
        cur.executemany("""
            INSERT INTO series(node_num, metric, first_ts, last_ts, last_value, n) VALUES (?, ?, ?, ?, ?, 1)
            ON CONFLICT(node_num, metric) DO UPDATE SET
                first_ts = MIN(first_ts, excluded.first_ts),
                n = n + 1,
                last_value = CASE WHEN excluded.last_ts >= last_ts THEN excluded.last_value ELSE last_value END,
                last_ts = MAX(last_ts, excluded.last_ts)
        """, [(node_num, m, ts, ts, v) for m, v in items])
        conn.commit()


def telemetry_seen_before(packet: Dict[str, Any]) -> bool:
    """The same packet (sender + id) within 10 minutes counts once."""
    pid, frm = packet.get("id"), packet.get("from")
    if not pid or frm is None:
        return False
    now = time.time()
    key = (int(frm), int(pid))
    with TELEM_LOCK:
        if len(_TELEM_SEEN) > 2000:
            for k in [k for k, t in _TELEM_SEEN.items() if now - t > 600]:
                _TELEM_SEEN.pop(k, None)
        if key in _TELEM_SEEN and now - _TELEM_SEEN[key] < 600:
            return True
        _TELEM_SEEN[key] = now
    return False


def telemetry_retention_days(conn: sqlite3.Connection) -> int:
    try:
        d = int(get_setting(conn, TELEMETRY_RETENTION_KEY, str(TELEMETRY_RETENTION_DEFAULT)))
    except (TypeError, ValueError):
        d = TELEMETRY_RETENTION_DEFAULT
    return max(TELEMETRY_RETENTION_MIN, min(TELEMETRY_RETENTION_MAX, d))


def telemetry_prune(conn: sqlite3.Connection, retention_days: int, now: Optional[int] = None) -> int:
    """Delete samples older than the retention. Works one series at a time
    (a primary-key range each), so the lock is never held for long."""
    cutoff = int(now if now is not None else utc_ts()) - int(retention_days) * 86400
    with TELEM_LOCK:
        pairs = conn.execute("SELECT node_num, metric FROM series WHERE first_ts < ?", (cutoff,)).fetchall()
    removed = 0
    for node_num, metric in pairs:
        with TELEM_LOCK:
            cur = conn.cursor()
            cur.execute("DELETE FROM samples WHERE node_num=? AND metric=? AND ts < ?", (node_num, metric, cutoff))
            removed += cur.rowcount or 0
            first, n = cur.execute("SELECT MIN(ts), COUNT(*) FROM samples WHERE node_num=? AND metric=?",
                                   (node_num, metric)).fetchone()
            if not n:
                cur.execute("DELETE FROM series WHERE node_num=? AND metric=?", (node_num, metric))
            else:
                cur.execute("UPDATE series SET first_ts=?, n=? WHERE node_num=? AND metric=?",
                            (first, n, node_num, metric))
            conn.commit()
    return removed


def telemetry_node_nums(conn: sqlite3.Connection) -> set:
    """Nodes that sent telemetry (not only the gateway's signal measurements)."""
    with TELEM_LOCK:
        return {r[0] for r in conn.execute("SELECT DISTINCT node_num FROM series WHERE metric < 200")}


def telemetry_storage_info(conn: sqlite3.Connection, path: Optional[str] = None) -> Dict[str, Any]:
    path = path or TELEMETRY_DB_PATH
    size = 0
    for p in (path, path + "-wal"):
        try:
            size += os.path.getsize(p)
        except OSError:
            pass
    with TELEM_LOCK:
        nodes, series, points, first = conn.execute(
            "SELECT COUNT(DISTINCT node_num), COUNT(*), COALESCE(SUM(n), 0), MIN(first_ts) FROM series").fetchone()
    info = {"path": os.path.abspath(path), "size_bytes": size, "nodes": nodes or 0, "series": series or 0,
            "points": points or 0, "first_ts": first, "per_year_bytes": None}
    if first:
        age = utc_ts() - int(first)
        if age >= 2 * 86400 and size:
            info["per_year_bytes"] = int(size / age * 365 * 86400)
    return info


# Latest values shown in the node list: metric -> key
_TELEMETRY_LIST_KEYS = {1: "battery", 2: "voltage", 20: "temperature", 21: "humidity", 22: "pressure"}


def telemetry_nodes(conn: sqlite3.Connection, names: Dict[str, Tuple[Optional[str], Optional[str]]]) -> List[Dict[str, Any]]:
    """Nodes that sent telemetry: sections, latest key values, first / last time."""
    with TELEM_LOCK:
        rows = conn.execute("SELECT node_num, metric, first_ts, last_ts, last_value, n FROM series").fetchall()
    by: Dict[int, Dict[str, Any]] = {}
    for num, mid, first, last, val, n in rows:
        meta = TELEMETRY_METRICS.get(mid)
        if not meta:
            continue
        d = by.setdefault(num, {"num": num, "sections": set(), "first_ts": first, "last_ts": last,
                                "points": 0, "latest": {}})
        d["sections"].add(meta["section"])
        d["first_ts"] = min(d["first_ts"] or first, first or d["first_ts"])
        d["last_ts"] = max(d["last_ts"] or 0, last or 0)
        d["points"] += n or 0
        if val is not None and mid in _TELEMETRY_LIST_KEYS:
            d["latest"][_TELEMETRY_LIST_KEYS[mid]] = {"v": round(val * meta["scale"], 4), "ts": last}
    order = [s for s, _t in TELEMETRY_SECTIONS.values()]
    out = []
    for num, d in by.items():
        d["sections"].discard("signal")       # the signal history is on the node page
        if not d["sections"]:
            continue
        nid = node_id_from_num(num)
        ln, sn = names.get(nid, (None, None))
        lat = d["latest"]
        out.append({
            "id": nid, "name": node_display(ln, sn, nid), "short": sn or "",
            "sections": sorted(d["sections"], key=order.index),
            "first_ts": d["first_ts"], "last_ts": d["last_ts"], "points": d["points"],
            **{k: lat.get(k) for k in _TELEMETRY_LIST_KEYS.values()},
        })
    out.sort(key=lambda x: -(x["last_ts"] or 0))
    return out


def _telemetry_bucket(span: int, max_rows: int) -> int:
    if max_rows <= TELEMETRY_RAW_MAX_POINTS:
        return 0
    for b in TELEMETRY_BUCKETS:
        if span / b <= TELEMETRY_TARGET_POINTS:
            return b
    return TELEMETRY_BUCKETS[-1]


def _r(v: Optional[float]) -> Optional[float]:
    return None if v is None else round(v, 4)


def telemetry_query(conn: sqlite3.Connection, node_num: int, t0: int, t1: int) -> Dict[str, Any]:
    """Graph data of one node between t0 and t1, grouped into charts.
    Raw points when there are few; otherwise mean / min / max per time bucket."""
    with TELEM_LOCK:
        mids = [r[0] for r in conn.execute("SELECT metric FROM series WHERE node_num=? ORDER BY metric",
                                           (node_num,)) if r[0] in TELEMETRY_METRICS]
        counts = {m: conn.execute("SELECT COUNT(*) FROM samples WHERE node_num=? AND metric=? AND ts BETWEEN ? AND ?",
                                  (node_num, m, t0, t1)).fetchone()[0] for m in mids}
    bucket = _telemetry_bucket(max(1, t1 - t0), max(counts.values()) if counts else 0)
    groups: Dict[str, Dict[str, Any]] = {}
    for m in mids:
        if not counts.get(m):
            continue
        meta = TELEMETRY_METRICS[m]
        sc = meta["scale"]
        with TELEM_LOCK:
            if bucket:
                pts = conn.execute(f"""
                    SELECT (ts / {bucket}) * {bucket} + {bucket // 2}, AVG(value), MIN(value), MAX(value)
                    FROM samples WHERE node_num=? AND metric=? AND ts BETWEEN ? AND ?
                    GROUP BY ts / {bucket} ORDER BY 1""", (node_num, m, t0, t1)).fetchall()
            else:
                pts = [(t, v, None, None) for t, v in conn.execute(
                    "SELECT ts, value FROM samples WHERE node_num=? AND metric=? AND ts BETWEEN ? AND ? ORDER BY ts",
                    (node_num, m, t0, t1))]
            mn, mean, mx, n = conn.execute(
                "SELECT MIN(value), AVG(value), MAX(value), COUNT(*) FROM samples "
                "WHERE node_num=? AND metric=? AND ts BETWEEN ? AND ?", (node_num, m, t0, t1)).fetchone()
            last = conn.execute("SELECT ts, value FROM samples WHERE node_num=? AND metric=? AND ts BETWEEN ? AND ? "
                                "ORDER BY ts DESC LIMIT 1", (node_num, m, t0, t1)).fetchone()
        g = groups.setdefault(meta["group"], {
            "key": meta["group"], "title": TELEMETRY_GROUP_TITLES.get(meta["group"], meta["label"]),
            "unit": meta["unit"], "section": meta["section"], "section_title": meta["section_title"],
            "order": m, "series": []})
        g["series"].append({
            "metric": m, "label": meta["label"],
            "pts": {int(t): (v * sc, (lo * sc if lo is not None else None), (hi * sc if hi is not None else None))
                    for t, v, lo, hi in pts if v is not None},
            "stats": {"min": _r(mn * sc) if mn is not None else None,
                      "mean": _r(mean * sc) if mean is not None else None,
                      "max": _r(mx * sc) if mx is not None else None,
                      "last": _r(last[1] * sc) if last and last[1] is not None else None,
                      "last_ts": last[0] if last else None, "n": n},
        })
    out_groups = []
    for g in sorted(groups.values(), key=lambda g: g["order"]):
        xs = sorted({t for s in g["series"] for t in s["pts"]})
        # Break the line where data is missing: a gap clearly longer than usual.
        diffs = sorted(b - a for a, b in zip(xs, xs[1:]))
        typical = diffs[len(diffs) // 2] if diffs else 0
        gap = max(3 * typical, int(2.5 * bucket), 600)
        x_out: List[int] = []
        gaps_at = set()
        for i, t in enumerate(xs):
            if i and t - xs[i - 1] > gap:
                x_out.append(xs[i - 1] + 1)
                gaps_at.add(xs[i - 1] + 1)
            x_out.append(t)
        series_out = []
        for s in g["series"]:
            p = s["pts"]
            y = [None if t in gaps_at or t not in p else _r(p[t][0]) for t in x_out]
            ser = {"metric": s["metric"], "label": s["label"], "y": y, "stats": s["stats"]}
            if bucket:
                ser["lo"] = [None if t in gaps_at or t not in p else _r(p[t][1]) for t in x_out]
                ser["hi"] = [None if t in gaps_at or t not in p else _r(p[t][2]) for t in x_out]
            series_out.append(ser)
        out_groups.append({**{k: g[k] for k in ("key", "title", "unit", "section", "section_title")},
                           "x": x_out, "series": series_out})
    return {"node": node_id_from_num(node_num), "t0": t0, "t1": t1, "bucket": bucket, "groups": out_groups}


def telemetry_csv_rows(conn: sqlite3.Connection, node_num: int, t0: int, t1: int) -> Tuple[List[str], List[List[Any]]]:
    """All stored values of one node in [t0, t1], one row per time."""
    with TELEM_LOCK:
        mids = [r[0] for r in conn.execute("SELECT metric FROM series WHERE node_num=? ORDER BY metric",
                                           (node_num,)) if r[0] in TELEMETRY_METRICS]
        rows = conn.execute("SELECT ts, metric, value FROM samples WHERE node_num=? AND ts BETWEEN ? AND ? "
                            "ORDER BY ts", (node_num, t0, t1)).fetchall()
    used = [m for m in mids if any(r[1] == m for r in rows)]
    col = {m: i for i, m in enumerate(used)}
    head = ["time_utc", "unix_time"] + [
        TELEMETRY_METRICS[m]["label"] + (f" ({TELEMETRY_METRICS[m]['unit']})" if TELEMETRY_METRICS[m]["unit"] else "")
        for m in used]
    out: List[List[Any]] = []
    cur_ts, line = None, None
    for ts, m, v in rows:
        if m not in col:
            continue
        if ts != cur_ts:
            line = [iso_utc(ts).replace(" UTC", ""), ts] + [""] * len(used)
            out.append(line)
            cur_ts = ts
        line[2 + col[m]] = "" if v is None else round(v * TELEMETRY_METRICS[m]["scale"], 6)
    return head, out


def _retention_loop() -> None:
    """Every hour: remove positions, telemetry, messages and logs older than their retention.
    The first run waits 10 minutes, so after an update there is time to change
    the retention on the Status page before anything is removed."""
    time.sleep(600)
    while True:
        try:
            n = positions_prune(DB_CONN, position_retention_days(DB_CONN))
            if n:
                print(f"[POSITIONS] removed {n} rows older than the retention")
        except Exception as e:
            print(f"[POSITIONS] prune error: {e}")
        try:
            n = telemetry_prune(TELEM_CONN, telemetry_retention_days(DB_CONN))
            if n:
                print(f"[TELEMETRY] removed {n} rows older than the retention")
        except Exception as e:
            print(f"[TELEMETRY] prune error: {e}")
        try:
            r = messages_prune(DB_CONN)
            if any(r.values()):
                print(f"[MESSAGES] removed old rows: {r}")
        except Exception as e:
            print(f"[MESSAGES] prune error: {e}")
        try:
            relays_prune(DB_CONN)
        except Exception as e:
            print(f"[RELAYS] prune error: {e}")
        try:
            stats_prune(TELEM_CONN, telemetry_retention_days(DB_CONN))
        except Exception as e:
            print(f"[STATS] prune error: {e}")
        time.sleep(RETENTION_INTERVAL_SEC)


def start_retention_thread() -> threading.Thread:
    th = threading.Thread(target=_retention_loop, name="retention", daemon=True)
    th.start()
    return th


# -------------------------
# Signal history (node page): per node and 30-minute bucket, the mean RSSI and
# SNR of the packets heard directly, the fewest hops and the number of packets.
# Stored in telemetry.db as metrics 200-203 (section "Signal"), so the same
# graphs, ranges and retention apply.
# -------------------------
SIGNAL_BUCKET_SEC = 1800
_SIG_ACC: Dict[int, Dict[str, Any]] = {}
_SIG_LOCK = threading.Lock()


def _sig_flush_one(num: int, acc: Dict[str, Any]) -> None:
    items: List[Tuple[int, float]] = []
    if acc["n_direct"]:
        if acc["n_rssi"]:
            items.append((200, acc["rssi_sum"] / acc["n_rssi"]))
        if acc["n_snr"]:
            items.append((201, acc["snr_sum"] / acc["n_snr"]))
    if acc["hops_min"] is not None:
        items.append((202, float(acc["hops_min"])))
    items.append((203, float(acc["packets"])))
    ts = min(acc["bucket"] + SIGNAL_BUCKET_SEC // 2, utc_ts())
    telemetry_store(TELEM_CONN, num, ts, [(m, round(v, 2)) for m, v in items])


def signal_note(num: Optional[int], ts: int, hops: Optional[int], rssi: Any, snr: Any) -> None:
    """Count one packet from node `num` into its current 30-minute bucket."""
    if num is None:
        return
    num = int(num) & 0xFFFFFFFF
    bucket = int(ts) - int(ts) % SIGNAL_BUCKET_SEC
    flush = None
    with _SIG_LOCK:
        acc = _SIG_ACC.get(num)
        if acc is not None and acc["bucket"] != bucket:
            flush, acc = acc, None
        if acc is None:
            acc = {"bucket": bucket, "packets": 0, "n_direct": 0, "rssi_sum": 0.0, "n_rssi": 0,
                   "snr_sum": 0.0, "n_snr": 0, "hops_min": None}
            _SIG_ACC[num] = acc
        acc["packets"] += 1
        if hops is not None:
            acc["hops_min"] = hops if acc["hops_min"] is None else min(acc["hops_min"], hops)
        if hops == 0:
            acc["n_direct"] += 1
            try:
                if rssi is not None:
                    acc["rssi_sum"] += float(rssi)
                    acc["n_rssi"] += 1
                if snr is not None:
                    acc["snr_sum"] += float(snr)
                    acc["n_snr"] += 1
            except (TypeError, ValueError):
                pass
    if flush is not None:
        _sig_flush_one(num, flush)


def signal_flush_old(now: Optional[int] = None) -> int:
    """Store the buckets that have ended (called about once a minute)."""
    now = utc_ts() if now is None else now
    cur_bucket = now - now % SIGNAL_BUCKET_SEC
    done = []
    with _SIG_LOCK:
        for num, acc in list(_SIG_ACC.items()):
            if acc["bucket"] < cur_bucket:
                done.append((num, _SIG_ACC.pop(num)))
    for num, acc in done:
        try:
            _sig_flush_one(num, acc)
        except Exception as e:
            print(f"[GW] signal flush error: {e}")
    return len(done)


SIGNAL_STATE_KEY = "signal_acc_v1"


def signal_save_state(conn: sqlite3.Connection) -> int:
    """When the gateway stops: keep the half hour that is still being counted
    (in the settings table), so that a restart or an update does not lose it."""
    with _SIG_LOCK:
        data = {str(num): dict(acc) for num, acc in _SIG_ACC.items()}
    set_setting(conn, SIGNAL_STATE_KEY, json.dumps(data))
    return len(data)


def signal_load_state(conn: sqlite3.Connection, now: Optional[int] = None) -> int:
    """At start: continue the half hour saved by signal_save_state(). A half
    hour that ended while the gateway was down is stored as it was."""
    raw = get_setting(conn, SIGNAL_STATE_KEY, "")
    if not raw:
        return 0
    set_setting(conn, SIGNAL_STATE_KEY, "")          # use it once
    try:
        data = json.loads(raw)
    except ValueError:
        return 0
    now = utc_ts() if now is None else now
    cur_bucket = now - now % SIGNAL_BUCKET_SEC
    n = 0
    for num_s, acc in (data.items() if isinstance(data, dict) else []):
        try:
            num = int(num_s)
            acc = {"bucket": int(acc["bucket"]), "packets": int(acc["packets"]), "n_direct": int(acc["n_direct"]),
                   "rssi_sum": float(acc["rssi_sum"]), "n_rssi": int(acc["n_rssi"]),
                   "snr_sum": float(acc["snr_sum"]), "n_snr": int(acc["n_snr"]),
                   "hops_min": None if acc.get("hops_min") is None else int(acc["hops_min"])}
        except (KeyError, TypeError, ValueError):
            continue
        if acc["bucket"] > cur_bucket or acc["bucket"] < cur_bucket - 7 * 86400 or acc["packets"] <= 0:
            continue                                     # a clock that jumped, or very old: leave out
        if acc["bucket"] < cur_bucket:
            try:
                _sig_flush_one(num, acc)
            except Exception as e:
                print(f"[GW] signal state flush error: {e}")
        else:
            with _SIG_LOCK:
                have = _SIG_ACC.get(num)
                if have is None or have["bucket"] != acc["bucket"]:
                    _SIG_ACC[num] = acc
                else:                                    # packets counted since the start: add up
                    for k in ("packets", "n_direct", "rssi_sum", "n_rssi", "snr_sum", "n_snr"):
                        have[k] += acc[k]
                    if acc["hops_min"] is not None:
                        have["hops_min"] = acc["hops_min"] if have["hops_min"] is None else min(have["hops_min"], acc["hops_min"])
        n += 1
    return n


# -------------------------
# Links: who hears whom (map overlay, node page)
# -------------------------
# links(a, b, source): node b heard node a with this SNR at time ts.
#   direct   -- the gateway heard a at 0 hops
#   trace    -- consecutive hops of a traceroute
#   neighbor -- NeighborInfo packets (nodes with the neighbor-info module on)
LINK_DIRECT_MIN_INTERVAL = 60
_LINK_LAST: Dict[str, float] = {}


def link_upsert(conn: sqlite3.Connection, a: Optional[str], b: Optional[str], snr: Any, ts: int, source: str) -> None:
    if not a or not b or a == b:
        return
    try:
        snr_v = float(snr) if snr is not None else None
    except (TypeError, ValueError):
        snr_v = None
    with DB_LOCK:
        conn.execute("""
        INSERT INTO links(a, b, source, snr, ts) VALUES (?, ?, ?, ?, ?)
        ON CONFLICT(a, b, source) DO UPDATE SET snr = excluded.snr, ts = excluded.ts
        WHERE excluded.ts >= links.ts
        """, (a, b, source, snr_v, int(ts)))
        conn.commit()


def links_from_traceroute(conn: sqlite3.Connection, view: Dict[str, Any], ts: int) -> int:
    """Each hop heard the previous one with the SNR given at that hop."""
    n = 0
    for path in (view.get("towards") or [], view.get("back") or []):
        for prev, cur in zip(path, path[1:]):
            pid, cid = prev.get("id"), cur.get("id")
            if pid and cid and "!ffffffff" not in (pid.lower(), cid.lower()):   # skip unknown relays
                link_upsert(conn, pid, cid, cur.get("snr"), ts, "trace")
                n += 1
    return n


def links_from_neighborinfo(conn: sqlite3.Connection, packet: Dict[str, Any], ts: int) -> int:
    dec = packet.get("decoded") or {}
    ni = dec.get("neighborinfo") if isinstance(dec, dict) else None
    if not isinstance(ni, dict):
        return 0
    owner = derive_node_id(packet.get("fromId"), ni.get("nodeId") or packet.get("from"))
    n = 0
    for nb in ni.get("neighbors") or []:
        if not isinstance(nb, dict) or nb.get("nodeId") is None:
            continue
        link_upsert(conn, node_id_from_num(int(nb["nodeId"])), owner, nb.get("snr"), ts, "neighbor")
        n += 1
    return n


def links_list(conn: sqlite3.Connection, since: int, node_id: Optional[str] = None) -> List[Dict[str, Any]]:
    """Links seen since `since`, one entry per pair of nodes with both directions:
    {a, b, ab: {snr, ts, source}|None, ba: ...} (the newest report per direction)."""
    with DB_LOCK:
        if node_id:
            rows = conn.execute("SELECT a, b, source, snr, ts FROM links WHERE ts >= ? AND (a = ? OR b = ?)",
                                (since, node_id, node_id)).fetchall()
        else:
            rows = conn.execute("SELECT a, b, source, snr, ts FROM links WHERE ts >= ?", (since,)).fetchall()
    pairs: Dict[Tuple[str, str], Dict[str, Any]] = {}
    for a, b, source, snr, ts in rows:
        key = (a, b) if a < b else (b, a)
        p = pairs.setdefault(key, {"a": key[0], "b": key[1], "ab": None, "ba": None})
        d = "ab" if (a, b) == key else "ba"
        if p[d] is None or ts > p[d]["ts"]:
            p[d] = {"snr": snr, "ts": ts, "source": source}
    return list(pairs.values())


# -------------------------
# Relays: since firmware 2.6 every packet carries the last byte of the node
# number of the node that relayed it to us ("relayNode"). Matched against the
# nodes the gateway hears directly, it usually tells which node passed a
# packet on; with exactly one relay (hops == 1) the whole path is known.
# -------------------------
RELAY_DIRECT_WINDOW = 3 * 86400      # candidates: nodes heard directly in this time
RELAY_KEEP_DAYS = 60
RELAY_SHOW_DAYS = 30
_RELAY_CAND: Dict[str, Any] = {"at": 0.0, "map": {}}


def _last_byte(node_id: str) -> Optional[int]:
    try:
        return int(node_id[1:], 16) & 0xFF if node_id and node_id.startswith("!") else None
    except ValueError:
        return None


def relay_candidates(conn: sqlite3.Connection, byte: int, exclude: Tuple[Optional[str], ...] = ()) -> List[str]:
    """Nodes heard directly by the gateway lately whose node number ends in `byte`."""
    now = time.time()
    if now - _RELAY_CAND["at"] > 60:
        with DB_LOCK:
            rows = conn.execute("SELECT node_id FROM nodes WHERE direct_ts >= ?",
                                (utc_ts() - RELAY_DIRECT_WINDOW,)).fetchall()
        m: Dict[int, List[str]] = {}
        for (nid,) in rows:
            b = _last_byte(nid)
            if b is not None:
                m.setdefault(b, []).append(nid)
        _RELAY_CAND.update(at=now, map=m)
    return [x for x in _RELAY_CAND["map"].get(int(byte) & 0xFF, []) if x not in exclude]


def relay_note(conn: sqlite3.Connection, src: str, hops: Optional[int], relay_byte: Any,
               snr: Any, ts: int, my_id: Optional[str]) -> Optional[str]:
    """Count one packet of `src` by the node that passed it on; returns that node's
    ID when it is known. Also records the links it proves (map, source 'relay')."""
    if not src or hops is None or src == my_id:
        return None
    if hops == 0:
        relayer = "="
    else:
        try:
            b = int(relay_byte) & 0xFF if relay_byte is not None else 0
        except (TypeError, ValueError):
            b = 0
        if not b:
            relayer = "?"
        else:
            cands = relay_candidates(conn, b, (src, my_id))
            relayer = cands[0] if len(cands) == 1 else f"?{b:02x}"
    try:
        snr_v = float(snr) if snr is not None and relayer != "=" else None
    except (TypeError, ValueError):
        snr_v = None
    with DB_LOCK:
        conn.execute("""
        INSERT INTO relays(src, relayer, day, n, n1, last_ts, last_snr) VALUES (?, ?, ?, 1, ?, ?, ?)
        ON CONFLICT(src, relayer, day) DO UPDATE SET n = n + 1, n1 = n1 + excluded.n1,
            last_ts = MAX(COALESCE(last_ts, 0), excluded.last_ts),
            last_snr = COALESCE(excluded.last_snr, last_snr)
        """, (src, relayer, int(ts) // 86400, 1 if hops == 1 else 0, int(ts), snr_v))
        conn.commit()
    if relayer.startswith("!") and my_id:
        now_f = time.time()
        key = "relay:" + relayer
        if now_f - _LINK_LAST.get(key, 0) >= LINK_DIRECT_MIN_INTERVAL:
            _LINK_LAST[key] = now_f
            link_upsert(conn, relayer, my_id, snr, ts, "relay")       # the gateway heard the relay
        if hops == 1:
            key = f"relay:{src}>{relayer}"
            if now_f - _LINK_LAST.get(key, 0) >= LINK_DIRECT_MIN_INTERVAL:
                _LINK_LAST[key] = now_f
                link_upsert(conn, src, relayer, None, ts, "relay")    # the relay heard the source
        return relayer
    return None


def _relay_label(conn: sqlite3.Connection, relayer: str, exclude: Tuple[Optional[str], ...]) -> Dict[str, Any]:
    if relayer == "=":
        return {"kind": "direct", "name": "Directly to the gateway", "id": None}
    if relayer == "?":
        return {"kind": "unknown", "name": "Relay not reported", "id": None,
                "title": "The packet came over hops but did not say which node relayed it (older firmware)"}
    if relayer.startswith("?"):
        cands = relay_candidates(conn, int(relayer[1:], 16), exclude)
        names = [_node_brief(conn, c)["name"] for c in cands]
        return {"kind": "unclear", "name": f"A node ending in {relayer[1:]}", "id": None,
                "title": ("Could be " + " or ".join(names)) if names else
                         "No node ending in these digits was heard directly by the gateway lately"}
    return {"kind": "node", "id": relayer, **_node_brief(conn, relayer)}


def relays_via(conn: sqlite3.Connection, src: str, my_id: Optional[str], days: int = RELAY_SHOW_DAYS) -> List[Dict[str, Any]]:
    """How the packets of `src` reached the gateway (last `days` days), most first."""
    since = utc_ts() // 86400 - days + 1
    with DB_LOCK:
        rows = conn.execute("""SELECT relayer, SUM(n), SUM(n1), MAX(last_ts),
                                      (SELECT r2.last_snr FROM relays r2 WHERE r2.src = r.src AND r2.relayer = r.relayer
                                         AND r2.last_snr IS NOT NULL ORDER BY r2.day DESC LIMIT 1)
                               FROM relays r WHERE src = ? AND day >= ? GROUP BY relayer
                               ORDER BY SUM(n) DESC""", (src, since)).fetchall()
    out = []
    for relayer, n, n1, last, snr in rows:
        out.append({"relayer": _relay_label(conn, relayer, (src, my_id)), "n": n, "n1": n1, "last_ts": last, "snr": snr})
    return out


def relays_for(conn: sqlite3.Connection, relayer: str, days: int = RELAY_SHOW_DAYS) -> List[Dict[str, Any]]:
    """Whose packets `relayer` passed on to the gateway (last `days` days)."""
    since = utc_ts() // 86400 - days + 1
    with DB_LOCK:
        rows = conn.execute("""SELECT src, SUM(n), SUM(n1), MAX(last_ts) FROM relays
                               WHERE relayer = ? AND day >= ? GROUP BY src ORDER BY SUM(n) DESC""",
                            (relayer, since)).fetchall()
    return [{"src": {"id": s, **_node_brief(conn, s)}, "n": n, "n1": n1, "last_ts": last} for s, n, n1, last in rows]


def relays_prune(conn: sqlite3.Connection) -> int:
    with DB_LOCK:
        cur = conn.execute("DELETE FROM relays WHERE day < ?", (utc_ts() // 86400 - RELAY_KEEP_DAYS,))
        conn.commit()
        return cur.rowcount or 0


# -------------------------
# Statistics (Debug -> Statistics): what the gateway has heard over a day, a
# week, a month or a year.
#
# Most of it is counted from what is stored anyway: the signal history
# (telemetry.db, metrics 202/203: fewest hops and packets per node and half
# hour), messages, positions, traceroutes, the service log and the relay counts.
# Two things are counted only for the statistics, from STATS_SINCE_KEY on:
#   - pkt_counts (telemetry.db): packets per half hour by type ("p:<PORTNUM>")
#     and by hops travelled ("h:0" .. "h:7", "h:?"), collected in memory and
#     written once a minute;
#   - nodes.first_seen_ts: when a node was heard for the first time.
# -------------------------
STATS_RANGES = {"24h": (86400, 3600), "7d": (7 * 86400, 6 * 3600),
                "30d": (30 * 86400, 86400), "1y": (365 * 86400, 7 * 86400)}     # period, width of one bar
STATS_CACHE_SEC = {"24h": 20, "7d": 60, "30d": 300, "1y": 900}
STATS_SINCE_KEY = "stats_since_ts"
STATS_PORT_LABELS = {
    "TEXT_MESSAGE_APP": "Text messages", "TEXT_MESSAGE_COMPRESSED_APP": "Text messages (compressed)",
    "POSITION_APP": "Positions", "TELEMETRY_APP": "Telemetry", "NODEINFO_APP": "Node info",
    "ROUTING_APP": "Routing (ACKs and errors)", "TRACEROUTE_APP": "Traceroute",
    "NEIGHBORINFO_APP": "Neighbour info", "ADMIN_APP": "Admin", "WAYPOINT_APP": "Waypoints",
    "MAP_REPORT_APP": "Map reports", "STORE_FORWARD_APP": "Store and forward",
    "RANGE_TEST_APP": "Range test", "DETECTION_SENSOR_APP": "Detection sensor",
    "PAXCOUNTER_APP": "Pax counter", "REMOTE_HARDWARE_APP": "Remote hardware",
    "ATAK_PLUGIN": "ATAK", "ATAK_FORWARDER": "ATAK", "ENCRYPTED": "Encrypted (another channel's key)",
    "UNKNOWN": "Unknown",
}
_STAT_ACC: Dict[Tuple[int, str], int] = {}
_STAT_LOCK = threading.Lock()
_STATS_CACHE: Dict[Tuple[str, int], Tuple[float, Dict[str, Any]]] = {}


def stats_note(ts: int, port: Any, hops: Optional[int]) -> None:
    """Count one heard packet by type and by hops (in memory; stats_flush() stores it)."""
    now = utc_ts()
    ts = int(ts) if ts and abs(int(ts) - now) < 86400 else now       # a radio without a clock
    bucket = ts - ts % SIGNAL_BUCKET_SEC
    p = re.sub(r"[^A-Z0-9_]", "", str(port or "UNKNOWN").upper())[:40] or "UNKNOWN"
    try:
        h = "?" if hops is None else str(max(0, min(int(hops), 7)))
    except (TypeError, ValueError):
        h = "?"
    with _STAT_LOCK:
        for kind in ("p:" + p, "h:" + h):
            _STAT_ACC[(bucket, kind)] = _STAT_ACC.get((bucket, kind), 0) + 1


def stats_flush() -> int:
    """Add the counts collected in memory to pkt_counts (about once a minute and at exit)."""
    with _STAT_LOCK:
        items = list(_STAT_ACC.items())
        _STAT_ACC.clear()
    if not items:
        return 0
    try:
        with TELEM_LOCK:
            TELEM_CONN.executemany("""
                INSERT INTO pkt_counts(bucket, kind, n) VALUES (?, ?, ?)
                ON CONFLICT(bucket, kind) DO UPDATE SET n = n + excluded.n""",
                                   [(b, k, n) for (b, k), n in items])
            TELEM_CONN.commit()
    except Exception:
        with _STAT_LOCK:                     # keep them for the next try
            for key, n in items:
                _STAT_ACC[key] = _STAT_ACC.get(key, 0) + n
        raise
    return len(items)


def stats_prune(conn: sqlite3.Connection, retention_days: int, now: Optional[int] = None) -> int:
    cutoff = int(now if now is not None else utc_ts()) - int(retention_days) * 86400
    with TELEM_LOCK:
        cur = conn.execute("DELETE FROM pkt_counts WHERE bucket < ?", (cutoff,))
        conn.commit()
        return cur.rowcount or 0


def _stats_bucket(ts: int, size: int, off: int) -> int:
    """Start of the bar that holds ts. Bars follow the viewer's clock (off =
    seconds east of UTC): days start at midnight there, weeks on Monday."""
    shift = off + (3 * 86400 if size == 7 * 86400 else 0)        # 1 Jan 1970 was a Thursday
    return (int(ts) + shift) // size * size - shift


def _stats_port_label(port: str) -> str:
    if port in STATS_PORT_LABELS:
        return STATS_PORT_LABELS[port]
    if port.isdigit():
        return "Port " + port
    return port[:-4].replace("_", " ").capitalize() if port.endswith("_APP") else port.replace("_", " ").capitalize()


def stats_query(conn: sqlite3.Connection, tconn: sqlite3.Connection, rng: str, tz_min: int,
                my_id: Optional[str], now: Optional[int] = None) -> Dict[str, Any]:
    """Everything the Statistics tab shows for one period."""
    span, size = STATS_RANGES.get(rng, STATS_RANGES["24h"])
    now = int(now if now is not None else utc_ts())
    off = int(tz_min) * 60
    t0 = _stats_bucket(now - span, size, off)
    nb = (_stats_bucket(now, size, off) - t0) // size + 1
    xs = [t0 + i * size for i in range(nb)]

    def idx(ts: Any) -> int:
        i = (int(ts) - t0) // size
        return i if 0 <= i < nb else -1

    def zeros() -> List[int]:
        return [0] * nb

    my_num = node_num_from_id(my_id) if my_id else None
    try:
        since = int(get_setting(conn, STATS_SINCE_KEY, "0") or 0)
    except (TypeError, ValueError):
        since = 0

    # ---- signal history: packets and fewest hops per node and bar
    per_bar: List[Dict[int, List[Any]]] = [dict() for _ in range(nb)]     # node -> [packets, fewest hops]
    per_node: Dict[int, List[Any]] = {}

    def add_sig(num: int, ts: int, packets: Optional[float], hops: Optional[float]) -> None:
        i = idx(ts)
        if i < 0 or num == my_num:
            return
        for d in (per_bar[i], per_node):
            e = d.get(num)
            if e is None:
                e = d[num] = [0, None]
            if packets:
                e[0] += int(packets)
            if hops is not None and (e[1] is None or hops < e[1]):
                e[1] = int(hops)

    # Summed per node and bar by SQLite, one primary-key range per node, so a year of
    # half hours comes back as a few thousand rows.
    shift = off + (3 * 86400 if size == 7 * 86400 else 0)
    sig_rows = []
    with TELEM_LOCK:
        for metric, agg in ((203, "SUM"), (202, "MIN")):
            sig_rows += [(num, metric, b * size - shift, v) for num, b, v in tconn.execute(f"""
                SELECT s.node_num, (s.ts + ?) / ? AS b, {agg}(s.value)
                FROM series se CROSS JOIN samples s ON s.node_num = se.node_num AND s.metric = se.metric
                WHERE se.metric = ? AND se.last_ts >= ? AND s.ts >= ? AND s.ts <= ?
                GROUP BY s.node_num, b""", (shift, size, metric, t0, t0, now))]
        cnt_rows = tconn.execute("SELECT bucket, kind, n FROM pkt_counts WHERE bucket >= ? AND bucket <= ?",
                                 (t0 - SIGNAL_BUCKET_SEC, now)).fetchall()
        chan_rows = []
        if my_num is not None:
            chan_rows = tconn.execute("SELECT metric, ts, value FROM samples WHERE node_num = ? AND metric IN (3, 4)"
                                      " AND ts >= ? AND ts <= ?", (my_num, t0, now)).fetchall()
    for num, metric, ts, value in sig_rows:
        if value is None:
            continue
        add_sig(num, ts, value if metric == 203 else None, value if metric == 202 else None)
    with _SIG_LOCK:                           # the half hour that is still being counted
        running = [(num, a["bucket"], a["packets"], a["hops_min"]) for num, a in _SIG_ACC.items()]
    for num, bucket, packets, hops in running:
        add_sig(num, bucket, packets, hops)

    nodes_c = {k: zeros() for k in ("h0", "h1", "h2", "h3", "hu")}
    pk_total = zeros()
    for i, d in enumerate(per_bar):
        for packets, hops in d.values():
            pk_total[i] += packets
            nodes_c["hu" if hops is None else "h%d" % min(hops, 3)][i] += 1

    # ---- packets by hops and by type (counted since `since`)
    with _STAT_LOCK:
        cnt_rows = list(cnt_rows) + [(b, k, n) for (b, k), n in _STAT_ACC.items()]
    pk_c = {k: zeros() for k in ("h0", "h1", "h2", "h3", "hu")}
    types: Dict[str, int] = {}
    hop_known = hop_direct = 0
    for bucket, kind, n in cnt_rows:
        i = idx(bucket)
        if i < 0:
            continue
        if kind.startswith("h:"):
            h = kind[2:]
            pk_c["hu" if h == "?" else "h%d" % min(int(h), 3)][i] += n
            if h != "?":
                hop_known += n
                hop_direct += n if h == "0" else 0
        elif kind.startswith("p:"):
            types[kind[2:]] = types.get(kind[2:], 0) + n
    for i in range(nb):       # packets heard before the split was counted: hops not known
        split = sum(pk_c[k][i] for k in pk_c)
        if pk_total[i] > split:
            pk_c["hu"][i] += pk_total[i] - split
        else:
            pk_total[i] = split
    type_total = sum(types.values())
    type_list = [{"port": p, "label": _stats_port_label(p), "n": n}
                 for p, n in sorted(types.items(), key=lambda kv: (-kv[1], kv[0]))]

    # ---- the gateway's own radio: channel utilization and air time, mean per bar
    chan = {3: [[0.0, 0] for _ in range(nb)], 4: [[0.0, 0] for _ in range(nb)]}
    for metric, ts, value in chan_rows:
        i = idx(ts)
        if i >= 0 and value is not None:
            chan[metric][i][0] += value
            chan[metric][i][1] += 1
    chan_out = {name: [round(s / n, 2) if n else None for s, n in chan[m]] for m, name in ((3, "cu"), (4, "air"))}

    # ---- main database
    msg = {k: zeros() for k in ("dm", "bc", "out")}
    channels: Dict[int, List[Any]] = {}          # channel index -> [received, sent, a stored name]
    with DB_LOCK:
        conn.row_factory = sqlite3.Row
        cur = conn.cursor()
        for r in cur.execute(f"""SELECT ts, direction, {BROADCAST_SQL} AS bc, channel, channel_name
                                 FROM messages WHERE ts >= ? AND ts <= ?""", (t0, now)).fetchall():
            i = idx(r["ts"])
            if i < 0:
                continue
            out = r["direction"] == "out"
            msg["out" if out else ("bc" if r["bc"] else "dm")][i] += 1
            if r["bc"]:
                try:        # packets on the primary channel carry no channel number
                    ch = int(r["channel"] or 0)
                except (TypeError, ValueError):
                    ch = 0
                e = channels.setdefault(ch, [0, 0, ""])
                e[1 if out else 0] += 1
                e[2] = e[2] or (r["channel_name"] or "").strip()
        ch_now = {r[0]: (r[1] or "").strip() for r in cur.execute(
            "SELECT ch_index, name FROM channels WHERE device_id = ?", (my_id or "",)).fetchall()}
        pos_n, pos_nodes = cur.execute("SELECT COUNT(*), COUNT(DISTINCT node_id) FROM positions WHERE ts >= ? AND ts <= ?",
                                       (t0, now)).fetchone()
        tr = {r[0]: r[1] for r in cur.execute("SELECT status, COUNT(*) FROM traceroutes WHERE created_ts >= ?"
                                              " GROUP BY status", (t0,)).fetchall()}
        services: Dict[str, List[int]] = {}
        try:
            for service, status, n in cur.execute("SELECT service, status, COUNT(*) FROM service_log WHERE ts >= ?"
                                                  " GROUP BY service, status", (t0,)).fetchall():
                if status in ("req", "fail"):
                    services.setdefault(service or "?", [0, 0])[0 if status == "req" else 1] += n
        except sqlite3.OperationalError:
            pass
        n_heard, n_direct = cur.execute("""SELECT COUNT(*), SUM(CASE WHEN direct_ts >= ? THEN 1 ELSE 0 END)
                                           FROM nodes WHERE last_seen_ts >= ? AND node_id != ?""",
                                        (t0, t0, my_id or "")).fetchone()
        hw = cur.execute("""SELECT COALESCE(NULLIF(TRIM(hw_model), ''), '') AS hw, COUNT(*) AS n FROM nodes
                            WHERE last_seen_ts >= ? AND node_id != ? GROUP BY hw ORDER BY n DESC, hw""",
                         (t0, my_id or "")).fetchall()
        new_rows = cur.execute("""SELECT node_id, long_name, short_name, first_seen_ts FROM nodes
                                  WHERE first_seen_ts >= ? AND node_id != ?
                                    AND (TRIM(COALESCE(long_name, '')) != '' OR TRIM(COALESCE(short_name, '')) != '')
                                  ORDER BY first_seen_ts DESC""", (max(t0, since + 1), my_id or "")).fetchall()
        day0 = t0 // 86400
        rel_direct, rel_total = cur.execute("""SELECT SUM(CASE WHEN relayer = '=' THEN n ELSE 0 END), SUM(n)
                                               FROM relays WHERE day >= ?""", (day0,)).fetchone()
        rel_rows = cur.execute("""SELECT relayer, SUM(n) AS n, COUNT(DISTINCT src) AS srcs FROM relays
                                  WHERE day >= ? AND relayer LIKE '!%' GROUP BY relayer ORDER BY n DESC, relayer LIMIT 8""",
                               (day0,)).fetchall()
        names = {r[0]: (r[1], r[2]) for r in cur.execute("SELECT node_id, long_name, short_name FROM nodes").fetchall()}

    def name_of(node_id: str) -> str:
        ln, sn = names.get(node_id, (None, None))
        return node_display(ln, sn, node_id)

    top = sorted(per_node.items(), key=lambda kv: (-kv[1][0], kv[0]))[:10]
    pk_sum = sum(pk_total)
    top_nodes = [{"id": node_id_from_num(num), "name": name_of(node_id_from_num(num)), "n": e[0], "hops": e[1]}
                 for num, e in top if e[0]]
    hw_named = [{"hw": r["hw"], "n": r["n"]} for r in hw if r["hw"]]
    hw_list = hw_named[:8]
    hw_other = sum(x["n"] for x in hw_named[8:])
    if hw_other:
        hw_list.append({"hw": "other models", "n": hw_other})
    hw_unknown = sum(r["n"] for r in hw if not r["hw"])
    if hw_unknown:
        hw_list.append({"hw": "not known", "n": hw_unknown})

    if hop_known:
        direct_pct: Optional[float] = round(100.0 * hop_direct / hop_known, 1)
    elif rel_total:
        direct_pct = round(100.0 * (rel_direct or 0) / rel_total, 1)
    else:
        direct_pct = None
    tr_total = sum(tr.values())
    return {
        "range": rng, "t0": t0, "t1": now, "bucket": size, "x": xs, "since": since, "my_id": my_id or "",
        "tiles": {
            "nodes": n_heard or 0, "nodes_direct": n_direct or 0,
            "new_nodes": len(new_rows), "packets": pk_sum, "direct_pct": direct_pct,
            "msg_dm": sum(msg["dm"]), "msg_bc": sum(msg["bc"]), "msg_out": sum(msg["out"]),
            "positions": pos_n or 0, "pos_nodes": pos_nodes or 0,
            "traces": tr_total, "traces_ok": tr.get("done", 0),
            "service_req": sum(v[0] for v in services.values()), "service_fail": sum(v[1] for v in services.values()),
        },
        "charts": {"nodes": nodes_c, "packets": pk_c, "messages": msg, "chan": chan_out},
        "tables": {
            "top_nodes": top_nodes, "packets": pk_sum,
            "relays": [{"id": r["relayer"], "name": name_of(r["relayer"]), "n": r["n"], "srcs": r["srcs"]} for r in rel_rows],
            "relay_total": (rel_total or 0) - (rel_direct or 0), "relay_from": day0 * 86400,
            "types": type_list, "type_total": type_total,
            # named as on the Broadcast page: the channel's present name, else the one stored with the message
            "channels": [{"name": ch_now.get(k) or v[2] or ("Primary channel" if k == 0 else "Channel %d" % k),
                          "in": v[0], "out": v[1]}
                         for k, v in sorted(channels.items(), key=lambda kv: (-(kv[1][0] + kv[1][1]), kv[0]))],
            "hardware": hw_list,
            "services": [{"service": k, "req": v[0], "fail": v[1]} for k, v in sorted(services.items(), key=lambda kv: (-kv[1][0], kv[0]))],
            "traces": {"total": tr_total, "done": tr.get("done", 0), "timeout": tr.get("timeout", 0),
                       "failed": tr.get("failed", 0)},
            "new_nodes": [{"id": r["node_id"], "name": node_display(r["long_name"], r["short_name"], r["node_id"]),
                           "ts": r["first_seen_ts"]} for r in new_rows[:12]],
        },
    }


def stats_cached(rng: str, tz_min: int) -> Dict[str, Any]:
    """stats_query() for the page; a long period is counted again only every few minutes."""
    key = (rng, tz_min)
    now = time.time()
    hit = _STATS_CACHE.get(key)
    if hit and hit[0] > now:
        return hit[1]
    data = stats_query(DB_CONN, TELEM_CONN, rng, tz_min, gateway.my_id)
    if len(_STATS_CACHE) > 40:
        _STATS_CACHE.clear()
    _STATS_CACHE[key] = (now + STATS_CACHE_SEC.get(rng, 60), data)
    return data


def links_backfill_traceroutes(conn: sqlite3.Connection, my_id: Optional[str]) -> int:
    """Once: links from the traceroutes stored before links existed."""
    with DB_LOCK:
        conn.row_factory = sqlite3.Row
        rows = conn.execute("SELECT * FROM traceroutes WHERE status = 'done'").fetchall()
    n = 0
    for r in rows:
        try:
            n += links_from_traceroute(conn, tr_view(conn, r, my_id), int(r["done_ts"] or r["created_ts"]))
        except Exception:
            pass
    return n


# -------------------------
# System health (Status page): the Raspberry Pi, the gateway and the radio
# -------------------------
APP_START_TS = utc_ts()

# vcgencmd get_throttled bits: (bit, text, now?)
_THROTTLE_BITS = (
    (0, "under-voltage now", True), (1, "CPU speed capped now", True),
    (2, "throttled now", True), (3, "soft temperature limit now", True),
    (16, "under-voltage has occurred", False), (17, "CPU speed capping has occurred", False),
    (18, "throttling has occurred", False), (19, "soft temperature limit has occurred", False),
)


def _read(path: str) -> Optional[str]:
    try:
        with open(path, "rb") as f:
            return f.read().decode("utf-8", errors="replace").replace("\x00", "").strip()
    except OSError:
        return None


def _pkg_version(name: str) -> str:
    try:
        from importlib.metadata import version
        return version(name)
    except Exception:
        return ""


def system_info() -> Dict[str, Any]:
    """Best-effort facts about the computer the gateway runs on (Linux / Pi)."""
    import platform
    import shutil
    import subprocess
    info: Dict[str, Any] = {"model": _read("/proc/device-tree/model") or platform.machine(),
                            "os": "", "kernel": platform.release(), "python": platform.python_version()}
    osr = _read("/etc/os-release") or ""
    m = re.search(r'^PRETTY_NAME="?([^"\n]+)', osr, re.M)
    info["os"] = m.group(1) if m else platform.system()
    t = _read("/sys/class/thermal/thermal_zone0/temp")
    try:
        info["cpu_temp"] = round(int(t) / 1000.0, 1) if t else None
    except ValueError:
        info["cpu_temp"] = None
    info["throttle_now"], info["throttle_past"] = [], []
    info["throttle_known"] = False
    vc = shutil.which("vcgencmd")
    if vc:
        try:
            out = subprocess.run([vc, "get_throttled"], capture_output=True, text=True, timeout=3).stdout
            mm = re.search(r"0x([0-9a-fA-F]+)", out or "")
            if mm:
                val = int(mm.group(1), 16)
                info["throttle_known"] = True
                for bit, text, now_flag in _THROTTLE_BITS:
                    if val & (1 << bit):
                        info["throttle_now" if now_flag else "throttle_past"].append(text)
        except Exception:
            pass
    try:
        la = os.getloadavg()
        info["load"] = [round(x, 2) for x in la]
    except OSError:
        info["load"] = None
    info["cpus"] = os.cpu_count() or 1
    mem = {}
    for line in (_read("/proc/meminfo") or "").splitlines():
        k, _, v = line.partition(":")
        if k in ("MemTotal", "MemAvailable"):
            try:
                mem[k] = int(v.strip().split()[0]) * 1024
            except (ValueError, IndexError):
                pass
    info["mem_total"] = mem.get("MemTotal")
    info["mem_avail"] = mem.get("MemAvailable")
    try:
        du = shutil.disk_usage(os.path.dirname(os.path.abspath(DB_PATH)) or ".")
        info["disk_total"], info["disk_free"] = du.total, du.free
    except OSError:
        info["disk_total"] = info["disk_free"] = None
    up = _read("/proc/uptime")
    try:
        info["uptime_sec"] = int(float(up.split()[0])) if up else None
    except ValueError:
        info["uptime_sec"] = None
    rss = re.search(r"^VmRSS:\s+(\d+)\s+kB", _read("/proc/self/status") or "", re.M)
    info["gw_rss"] = int(rss.group(1)) * 1024 if rss else None
    info["gw_start_ts"] = APP_START_TS
    info["versions"] = {"meshtastic": _pkg_version("meshtastic"), "flask": _pkg_version("flask")}
    sizes = {}
    for label, path in (("main", DB_PATH), ("telemetry", TELEMETRY_DB_PATH)):
        n = 0
        for p in (path, path + "-wal"):
            try:
                n += os.path.getsize(p)
            except OSError:
                pass
        sizes[label] = n
    info["db_sizes"] = sizes
    return info


def radio_info(iface: Any) -> Dict[str, Any]:
    """Firmware, hardware, region, preset and role as the radio reports them."""
    out: Dict[str, Any] = {}
    if iface is None:
        return out
    try:
        from google.protobuf.json_format import MessageToDict
    except Exception:
        return out
    try:
        md = getattr(iface, "metadata", None)
        if md is not None:
            d = MessageToDict(md)
            out["firmware"] = d.get("firmwareVersion", "")
            out["hw_model"] = d.get("hwModel", "")
    except Exception:
        pass
    try:
        lc = getattr(getattr(iface, "localNode", None), "localConfig", None)
        if lc is not None:
            d = MessageToDict(lc)
            lora = d.get("lora", {})
            out["region"] = lora.get("region", "")
            out["preset"] = lora.get("modemPreset", "LONG_FAST") if lora.get("usePreset", True) else "custom"
            out["hop_limit"] = lora.get("hopLimit")
            out["tx_power"] = lora.get("txPower")
            out["role"] = d.get("device", {}).get("role", "CLIENT")
    except Exception:
        pass
    try:
        mi = getattr(iface, "myInfo", None)
        if mi is not None:
            d = MessageToDict(mi)
            out["reboot_count"] = d.get("rebootCount")
    except Exception:
        pass
    return out


def fmt_bytes(n: Optional[float]) -> str:
    if n is None:
        return "—"
    for unit in ("B", "kB", "MB", "GB", "TB"):
        if abs(n) < 1024 or unit == "TB":
            return f"{n:.0f} {unit}" if unit in ("B", "kB") else f"{n:.1f} {unit}"
        n /= 1024.0
    return f"{n:.1f} TB"


def fmt_duration(sec: Optional[int]) -> str:
    if sec is None:
        return "—"
    d, r = divmod(int(sec), 86400)
    h, r = divmod(r, 3600)
    m = r // 60
    return (f"{d} d {h} h" if d else f"{h} h {m} min" if h else f"{m} min")


class Gateway:
    def __init__(self, host: str, conn: sqlite3.Connection):
        self.my_id = None
        self.host = host
        self.db = conn
        self.iface: Optional[TCPInterface] = None
        self.stop_event = threading.Event()
        self._last_node_refresh_ts: int = 0
        # Connection health: time of the last packet from the radio, and since
        # when the library has reported the connection lost (None = fine).
        self.last_rx_ts: int = 0
        self.connected_since: int = 0
        self._down_since: Optional[int] = None
        # Service replies (METAR/TAF/Solar) run on their own worker thread so
        # the HTTP fetch + reply delay never blocks the radio receive thread.
        self.svc_queue: "queue.Queue[Dict[str, Any]]" = queue.Queue(maxsize=SERVICE_QUEUE_MAX)
        self._svc_thread = threading.Thread(target=self._service_worker,
                                            name="service-worker", daemon=True)
        self._svc_thread.start()

        pub.subscribe(self.on_text, "meshtastic.receive.text")
        pub.subscribe(self.on_any_packet, "meshtastic.receive")
        # ROUTING_APP packets carry ACK / MAX_RETRANSMIT / NAK for our sent DMs.
        # This pubsub path is more reliable across meshtastic-python versions than
        # the onResponse= kwarg to sendText, so we use it as the primary ACK route.
        try:
            pub.subscribe(self.on_routing, "meshtastic.receive.routing")
        except Exception as e:
            print(f"[GW] routing pubsub subscribe failed: {e}")
        try:
            pub.subscribe(self.on_connection_lost, "meshtastic.connection.lost")
            pub.subscribe(self.on_connection_established, "meshtastic.connection.established")
        except Exception as e:
            print(f"[GW] connection pubsub subscribe failed: {e}")

    # ---- connection health ----------------------------------------------
    def on_connection_lost(self, interface=None, **_kw) -> None:
        if interface is not None and interface is not self.iface:
            return
        if self._down_since is None:
            self._down_since = utc_ts()
        print("[GW] connection to the radio lost (the library tries to reconnect)")

    def on_connection_established(self, interface=None, **_kw) -> None:
        if interface is not None and self.iface is not None and interface is not self.iface:
            return
        self._down_since = None

    def is_connected(self) -> bool:
        """True when there is a connection object and the library says it is up."""
        iface = self.iface
        if iface is None:
            return False
        ev = getattr(iface, "isConnected", None)
        try:
            return ev.is_set() if ev is not None else True
        except Exception:
            return True

    def connection_problem(self) -> Optional[str]:
        """Why the connection should be rebuilt, or None when it looks fine."""
        if self.iface is None:
            return None
        now = utc_ts()
        if not self.is_connected():
            if self._down_since is None:
                self._down_since = now
        elif self._down_since is not None and self.is_connected():
            self._down_since = None
        if self._down_since is not None and now - self._down_since >= CONNECTION_LOST_GRACE_SEC:
            return f"radio connection down for {now - self._down_since} s"
        last = max(self.last_rx_ts, self.connected_since)
        if last and now - last >= CONNECTION_SILENCE_SEC:
            return f"nothing received from the radio for {(now - last) // 60} min"
        return None

    def connect(self) -> TCPInterface:
        print(f"[GW] Connecting to Meshtastic TCP: {self.host}")
        iface = TCPInterface(hostname=self.host)
        print("[GW] Connected.")
        self.iface = iface
        self.connected_since = utc_ts()
        self._down_since = None
        self._resolve_my_id()
        self.seed_nodes_from_iface()
        # Once: map links from the traceroutes made before links were kept.
        if self.my_id and get_setting(self.db, "links_backfill_v1", "") != "1":
            try:
                n = links_backfill_traceroutes(self.db, self.my_id)
                print(f"[GW] links from earlier traceroutes: {n}")
            except Exception as e:
                print(f"[GW] links backfill error: {e}")
            set_setting(self.db, "links_backfill_v1", "1")
        self._last_node_refresh_ts = 0
        self.refresh_nodes_from_iface(force=True)
        self.refresh_channels_from_iface()
        return iface

    def _resolve_my_id(self) -> None:
        """Resolve and cache this gateway radio's own node id (e.g. '!db29583c')."""
        if not self.iface:
            return
        try:
            info = self.iface.getMyNodeInfo()
        except Exception:
            info = None
        my_id = None
        try:
            if isinstance(info, dict):
                my_id = (info.get("user") or {}).get("id") or info.get("id")
            if not my_id:
                num = getattr(self.iface, "myInfo", None)
                if num is not None:
                    num_val = getattr(num, "my_node_num", None)
                    if num_val is not None:
                        my_id = int_to_node_id(num_val)
        except Exception:
            pass
        if my_id:
            self.my_id = str(my_id)
            print(f"[GW] Local device id: {self.my_id}")

    def refresh_channels_from_iface(self) -> None:
        """Read channel list from the connected device and upsert into the channels table."""
        if not self.iface:
            return
        if not self.my_id:
            self._resolve_my_id()
        device_id = self.my_id
        if not device_id:
            return
        try:
            local = getattr(self.iface, "localNode", None)
            channels = getattr(local, "channels", None) if local else None
            if not channels:
                return
        except Exception:
            return

        for ch in channels:
            try:
                idx = int(getattr(ch, "index", 0))
                role_val = getattr(ch, "role", 0)
                if hasattr(role_val, "name"):
                    role_str = role_val.name
                else:
                    role_str = {0: "DISABLED", 1: "PRIMARY", 2: "SECONDARY"}.get(int(role_val), str(role_val))
                settings = getattr(ch, "settings", None)
                name = ""
                if settings is not None:
                    name = getattr(settings, "name", "") or ""
                upsert_channel(self.db, device_id, idx, name, role_str)
            except Exception as e:
                print(f"[GW] channel refresh error: {e}")

    def seed_nodes_from_iface(self) -> None:
        if not self.iface:
            return
        try:
            nodes = getattr(self.iface, "nodes", {}) or {}
        except Exception:
            nodes = {}

        # A copy: the radio thread may add a node while we go through the list.
        for node_id, node in list(nodes.items()):
            if not isinstance(node, dict):
                continue
            user = node.get("user", {}) if isinstance(node.get("user"), dict) else {}
            pos = parse_position_from_node(node)

            resolved_id = str(user.get("id") or node_id)
            if not resolved_id:
                continue

            upsert_node(
                self.db,
                node_id=resolved_id,
                node_num=node.get("num"),
                long_name=user.get("longName"),
                short_name=user.get("shortName"),
                hw_model=user.get("hwModel"),
                macaddr=user.get("macaddr"),
                last_seen_ts=node.get("lastHeard"),
                lat=pos["lat"] if pos else None,
                lon=pos["lon"] if pos else None,
                alt=pos.get("alt") if pos else None,
                pos_ts=pos.get("time") if pos else None,
            )

            if pos and pos.get("time"):
                insert_position(self.db, resolved_id, int(pos["time"]), pos["lat"], pos["lon"], pos.get("alt"))

    def refresh_nodes_from_iface(self, force: bool = False) -> None:
        """Refresh long/short name + HW fields from iface.nodes (late-arriving / changed names)."""
        if not self.iface:
            return
        now = utc_ts()
        if not force and (now - self._last_node_refresh_ts) < NODE_REFRESH_INTERVAL_SEC:
            return
        self._last_node_refresh_ts = now

        try:
            nodes = getattr(self.iface, "nodes", {}) or {}
        except Exception:
            nodes = {}

        # A copy: the radio thread may add a node while we go through the list.
        for node_id, node in list(nodes.items()):
            if not isinstance(node, dict):
                continue
            user = node.get("user", {}) if isinstance(node.get("user"), dict) else {}
            resolved_id = str(user.get("id") or node_id)
            if not resolved_id:
                continue
            pos = parse_position_from_node(node)
            upsert_node(
                self.db,
                node_id=resolved_id,
                node_num=node.get("num"),
                long_name=user.get("longName"),
                short_name=user.get("shortName"),
                hw_model=user.get("hwModel"),
                macaddr=user.get("macaddr"),
                last_seen_ts=node.get("lastHeard"),
                lat=pos["lat"] if pos else None,
                lon=pos["lon"] if pos else None,
                alt=pos.get("alt") if pos else None,
                pos_ts=pos.get("time") if pos else None,
            )

    def on_any_packet(self, packet, interface):
        self.last_rx_ts = utc_ts()
        try:
            if isinstance(packet, dict):
                debug_add(packet)
            else:
                debug_add({"raw": str(packet)})
        except Exception as e:
            print(f"[GW] on_any_packet error: {e}")

        try:
            if not isinstance(packet, dict):
                return

            from_id_raw = packet.get("fromId")
            from_num = packet.get("from")
            from_id = derive_node_id(from_id_raw, from_num)
            rx_rssi = packet.get("rxRssi")
            rx_snr = packet.get("rxSnr")
            rx_time = int(packet.get("rxTime", utc_ts()))

            # refresh node metadata periodically
            try:
                self.refresh_nodes_from_iface()
            except Exception:
                pass

            # Traceroute answers (backup path; normally onResponse handles them)
            dec_tr = packet.get("decoded")
            if isinstance(dec_tr, dict) and dec_tr.get("portnum") == "TRACEROUTE_APP" and dec_tr.get("requestId"):
                try:
                    self._handle_traceroute_packet(packet)
                except Exception as e:
                    print(f"[GW] traceroute packet error: {e}")

            # Telemetry (battery, sensors ...) -> telemetry.db for the graphs
            if isinstance(dec_tr, dict) and dec_tr.get("portnum") == "TELEMETRY_APP":
                try:
                    tm = telemetry_extract(packet)
                    if tm and not telemetry_seen_before(packet):
                        telemetry_store(TELEM_CONN, *tm)
                except Exception as e:
                    print(f"[GW] telemetry error: {e}")

            # Neighbour reports -> links (who hears whom)
            if isinstance(dec_tr, dict) and dec_tr.get("portnum") == "NEIGHBORINFO_APP":
                try:
                    links_from_neighborinfo(self.db, packet, rx_time)
                except Exception as e:
                    print(f"[GW] neighborinfo error: {e}")

            # Robust text logging: some setups don't emit meshtastic.receive.text
            decoded = packet.get("decoded")
            if isinstance(decoded, dict):
                if decoded.get("portnum") == "TEXT_MESSAGE_APP" or decoded.get("text") is not None:
                    self._handle_text_packet(packet)

            # Update last_seen and (if present) position
            if from_id is None:
                return
            pos = parse_position_from_packet(packet)
            # Hops travelled = hopStart - hopLimit (only when both present and consistent).
            hop_start_v = packet.get("hopStart")
            hop_limit_v = packet.get("hopLimit")
            hops_v = None
            try:
                if hop_start_v is not None and hop_limit_v is not None:
                    hs = int(hop_start_v)
                    hl = int(hop_limit_v)
                    if hs >= hl >= 0:
                        hops_v = hs - hl
            except Exception:
                hops_v = None
            upsert_node(
                self.db,
                node_id=from_id or "",
                node_num=from_num,
                last_seen_ts=rx_time,
                last_rssi=rx_rssi,
                last_snr=rx_snr,
                lat=pos["lat"] if pos else None,
                lon=pos["lon"] if pos else None,
                alt=pos.get("alt") if pos else None,
                pos_ts=int(pos.get("time")) if pos and pos.get("time") else None,
                last_hops=hops_v,
            )
            if hops_v == 0:
                try:
                    update_node_direct_signal(self.db, from_id or "", rx_rssi, rx_snr, rx_time)
                except Exception:
                    pass
            # Signal history (node page) and the link "this node -> gateway" (map)
            if from_id and from_id != self.my_id:
                try:
                    signal_note(node_num_from_id(from_id), rx_time, hops_v, rx_rssi, rx_snr)
                except Exception as e:
                    print(f"[GW] signal history error: {e}")
                try:      # statistics: by type and by hops
                    stats_note(rx_time, decoded.get("portnum") if isinstance(decoded, dict)
                               else ("ENCRYPTED" if packet.get("encrypted") is not None else None), hops_v)
                except Exception as e:
                    print(f"[GW] statistics error: {e}")
                if hops_v == 0 and rx_snr is not None and self.my_id:
                    now_f = time.time()
                    if now_f - _LINK_LAST.get(from_id, 0) >= LINK_DIRECT_MIN_INTERVAL:
                        _LINK_LAST[from_id] = now_f
                        try:
                            link_upsert(self.db, from_id, self.my_id, rx_snr, rx_time, "direct")
                        except Exception as e:
                            print(f"[GW] link error: {e}")
                # Which node passed it on (node page "Heard via", map links)
                if not packet.get("viaMqtt"):
                    try:
                        relay_note(self.db, from_id, hops_v, packet.get("relayNode"), rx_snr, rx_time, self.my_id)
                    except Exception as e:
                        print(f"[GW] relay note error: {e}")

            if pos:
                # The fix time from the node; the receive time when it has none or
                # it is clearly wrong (a node without a proper clock, or one that
                # runs ahead: a fix cannot be newer than the packet).
                p_ts = int(pos.get("time") or 0)
                rx_ts = int(rx_time or utc_ts())
                if not p_ts or abs(p_ts - rx_ts) > 7 * 86400 or p_ts > rx_ts + 3600:
                    p_ts = rx_ts
                insert_position(self.db, from_id or "", p_ts, pos["lat"], pos["lon"], pos.get("alt"))

        except Exception as e:
            print(f"[GW] on_any_packet error: {e}")

    def on_text(self, packet, interface):
        try:
            if isinstance(packet, dict):
                self._handle_text_packet(packet)
        except Exception as e:
            print("[GW] Failed to log incoming text:", e)

    def _handle_text_packet(self, packet: Dict[str, Any]) -> None:
        """Shared by on_text and on_any_packet (whichever fires first wins;
        the packet-id de-dup makes the second call a no-op). Logs the text
        to the DB unless it is a service command, and queues service replies."""
        pid = packet.get("id")
        try:
            pid_int = int(pid) if pid is not None else None
        except Exception:
            pid_int = None
        if _seen_text_packet_id(pid_int):
            return
        txt = safe_get(packet, "decoded", "text", default="") or ""
        try:
            # Skip storing service-command DMs (e.g. "wx EFHK") in the Inbox.
            if not is_service_command(txt):
                ch_name = channel_name_for(self.db, self.my_id, safe_get(packet, "channel", default=None))
                log_incoming_text(self.db, packet, channel_name=ch_name)
        except Exception as e:
            print(f"[GW] Failed to log incoming text: {e}")
        try:
            self._maybe_queue_service(packet, txt)
        except Exception as e:
            try:
                debug_add({'ts': iso_now(), 'type': 'svc', 'note': f'service dispatch error: {e}'})
            except Exception:
                pass
        print(f"[GW] IN {packet.get('fromId')} -> {packet.get('toId')}: {txt}")

    def _maybe_queue_service(self, packet: Dict[str, Any], text_in: str) -> None:
        """If text_in is a service command sent as a DM, queue a reply job."""
        cmd = match_service_command(text_in)
        if not cmd:
            return
        service, query = cmd
        to_id = packet.get("toId") or int_to_node_id(packet.get("to"))
        sender_id = packet.get("fromId") or int_to_node_id(packet.get("from"))
        if not to_id or not sender_id or is_broadcast_id(to_id):
            return  # services only answer private DMs
        ch = packet.get("channel")
        try:
            ch_i = int(ch) if ch is not None else None
        except Exception:
            ch_i = None
        if service == "help" or service_enabled(self.db, service):
            if not service_rate_ok(sender_id, service):
                log_service_event(self.db, service, sender_id, to_id, (query or service).upper() if service in ("help", "trace") else query,
                                  "limited", "too many requests from this node, no reply")
                return
        if service == "help":
            # Always answers (also when the services are switched off).
            log_service_event(self.db, "help", sender_id, to_id, "HELP", "req", "")
            self._queue_service_reply("help", "HELP", sender_id, to_id, ch_i, help_text(self.db))
            return
        if not service_enabled(self.db, service):
            # Switched off: no reply (saves airtime), but note that someone asked.
            log_service_event(self.db, service, sender_id, to_id, query, "off", "")
            return
        if service == "trace":
            # Traceroute back to the sender; the reply is sent when the answer
            # arrives (or times out). Use as many hops as the request needed.
            log_service_event(self.db, "trace", sender_id, to_id, "TRACE", "req", "")
            busy, wait = tr_busy(self.db)
            if busy or wait > 0:
                msg = f"Trace busy, try again in {max(wait, TRACEROUTE_MIN_INTERVAL_SEC)} s."
                self._queue_service_reply("trace", "TRACE", sender_id, to_id, ch_i, msg)
                return
            hs, hl = packet.get("hopStart"), packet.get("hopLimit")
            try:
                hops = int(hs) - int(hl) + 1 if hs is not None and hl is not None else TRACEROUTE_DEFAULT_HOPS
            except Exception:
                hops = TRACEROUTE_DEFAULT_HOPS
            hops = max(TRACEROUTE_DEFAULT_HOPS, min(hops, 7))
            tr_insert(self.db, sender_id, hops, source="cmd", requested_by=sender_id)
            return
        if service == "ping":
            log_service_event(self.db, "ping", sender_id, to_id, "PING", "req", "")
            self._queue_service_reply("ping", "PING", sender_id, to_id, ch_i,
                                      ping_reply(packet, self._own_short_name()))
            return
        if service == "fcast" and not query:
            # No place: the asking node's own position, else the gateway's.
            pos = node_position(self.db, sender_id)
            if pos:
                query = f"@{pos[0]:.4f},{pos[1]:.4f}"
            else:
                pos = node_position(self.db, self.my_id) if self.my_id else None
                if pos:
                    query = f"@{pos[0]:.4f},{pos[1]:.4f}#gw"
        job = {"service": service, "query": query, "sender_id": sender_id,
               "to_id": to_id, "channel": ch_i}
        try:
            self.svc_queue.put_nowait(job)
        except queue.Full:
            log_service_event(self.db, service, sender_id, to_id, query, "fail", "service queue full")

    def _own_short_name(self) -> str:
        if not self.my_id:
            return ""
        with DB_LOCK:
            r = self.db.execute("SELECT short_name FROM nodes WHERE node_id = ?", (self.my_id,)).fetchone()
        return (r[0] or "").strip() if r else ""

    def _queue_service_reply(self, service: str, query: str, sender_id: str, to_id: Optional[str],
                             channel: Optional[int], reply: str) -> None:
        """Queue a ready-made service reply (used by cmd trace)."""
        job = {"service": service, "query": query, "sender_id": sender_id, "to_id": to_id,
               "channel": channel, "reply": reply, "logged": True}
        try:
            self.svc_queue.put_nowait(job)
        except queue.Full:
            log_service_event(self.db, service, sender_id, to_id, query, "fail", "service queue full")

    def _service_worker(self) -> None:
        while not self.stop_event.is_set():
            try:
                job = self.svc_queue.get(timeout=1)
            except queue.Empty:
                continue
            try:
                self._run_service_job(job)
            except Exception as e:
                print(f"[GW] service worker error: {e}")
                try:
                    debug_add({'ts': iso_now(), 'type': 'svc', 'note': f'service worker error: {e}'})
                except Exception:
                    pass

    def _run_service_job(self, job: Dict[str, Any]) -> None:
        service = job["service"]; query = job["query"]
        sender_id = job["sender_id"]; to_id = job["to_id"]
        if not job.get("logged"):
            log_service_event(self.db, service, sender_id, to_id, query, "req", "")
        if job.get("reply") is not None:
            reply = job["reply"]
        else:
            builder = SERVICE_REPLY_BUILDERS.get(service)
            try:
                reply = builder(query) if builder else f"Unknown service {service}"
            except Exception as e:
                # The data source answered something unexpected: say so instead of
                # leaving the node without an answer, and note it in the log.
                print(f"[GW] service {service} failed: {e.__class__.__name__}: {e}")
                log_service_event(self.db, service, sender_id, to_id, query, "fail",
                                  f"{e.__class__.__name__}: {e}")
                reply = f"{service}: not available right now, please try again later."
        reply = fit_text(reply)
        try:
            delay = int(get_setting(self.db, METAR_DELAY_KEY, "3") or 3)
        except Exception:
            delay = 3
        time.sleep(max(0, min(delay, 60)))
        sent_ok = False
        if self.iface is not None:
            try:
                # DM reply; channel index is not required for PKI DMs
                self.iface.sendText(reply, destinationId=sender_id)
                sent_ok = True
                log_service_event(self.db, service, sender_id, to_id, query, "ok", reply)
            except Exception as e_send:
                debug_add({'ts': iso_now(), 'fromId': sender_id, 'type': 'svc', 'note': f'{service} sendText failed: {e_send}'})
                log_service_event(self.db, service, sender_id, to_id, query, "fail", f"sendText: {e_send}")
        if not sent_ok:
            try:
                queue_outbox(self.db, sender_id, job.get("channel"), reply)
                log_service_event(self.db, service, sender_id, to_id, query, "queued", reply)
            except Exception as e_q:
                debug_add({'ts': iso_now(), 'fromId': sender_id, 'type': 'svc', 'note': f'{service} queue failed: {e_q}'})
                log_service_event(self.db, service, sender_id, to_id, query, "fail", f"queue: {e_q}")

    # ---- traceroute -----------------------------------------------------
    def _process_traceroutes(self) -> None:
        """Called from the gateway loop: time out old requests, send the next one."""
        now = utc_ts()
        conn = self.db
        conn.row_factory = sqlite3.Row
        with DB_LOCK:
            cur = conn.cursor()
            cur.execute("SELECT id, sent_ts, hop_limit FROM traceroutes WHERE status = 'sent'")
            waiting = cur.fetchall()
        for r in waiting:
            if r["sent_ts"] and now > int(r["sent_ts"]) + traceroute_timeout_sec(r["hop_limit"]):
                self._finish_traceroute(r["id"], status="timeout", error="no answer")
        if self.iface is None:
            return
        busy, wait = tr_busy(conn)
        with DB_LOCK:
            cur = conn.cursor()
            cur.execute("SELECT COUNT(*) FROM traceroutes WHERE status = 'sent'")
            in_flight = int(cur.fetchone()[0] or 0)
            cur.execute("SELECT * FROM traceroutes WHERE status = 'queued' ORDER BY id ASC LIMIT 1")
            nxt = cur.fetchone()
        if not nxt or in_flight or wait > 0:
            return
        try:
            mesh_pb2, portnums_pb2 = _mesh_protos()
            pkt = self.iface.sendData(
                mesh_pb2.RouteDiscovery(),
                destinationId=nxt["target_id"],
                portNum=portnums_pb2.PortNum.TRACEROUTE_APP,
                wantResponse=True,
                onResponse=self._on_traceroute_response,
                channelIndex=0,
                hopLimit=int(nxt["hop_limit"] or TRACEROUTE_DEFAULT_HOPS),
            )
            pid = None
            try:
                pid = int(pkt.get("id")) if isinstance(pkt, dict) else int(getattr(pkt, "id", 0)) or None
            except Exception:
                pid = None
            tr_update(conn, nxt["id"], status="sent", packet_id=pid, sent_ts=utc_ts())
            print(f"[GW] TRACEROUTE id={nxt['id']} -> {nxt['target_id']} hops={nxt['hop_limit']} pkt={pid}")
        except Exception as e:
            print(f"[GW] traceroute send failed: {e}")
            self._finish_traceroute(nxt["id"], status="failed", error=f"send failed: {e}"[:200])

    def _on_traceroute_response(self, packet) -> None:
        try:
            self._handle_traceroute_packet(packet)
        except Exception as e:
            print(f"[GW] traceroute response error: {e}")

    def _handle_traceroute_packet(self, packet: Dict[str, Any]) -> None:
        """Match an answer (TRACEROUTE_APP, or ROUTING_APP with an error) to the
        waiting request by packet id and store the route."""
        if not isinstance(packet, dict):
            return
        dec = packet.get("decoded") or {}
        rid = dec.get("requestId") or packet.get("requestId")
        if rid is None:
            return
        try:
            rid = int(rid)
        except Exception:
            return
        conn = self.db
        conn.row_factory = sqlite3.Row
        with DB_LOCK:
            cur = conn.cursor()
            cur.execute("SELECT id FROM traceroutes WHERE packet_id = ? AND status = 'sent' LIMIT 1", (rid,))
            r = cur.fetchone()
        if not r:
            return
        if dec.get("portnum") == "ROUTING_APP":
            err = (dec.get("routing") or {}).get("errorReason", "NONE")
            err = err.name if hasattr(err, "name") else str(err)
            if err.upper() in ("NONE", "0"):
                return            # plain ACK from a relay; keep waiting for the answer
            self._finish_traceroute(r["id"], status="failed", error=err.upper())
            return
        rd = parse_route_discovery(packet)
        if rd is None:
            return
        self._finish_traceroute(r["id"], status="done",
                                route_json=json.dumps(rd["route"]),
                                snr_towards_json=json.dumps(rd["snr_towards"]),
                                route_back_json=json.dumps(rd["route_back"]),
                                snr_back_json=json.dumps(rd["snr_back"]))

    def _finish_traceroute(self, tr_id: int, status: str, **fields: Any) -> None:
        ts = utc_ts()
        cols = {"status": status, "done_ts": ts, "done_ts_iso": iso_utc(ts), **fields}
        # Only one that is still open: an answer and its timeout can arrive at the
        # same moment (radio thread and gateway loop), and the first one stands.
        with DB_LOCK:
            cur = self.db.execute(
                f"UPDATE traceroutes SET {', '.join(k + ' = ?' for k in cols)} "
                "WHERE id = ? AND status IN ('queued', 'sent')", (*cols.values(), int(tr_id)))
            self.db.commit()
            if not cur.rowcount:
                return
        row = tr_get(self.db, tr_id)
        if row is None:
            return
        print(f"[GW] TRACEROUTE id={tr_id} {status} {fields.get('error') or ''}")
        if status == "done":
            try:
                links_from_traceroute(self.db, tr_view(self.db, row, self.my_id), ts)
            except Exception as e:
                print(f"[GW] traceroute links error: {e}")
        if row["source"] == "cmd" and row["requested_by"]:
            text = tr_text(tr_view(self.db, row, self.my_id))
            self._queue_service_reply("trace", "TRACE", row["requested_by"], self.my_id, None, text)

    def send_text(self, text: str, to_id: Optional[str] = None, channel: Optional[int] = None,
                  want_ack: bool = False, on_response=None):
        """Send a text packet. Returns the library's MeshPacket (has .id) if available.
        ACKs are primarily caught via the meshtastic.receive.routing pubsub subscription,
        so if the installed meshtastic-python version doesn't accept onResponse=, we
        silently fall back and still work."""
        if not self.iface:
            raise RuntimeError("Not connected to Meshtastic")
        base_kwargs: Dict[str, Any] = {"wantAck": bool(want_ack)}
        if to_id:
            # Direct message: channel index is irrelevant for PKI DMs.
            base_kwargs["destinationId"] = to_id
        else:
            # Broadcast: send on the selected channel slot (defaults to primary).
            try:
                base_kwargs["channelIndex"] = int(channel) if channel is not None else 0
            except Exception:
                base_kwargs["channelIndex"] = 0

        if on_response is not None:
            try:
                return self.iface.sendText(text, onResponse=on_response, **base_kwargs)
            except TypeError as e:
                # Older meshtastic-python: no onResponse kwarg. Fall back — the
                # pubsub routing handler will still catch ACKs.
                print(f"[GW] sendText onResponse unsupported, falling back: {e}")
        return self.iface.sendText(text, **base_kwargs)

    def _handle_ack_packet(self, packet, source: str) -> None:
        """Shared ACK/NAK handling for both onResponse callback and pubsub routing events.

        Distinguishes between an *explicit* end-to-end ACK from the recipient
        and an *implicit* ACK that the firmware synthesises when it overhears
        the packet being relayed by another node. The latter does NOT mean
        the destination received the message (the destination might be off
        or out of range), so we map it to 'implicit_ack' instead of 'acked'."""
        try:
            if not isinstance(packet, dict):
                return
            decoded = packet.get("decoded") or {}
            request_id = decoded.get("requestId")
            if request_id is None:
                # Some library versions expose it at top level
                request_id = packet.get("requestId")
            if request_id is None:
                return
            routing = decoded.get("routing") or {}
            err = routing.get("errorReason", "NONE")
            # Normalise enum-or-string to string
            err_s = err.name if hasattr(err, "name") else str(err)
            err_s = (err_s or "NONE").upper()

            try:
                rid = int(request_id)
            except Exception:
                return

            # Who actually sent this routing reply?
            ack_from_id = packet.get("fromId")
            if ack_from_id is None:
                from_num = packet.get("from")
                if from_num is not None:
                    try:
                        ack_from_id = int_to_node_id(from_num)
                    except Exception:
                        ack_from_id = None

            if err_s in ("NONE", "0"):
                # Compare the ACK's sender with the original destination.
                # Match  -> genuine end-to-end ACK from the recipient.
                # Mismatch -> implicit ACK from a relay forwarding the packet.
                expected_to_id = get_outbox_destination_by_packet(self.db, rid)
                if (ack_from_id and expected_to_id and
                        str(ack_from_id) == str(expected_to_id)):
                    new_status = "acked"
                else:
                    new_status = "implicit_ack"
            elif err_s in ("MAX_RETRANSMIT", "TIMEOUT"):
                new_status = "no_ack"
            else:
                new_status = "nacked"

            ack_hops = ack_rssi = ack_snr = None
            if new_status == "acked":
                try:
                    hs, hl = packet.get("hopStart"), packet.get("hopLimit")
                    if hs is not None and hl is not None and int(hs) >= int(hl) >= 0:
                        ack_hops = int(hs) - int(hl)
                except Exception:
                    ack_hops = None
                ack_rssi = packet.get("rxRssi")
                ack_snr = packet.get("rxSnr")
            n = update_outbox_ack_by_packet(self.db, rid, new_status, ack_hops, ack_rssi, ack_snr)
            print(f"[GW] ACK via {source} for packet_id={rid}: {new_status} "
                  f"(err={err_s}, ack_from={ack_from_id}, hops={ack_hops}, rows_updated={n})")
        except Exception as e:
            print(f"[GW] _handle_ack_packet error: {e}")

    def _outbox_on_response(self, packet):
        """Callback invoked by meshtastic-python when a ROUTING_APP response
        arrives for one of our sent packets (ACK / MAX_RETRANSMIT / NAK)."""
        self._handle_ack_packet(packet, source="onResponse")

    def on_routing(self, packet, interface):
        """Pubsub handler for ROUTING_APP packets. Fires for every routing packet
        the radio delivers to us — including ACKs for our own sent DMs. This is
        more reliable across library versions than the onResponse kwarg."""
        self._handle_ack_packet(packet, source="pubsub")

    def run(self):
        while not self.stop_event.is_set():
            try:
                if self.iface is None:
                    self.iface = self.connect()

                # Watchdog: the library reconnects by itself after a clean drop,
                # but not when the radio is still down at that moment, and a dead
                # WiFi link can stay silent. Then close and connect again here.
                problem = self.connection_problem()
                if problem:
                    print(f"[GW] reconnecting: {problem}")
                    try:
                        debug_add({"ts": iso_now(), "type": "gw", "note": f"reconnecting: {problem}"})
                    except Exception:
                        pass
                    try:
                        self.iface.close()
                    except Exception:
                        pass
                    self.iface = None
                    time.sleep(3)
                    continue

                # even during quiet periods, refresh names/HW + channel map
                self.refresh_nodes_from_iface()
                try:
                    self.refresh_channels_from_iface()
                except Exception:
                    pass
                # flip long-pending ACKs to no_ack (handles restarts, dropped callbacks)
                try:
                    sweep_stale_pending_acks(self.db)
                except Exception:
                    pass
                # signal history: store the 30-minute buckets that have ended
                if utc_ts() - getattr(self, "_sig_flush_ts", 0) >= 60:
                    self._sig_flush_ts = utc_ts()
                    try:
                        signal_flush_old()
                    except Exception as e:
                        print(f"[GW] signal flush error: {e}")
                    try:
                        stats_flush()
                    except Exception as e:
                        print(f"[GW] statistics flush error: {e}")
                # traceroutes: send the next queued one, time out unanswered ones
                try:
                    self._process_traceroutes()
                except Exception as e:
                    print(f"[GW] traceroute loop error: {e}")

                row = fetch_one_outbox(self.db)
                if row:
                    tries = int(row["tries"]) + 1
                    to_id = row["to_id"]
                    text = row["text"]
                    row_channel = row["channel"] if "channel" in row.keys() else None
                    ch_name = channel_name_for(self.db, self.my_id, row_channel) if row_channel is not None else None
                    # ACKs are only meaningful for DMs; broadcasts stay fire-and-forget.
                    want_ack = bool(to_id)
                    initial_ack = "pending" if want_ack else "na"
                    print(f"[GW] OUTBOX id={row['id']} to={to_id} ch={row_channel} tries={tries} wantAck={want_ack}")
                    if text_bytes(text) > MAX_TEXT_BYTES:
                        # The radio would refuse it every time: fail at once, with the reason.
                        err = f"Message is {text_bytes(text)} bytes; one packet takes at most {MAX_TEXT_BYTES}."
                        mark_outbox(self.db, row["id"], "failed", tries, err, ack_status="na")
                        log_outgoing_message(self.db, to_id, row_channel, text, status="failed",
                                             err=err, channel_name=ch_name)
                        time.sleep(1)
                        continue
                    try:
                        pkt = self.send_text(
                            text=text, to_id=to_id, channel=row_channel,
                            want_ack=want_ack,
                            on_response=(self._outbox_on_response if want_ack else None),
                        )
                        # capture the firmware packet id so the ACK callback can match
                        pkt_id = None
                        try:
                            if isinstance(pkt, dict):
                                pkt_id = int(pkt.get("id", 0)) or None
                            elif pkt is not None:
                                pkt_id = int(getattr(pkt, "id", 0)) or None
                        except Exception:
                            pkt_id = None
                        now_ts = utc_ts()
                        mark_outbox(self.db, row["id"], "sent", tries, None,
                                    packet_id=pkt_id, ack_status=initial_ack, sent_ts=now_ts)
                        log_outgoing_message(self.db, to_id, row_channel, text, status="sent",
                                             channel_name=ch_name)
                        print(f"[GW] OUTBOX id={row['id']} SENT pkt_id={pkt_id} ack={initial_ack} want_ack={want_ack}")
                    except Exception as e:
                        err = str(e)
                        new_status = "failed" if tries >= OUTBOX_MAX_TRIES else "queued"
                        # Hand-off failure — ACK is moot; mark 'na' so UI doesn't show 'pending' forever.
                        # The next try waits 15 s, then 30 s (the radio may be just restarting).
                        mark_outbox(self.db, row["id"], new_status, tries, err, ack_status="na",
                                    next_try_ts=(utc_ts() + OUTBOX_RETRY_DELAY_SEC * tries
                                                 if new_status == "queued" else None))
                        log_outgoing_message(self.db, to_id, row_channel, text, status="failed",
                                             err=err, channel_name=ch_name)
                        print("[GW] Send failed:", err)

                time.sleep(1)

            except Exception as e:
                print("[GW] Error, reconnecting soon:", e)
                try:
                    if self.iface:
                        self.iface.close()
                except Exception:
                    pass
                self.iface = None
                time.sleep(3)

    def stop(self):
        self.stop_event.set()
        try:
            if self.iface:
                self.iface.close()
        except Exception:
            pass

# -------------------------
# What's new (doc/whats_new.md)
# -------------------------
# Same format as WSPR Logger: short user notes, newest first, one section per
# day of development:
#     ## v.15112026 — A headline in a few words
#     - **Short lead** — one or two sentences of what changed.
# The newest heading is the version label. Technical history: CHANGELOG.md.
WHATS_NEW_PATH = os.path.join(os.path.dirname(os.path.abspath(__file__)), "doc", "whats_new.md")
_WN_HEAD = re.compile(r"^##\s+v\.(\d{2})(\d{2})(\d{4})\s*(?:[—–-]+\s*(.*))?$")
_WN_LEAD = re.compile(r"^\*\*(.+?)\*\*\s*(?:[—–:-]+\s*)?(.*)$")


def parse_whats_new(text: str) -> List[Dict[str, Any]]:
    entries: List[Dict[str, Any]] = []
    cur: Optional[Dict[str, Any]] = None
    bullet: Optional[List[str]] = None

    def flush() -> None:
        nonlocal bullet
        if bullet is not None and cur is not None:
            t = " ".join(" ".join(bullet).split())
            m = _WN_LEAD.match(t)
            item = {"lead": m.group(1).strip(), "text": m.group(2).strip()} if m else {"lead": "", "text": t}
            if item["lead"] or item["text"]:
                cur["items"].append(item)
        bullet = None

    for line in text.splitlines():
        h = _WN_HEAD.match(line)
        if h:
            flush()
            dd, mm, yyyy, head = h.groups()
            cur = {"date": f"{yyyy}-{mm}-{dd}", "version": f"v.{dd}{mm}{yyyy}",
                   "headline": (head or "").strip(), "items": []}
            entries.append(cur)
            continue
        if line.startswith("- "):
            flush()
            bullet = [line[2:]]
        elif bullet is not None:
            if line.startswith("  ") and line.strip():
                bullet.append(line.strip())
            else:
                flush()
    flush()
    entries = [e for e in entries if e["items"]]
    entries.sort(key=lambda e: e["date"], reverse=True)
    return entries


def load_whats_new(limit: int = 10) -> Dict[str, Any]:
    try:
        with open(WHATS_NEW_PATH, encoding="utf-8") as fh:
            entries = parse_whats_new(fh.read())
    except OSError:
        entries = []
    if not entries:
        return {"version": "", "latest": "", "entries": []}
    return {"version": entries[0]["version"], "latest": entries[0]["date"], "entries": entries[:limit]}


APP_VERSION = load_whats_new(1).get("version", "")

# -------------------------
# Guides (PDF documents in doc/)
# -------------------------
# Same as WSPR Logger: the optional manifest doc/guides.json gives each PDF a
# title, a short description and a date (and sets the order); a PDF that is not
# in the manifest is still listed, titled from its file name. Only plain *.pdf
# names directly inside doc/ are ever served.
DOC_DIR = os.path.dirname(WHATS_NEW_PATH)
_GUIDE_NAME = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]*\.pdf$")


def is_safe_guide_name(name: str) -> bool:
    return bool(name) and bool(_GUIDE_NAME.match(name)) and ".." not in name


def list_guides(doc_dir: str = DOC_DIR) -> List[Dict[str, Any]]:
    manifest: List[Dict[str, Any]] = []
    try:
        with open(os.path.join(doc_dir, "guides.json"), encoding="utf-8") as fh:
            data = json.load(fh)
        if isinstance(data, list):
            manifest = [g for g in data if isinstance(g, dict) and isinstance(g.get("file"), str)]
    except (OSError, ValueError):
        pass
    meta = {g["file"]: g for g in manifest}
    try:
        present = {n for n in os.listdir(doc_dir)
                   if is_safe_guide_name(n) and os.path.isfile(os.path.join(doc_dir, n))}
    except OSError:
        return []
    ordered = [g["file"] for g in manifest if g["file"] in present]
    ordered += sorted(present - set(ordered))
    out = []
    for name in ordered:
        m = meta.get(name, {})
        out.append({
            "file": name,
            "title": str(m.get("title") or name[:-4].replace("_", " ")),
            "description": str(m.get("description") or ""),
            "date": str(m.get("date") or ""),
            "size_kb": round(os.path.getsize(os.path.join(doc_dir, name)) / 1024),
        })
    return out

# -------------------------
# Flask app
# -------------------------
app = Flask(__name__, template_folder="templates", static_folder="static")


@app.before_request
def _same_origin_posts_only():
    """Refuse forms and requests that change something (POST) when they come
    from another web site (cross-site request forgery): without this, any page
    you visit could send a hidden form to the gateway on your LAN and send mesh
    messages or change settings. Browsers tell where a form comes from in the
    Origin header (or Referer); it must be this gateway's own address. Tools
    like curl send neither and are allowed. Behind a reverse proxy, add its
    public address to ALLOWED_ORIGINS in local_config.py."""
    if request.method in ("GET", "HEAD", "OPTIONS"):
        return None
    src = request.headers.get("Origin")
    if not src or src == "null":
        ref = request.headers.get("Referer")
        if ref:
            src = ref
        elif src == "null":
            abort(403)
        else:
            return None
    try:
        parsed = urllib.parse.urlsplit(src)
        netloc = parsed.netloc.lower()
    except ValueError:
        abort(403)
    allowed = {request.host.lower()}
    fwd = request.headers.get("X-Forwarded-Host")
    if fwd:
        allowed.add(fwd.split(",")[0].strip().lower())
    allowed.update(urllib.parse.urlsplit(o).netloc.lower() if "://" in o else o.lower()
                   for o in ALLOWED_ORIGINS)
    if netloc not in allowed:
        print(f"[WEB] refused {request.method} {request.path} from {src}")
        abort(403)
    return None


# Text answers of this size or more are sent compressed when the browser accepts
# it (every browser does). Pages with long tables shrink to about a tenth, which
# matters most when the Pi is on Wi-Fi or the page is read over a slow link.
# Level 1: almost all of the gain for the least work.
GZIP_MIN_BYTES = 1400
GZIP_TYPES = frozenset(("text/html", "application/json", "text/plain", "text/csv"))

@app.after_request
def _gzip_big_text(resp):
    try:
        if (resp.status_code != 200 or resp.direct_passthrough or resp.is_streamed
                or "Content-Encoding" in resp.headers
                or resp.mimetype not in GZIP_TYPES
                or "gzip" not in request.headers.get("Accept-Encoding", "").lower()):
            return resp
        data = resp.get_data()
        if len(data) < GZIP_MIN_BYTES:
            return resp
        resp.set_data(gzip.compress(data, compresslevel=1))
        resp.headers["Content-Encoding"] = "gzip"
        resp.vary.add("Accept-Encoding")
    except Exception as e:      # never lose an answer because of this
        print("[WEB] gzip skipped:", repr(e))
    return resp

DB_CONN = db_connect()
init_db(DB_CONN)
TELEM_CONN = telemetry_connect()

gateway = Gateway(HOST, DB_CONN)

# Signal history: continue the half hour that was being counted at the last stop.
try:
    _n_sig = signal_load_state(DB_CONN)
    if _n_sig:
        print(f"[GW] signal history: continued the running half hour of {_n_sig} nodes")
except Exception as _e:
    print(f"[GW] signal state load error: {_e}")

# Make helper available in templates
app.jinja_env.globals["node_display"] = node_display
app.jinja_env.globals["iso_utc"] = iso_utc
app.jinja_env.globals["app_version"] = APP_VERSION
app.jinja_env.globals["max_text_bytes"] = MAX_TEXT_BYTES
app.jinja_env.globals["fmt_bytes"] = fmt_bytes
app.jinja_env.globals["fmt_duration"] = fmt_duration
# Short notices after a refused form (?err=...), shown at the top of the page.
app.jinja_env.globals["mg_notices"] = {
    "too_long": f"The message was not sent: it is longer than {MAX_TEXT_BYTES} bytes, the most one Meshtastic "
                "packet can carry (ä, ö and å count as two). Please shorten it.",
    "bad_target": "The message was not sent: the destination is not a node ID like !1a2b3c4d.",
}

# -------------------------
# Routes
# -------------------------
@app.get("/")
def home():
    return redirect(url_for("nodes"))

@app.get("/inbox")
def inbox():
    try:
        limit = int(request.args.get("limit", "50"))
    except Exception:
        limit = 50
    limit = limit if limit in (50, 200, 1000) else 50
    msgs = list_inbox(DB_CONN, limit=limit)
    return render_template("inbox.html", host=HOST, extra_head="", rows=msgs, limit=limit)

@app.post("/msg/delete/<int:msg_id>", endpoint="message_delete")
def delete_msg(msg_id: int):
    delete_message(DB_CONN, msg_id)
    return redirect(url_for("inbox"))


@app.get("/api/unread_count")
def api_unread_count():
    try:
        n = count_unread_dm(DB_CONN)
    except Exception:
        n = 0
    return {"unread": n}


@app.get("/api/whatsnew")
def api_whatsnew():
    """Version label and the newest notes, read from doc/whats_new.md."""
    return jsonify(load_whats_new(limit=10))


@app.get("/api/guides")
def api_guides():
    """The PDF documents in doc/ (titles and descriptions from doc/guides.json)."""
    return jsonify({"guides": list_guides()})


@app.get("/doc/<name>")
def serve_doc(name: str):
    """Serve one PDF from doc/ (plain *.pdf file names only)."""
    if not is_safe_guide_name(name):
        abort(404)
    return send_from_directory(DOC_DIR, name, mimetype="application/pdf")


@app.get("/api/broadcast_unread")
def api_broadcast_unread():
    try:
        n = count_unread_broadcasts(DB_CONN)
    except Exception:
        n = 0
    return {"unread": n}


@app.post("/msg/read/<int:msg_id>", endpoint="message_mark_read")
def msg_mark_read(msg_id: int):
    try:
        mark_message_read(DB_CONN, msg_id)
    except Exception:
        pass
    return redirect(url_for("inbox"))


@app.post("/inbox/mark_all_read", endpoint="inbox_mark_all_read")
def inbox_mark_all_read_post():
    try:
        mark_all_inbox_read(DB_CONN)
    except Exception:
        pass
    return redirect(url_for("inbox"))

@app.get("/outbox")
def outbox_view():
    try:
        limit = int(request.args.get("limit", "50"))
    except Exception:
        limit = 50
    limit = limit if limit in (50, 200, 1000) else 50
    msgs = list_outbox(DB_CONN, limit=limit)
    return render_template("outbox.html", host=HOST, extra_head="", rows=msgs, limit=limit)

@app.post("/outbox/delete/<int:out_id>")
def outbox_delete(out_id: int):
    delete_outbox(DB_CONN, out_id)
    return redirect(url_for("outbox_view"))

@app.get("/broadcast")
def broadcast():
    try:
        limit = int(request.args.get("limit", "50"))
    except Exception:
        limit = 50
    limit = 50 if limit not in (50, 100, 500) else limit

    # Mark "broadcast page seen now" so the navbar Broadcast button stops
    # being highlighted until something newer arrives.
    try:
        set_setting(DB_CONN, BROADCAST_LAST_VIEWED_KEY, str(utc_ts()))
    except Exception:
        pass

    # Channel selector: "all" (the default) shows every channel, each message
    # tagged with its channel; a number shows one channel only.
    channels = build_channel_options(DB_CONN, gateway.my_id)
    label_by_idx = {c["index"]: c["label"] for c in channels}
    raw = (request.args.get("channel", "all") or "all").strip().lower()
    all_view = raw == "all"
    selected_channel: Optional[int] = None
    if not all_view:
        try:
            selected_channel = int(raw)
        except Exception:
            all_view = True
        if selected_channel is not None and selected_channel not in label_by_idx:
            selected_channel = channels[0]["index"]
    selected_label = "All channels" if all_view else label_by_idx.get(
        selected_channel, _channel_label(selected_channel or 0, "", ""))

    def ch_label(idx: Any, stored_name: Optional[str]) -> str:
        try:
            i = int(idx) if idx is not None else 0
        except Exception:
            i = 0
        if i in label_by_idx:
            return label_by_idx[i]
        return _channel_label(i, stored_name or "", "")

    ch_filter = "" if all_view else "AND COALESCE(m.channel, 0) = ?"
    params: List[Any] = [] if all_view else [selected_channel]
    DB_CONN.row_factory = sqlite3.Row
    with DB_LOCK:
        cur = DB_CONN.cursor()
        cur.execute(f"""
        SELECT m.id, m.ts, m.ts_iso, m.direction, m.from_id, m.to_id, m.text, m.rx_rssi, m.rx_snr,
               m.channel, m.channel_name,
               CASE
                 WHEN m.hop_start IS NOT NULL AND m.hop_limit IS NOT NULL
                      AND m.hop_start >= m.hop_limit
                 THEN m.hop_start - m.hop_limit
                 ELSE NULL
               END AS hops,
               nf.long_name AS from_long, nf.short_name AS from_short
        FROM messages m
        LEFT JOIN nodes nf ON nf.node_id = m.from_id
        WHERE (
                (m.to_id IS NOT NULL AND lower(m.to_id) IN ('^all','!ffffffff','ffffffff','0xffffffff'))
                OR
                (m.to_id IS NULL AND (m.to_num IS NULL OR m.to_num = 4294967295))
              )
          {ch_filter}
        ORDER BY m.ts DESC, m.id DESC
        LIMIT ?
        """, (*params, limit))
        rows = cur.fetchall()

        q_filter = "" if all_view else "AND COALESCE(channel, 0) = ?"
        cur.execute(f"""
        SELECT id, created_ts, created_ts_iso, text, channel, channel_name
        FROM outbox
        WHERE status='queued'
          AND (to_id IS NULL OR lower(to_id) IN ('^all','!ffffffff','ffffffff','0xffffffff'))
          {q_filter}
        ORDER BY created_ts ASC
        LIMIT 10
        """, tuple(params))
        qrows = cur.fetchall()

    msgs = []
    for r in reversed(rows):
        d = dict(r)
        d["ch_index"] = int(d["channel"]) if d.get("channel") is not None else 0
        d["ch_label"] = ch_label(d.get("channel"), d.get("channel_name"))
        msgs.append(d)
    queued = []
    for r in qrows:
        d = dict(r)
        d["ch_label"] = ch_label(d.get("channel"), d.get("channel_name"))
        queued.append(d)

    return render_template("broadcast.html", host=HOST, extra_head="",
                           msgs=msgs, queued=queued, limit=limit,
                           channels=channels, all_view=all_view,
                           selected_channel=selected_channel,
                           channel_param=("all" if all_view else selected_channel),
                           selected_label=selected_label)

@app.post("/broadcast/send")
def broadcast_send():
    text = (request.form.get("text", "") or "").strip()
    try:
        ch = int(request.form.get("channel", "0"))
    except Exception:
        ch = 0
    back = (request.form.get("back", "") or "").strip().lower()
    back_channel = "all" if back == "all" else ch
    if not text:
        return redirect(url_for("broadcast", channel=back_channel))
    if text_bytes(text) > MAX_TEXT_BYTES:
        return redirect(url_for("broadcast", channel=back_channel, err="too_long"))
    ch_name = channel_name_for(DB_CONN, gateway.my_id, ch)
    queue_outbox(DB_CONN, None, ch, text, channel_name=ch_name)
    return redirect(url_for("broadcast", channel=back_channel))

@app.get("/send")
def send_form():
    window = normalize_window(request.args.get("window"))
    win_sec = parse_window_to_seconds(window)
    rows = list_active_nodes(DB_CONN, win_sec)
    to_id_prefill = (request.args.get("to_id", "") or "").strip()
    # If the reply target hasn't been heard inside the window it would be
    # missing from the dropdown and the browser would silently fall back to
    # BROADCAST. Always add it, so a "Reply" can never turn into a broadcast.
    if to_id_prefill and not any(r["node_id"] == to_id_prefill for r in rows):
        DB_CONN.row_factory = sqlite3.Row
        with DB_LOCK:
            cur = DB_CONN.cursor()
            cur.execute("SELECT node_id, long_name, short_name, last_rssi, last_snr "
                        "FROM nodes WHERE node_id = ? LIMIT 1", (to_id_prefill,))
            nr = cur.fetchone()
        extra = dict(nr) if nr else {"node_id": to_id_prefill, "long_name": None,
                                     "short_name": None, "last_rssi": None, "last_snr": None}
        rows = [extra] + list(rows)
    channels = build_channel_options(DB_CONN, gateway.my_id)
    return render_template("send.html", host=HOST, extra_head="",
                           rows=rows, window=window,
                           to_id_prefill=to_id_prefill,
                           channels=channels,
                           selected_channel=0)

@app.post("/send")
def send_post():
    to_id = (request.form.get("to_id", "") or "").strip().lower()      # node IDs are stored in lower case
    text = (request.form.get("text", "") or "").strip()
    try:
        ch = int(request.form.get("channel", "0"))
    except Exception:
        ch = 0
    if not text:
        return redirect(url_for("send_form"))
    if to_id and not NODE_ID_RE.fullmatch(to_id):
        return redirect(url_for("send_form", err="bad_target"))
    if text_bytes(text) > MAX_TEXT_BYTES:
        return redirect(url_for("send_form", to_id=to_id, err="too_long"))
    if to_id:
        # Direct message: channel index isn't meaningful for the worker,
        # but log the current channel name for reference.
        queue_outbox(DB_CONN, to_id, None, text, channel_name=None)
    else:
        ch_name = channel_name_for(DB_CONN, gateway.my_id, ch)
        queue_outbox(DB_CONN, None, ch, text, channel_name=ch_name)
    return redirect(url_for("outbox_view"))

@app.get("/nodes")
def nodes():
    window = normalize_window(request.args.get("window"))
    win_sec = parse_window_to_seconds(window)
    # Distance from the gateway's own last known position (as on the map).
    own = None
    if gateway.my_id:
        DB_CONN.row_factory = sqlite3.Row
        with DB_LOCK:
            cur = DB_CONN.cursor()
            cur.execute("SELECT last_lat, last_lon FROM nodes WHERE node_id = ? LIMIT 1", (gateway.my_id,))
            me = cur.fetchone()
        if me and me["last_lat"] is not None and me["last_lon"] is not None:
            own = (float(me["last_lat"]), float(me["last_lon"]))
    rows = []
    for r in list_active_nodes(DB_CONN, win_sec):
        d = dict(r)
        d["distance_km"] = None
        if own and d.get("last_lat") is not None and d.get("last_lon") is not None:
            try:
                d["distance_km"] = round(haversine_km(own[0], own[1], float(d["last_lat"]), float(d["last_lon"])), 1)
            except Exception:
                pass
        rows.append(d)
    try:
        hop_default = int(get_setting(DB_CONN, TRACEROUTE_HOPS_KEY, str(TRACEROUTE_DEFAULT_HOPS)))
    except Exception:
        hop_default = TRACEROUTE_DEFAULT_HOPS
    try:
        telem_ids = {node_id_from_num(n) for n in telemetry_node_nums(TELEM_CONN)}
    except Exception:
        telem_ids = set()
    # ?live=1 (the page's auto-refresh): only the rows and the count.
    template = "nodes_live.html" if request.args.get("live") == "1" else "nodes.html"
    return render_template(template, host=HOST, extra_head="", rows=rows, window=window,
                           newer_ids=newer_node_ids(DB_CONN), server_now=utc_ts(),
                           hop_default=hop_default, my_id=(gateway.my_id or ""),
                           own_pos_known=own is not None, telem_ids=telem_ids)

@app.get("/chat", endpoint="chat_index")
def chat_index():
    """Chat landing page with the node picker but no current conversation."""
    try:
        all_nodes = list_all_nodes_for_picker(DB_CONN)
    except Exception:
        all_nodes = []
    return render_template(
        "chat.html", host=HOST, extra_head="",
        msgs=[], node_id="", limit=DEFAULT_CHAT_LIMIT, title="",
        all_nodes=all_nodes, my_id=(gateway.my_id or ""),
    )


@app.get("/chat/<path:node_id>")
def chat_with(node_id: str):
    node_id = (node_id or "").strip()
    if not node_id:
        return redirect(url_for("chat_index"))
    if NODE_ID_RE.fullmatch(node_id) and node_id != node_id.lower():
        return redirect(url_for("chat_with", node_id=node_id.lower()))
    try:
        limit = int(request.args.get("limit", str(DEFAULT_CHAT_LIMIT)))
    except ValueError:
        limit = DEFAULT_CHAT_LIMIT
    limit = max(10, min(limit, 2000))
    # Opening the chat acts as "I'm reading this conversation now" — clear
    # the unread state for any DMs from this node so the navbar indicator
    # and Inbox row highlight come down accordingly.
    try:
        mark_inbox_read_from_node(DB_CONN, node_id)
    except Exception:
        pass
    msgs = chat_messages(DB_CONN, node_id, limit=limit)
    title = node_label_for_id(DB_CONN, node_id)
    try:
        all_nodes = list_all_nodes_for_picker(DB_CONN)
    except Exception:
        all_nodes = []
    return render_template(
        "chat.html", host=HOST, extra_head="",
        msgs=msgs, node_id=node_id, limit=limit, title=title,
        all_nodes=all_nodes, my_id=(gateway.my_id or ""),
    )

@app.post("/chat/<path:node_id>/send")
def chat_send(node_id: str):
    node_id = (node_id or "").strip().lower()
    text = (request.form.get("text", "") or "").strip()
    if not text:
        return redirect(url_for("chat_with", node_id=node_id))
    if not NODE_ID_RE.fullmatch(node_id):
        return redirect(url_for("chat_with", node_id=node_id, err="bad_target"))
    if text_bytes(text) > MAX_TEXT_BYTES:
        return redirect(url_for("chat_with", node_id=node_id, err="too_long"))
    queue_outbox(DB_CONN, node_id, None, text)
    return redirect(url_for("chat_with", node_id=node_id))

@app.get("/node/<node_id>")
def node_view(node_id: str):
    """Everything about one node: details, signal history and telemetry graphs,
    neighbours, recent messages, traceroutes and service requests."""
    node_id = (node_id or "").strip().lower()
    if not NODE_ID_RE.fullmatch(node_id):
        abort(404)
    DB_CONN.row_factory = sqlite3.Row
    with DB_LOCK:
        node = DB_CONN.execute("SELECT * FROM nodes WHERE node_id = ?", (node_id,)).fetchone()
    if node is None:
        abort(404)
    node = dict(node)
    my_id = gateway.my_id or ""
    own = node_position(DB_CONN, my_id) if my_id else None
    dist = None
    if own and node.get("last_lat") is not None and node.get("last_lon") is not None:
        dist = round(haversine_km(own[0], own[1], float(node["last_lat"]), float(node["last_lon"])), 1)
    # role and firmware details the radio knows (best-effort)
    role = ""
    try:
        live = (getattr(gateway.iface, "nodes", {}) or {}).get(node_id) if gateway.iface else None
        role = ((live or {}).get("user") or {}).get("role", "") or ""
    except Exception:
        role = ""
    now = utc_ts()
    with DB_LOCK:
        counts = {
            "pos_24h": DB_CONN.execute("SELECT COUNT(*) FROM positions WHERE node_id = ? AND ts >= ?",
                                       (node_id, now - 86400)).fetchone()[0],
            "pos_all": DB_CONN.execute("SELECT COUNT(*) FROM positions WHERE node_id = ?", (node_id,)).fetchone()[0],
        }
        bcasts = DB_CONN.execute(f"""
            SELECT ts, ts_iso, text, channel, channel_name FROM messages
            WHERE from_id = ? AND direction = 'in' AND {BROADCAST_SQL}
            ORDER BY ts DESC LIMIT 8""", (node_id,)).fetchall()
        svc = DB_CONN.execute("""
            SELECT ts, ts_iso, service, query, status FROM service_log
            WHERE from_id = ? ORDER BY ts DESC LIMIT 8""", (node_id,)).fetchall()
        trs = DB_CONN.execute("SELECT * FROM traceroutes WHERE target_id = ? ORDER BY id DESC LIMIT 5",
                              (node_id,)).fetchall()
    try:
        dms = list(reversed(chat_messages(DB_CONN, node_id, 8)))
    except Exception:
        dms = []
    traces = [tr_view(DB_CONN, r, my_id) for r in trs]
    # neighbours: links with this node, newest report per direction
    neigh = []
    for p in links_list(DB_CONN, now - 30 * 86400, node_id):
        other = p["b"] if p["a"] == node_id else p["a"]
        heard_by_other = p["ab"] if p["a"] == node_id else p["ba"]   # node -> other
        heard_from_other = p["ba"] if p["a"] == node_id else p["ab"]  # other -> node
        neigh.append({"other": _node_brief(DB_CONN, other), "out": heard_by_other, "in": heard_from_other,
                      "ts": max(x["ts"] for x in (heard_by_other, heard_from_other) if x)})
    neigh.sort(key=lambda x: -x["ts"])
    has_telem = node_num_from_id(node_id) in telemetry_node_nums(TELEM_CONN)
    try:
        hop_default = int(get_setting(DB_CONN, TRACEROUTE_HOPS_KEY, str(TRACEROUTE_DEFAULT_HOPS)))
    except (TypeError, ValueError):
        hop_default = TRACEROUTE_DEFAULT_HOPS
    try:
        id_links = node_id_links(DB_CONN).get(node_id) or {"newer": [], "older": []}
    except Exception:
        id_links = {"newer": [], "older": []}
    try:
        via = relays_via(DB_CONN, node_id, my_id) if node_id != my_id else []
        passed = relays_for(DB_CONN, node_id) if node_id != my_id else []
    except Exception as e:
        print(f"[RELAYS] node page: {e}")
        via, passed = [], []
    return render_template("node.html", host=HOST, extra_head="", n=node, node_id=node_id, id_links=id_links,
                           relay_via=via, relay_for=passed, relay_days=RELAY_SHOW_DAYS,
                           name=node_display(node.get("long_name"), node.get("short_name"), node_id),
                           my_id=my_id, distance_km=dist, role=role, counts=counts, bcasts=bcasts, svc=svc,
                           dms=dms, traces=traces, neigh=neigh, has_telem=has_telem, hop_default=hop_default,
                           node_num=node_num_from_id(node_id))


@app.get("/map/links")
def map_links():
    """Links between nodes with a known position, heard within the window."""
    win_sec = parse_window_to_seconds(normalize_window(request.args.get("window")))
    since = utc_ts() - win_sec
    out = []
    pos_cache: Dict[str, Optional[Tuple[float, float]]] = {}

    def pos(nid):
        if nid not in pos_cache:
            pos_cache[nid] = node_position(DB_CONN, nid)
        return pos_cache[nid]
    for p in links_list(DB_CONN, since):
        pa, pb = pos(p["a"]), pos(p["b"])
        if not pa or not pb:
            continue
        a, b = _node_brief(DB_CONN, p["a"]), _node_brief(DB_CONN, p["b"])
        out.append({"a": p["a"], "b": p["b"], "a_short": a["short"], "b_short": b["short"],
                    "a_name": a["name"], "b_name": b["name"],
                    "a_pos": pa, "b_pos": pb, "ab": p["ab"], "ba": p["ba"]})
    return jsonify({"links": out, "since": since})


@app.get("/map")
def map_view():
    window = normalize_window(request.args.get("window"))
    win_sec = parse_window_to_seconds(window)
    rows = list_nodes_with_position(DB_CONN, win_sec)
    if rows:
        center_lat = float(rows[0]["last_lat"])
        center_lon = float(rows[0]["last_lon"])
    else:
        center_lat, center_lon = 60.1699, 24.9384
    try:
        trace_id = int(request.args.get("trace", "0") or 0)
    except Exception:
        trace_id = 0
    focus = (request.args.get("focus", "") or "").strip().lower()
    if not re.fullmatch(r"![0-9a-fA-F]{8}", focus):
        focus = ""
    home = node_position(DB_CONN, gateway.my_id)    # the gateway's own position, for the Home button
    return render_template("map.html", host=HOST, rows=rows, window=window, home=list(home) if home else None,
                           track_default_min=DEFAULT_MAP_TRACK_POINTS,
                           pos_oldest_ts=positions_oldest_ts(DB_CONN),
                           pos_retention_days=position_retention_days(DB_CONN),
                           center_lat=center_lat, center_lon=center_lon,
                           carto_api_key=CARTO_API_KEY, trace_id=trace_id, focus=focus)

@app.get("/traceroute")
def traceroute_view():
    try:
        sel_id = int(request.args.get("id", "0") or 0)
    except Exception:
        sel_id = 0
    target = (request.args.get("target", "") or "").strip()
    # History in pages: 10 / 20 / 50 / 100 per page, the choice kept in a cookie.
    def _size(v: Optional[str]) -> Optional[int]:
        try:
            return int(v) if v and int(v) in TR_PAGE_SIZES else None
        except (TypeError, ValueError):
            return None
    asked = _size(request.args.get("n"))
    per_page = asked or _size(request.cookies.get(TR_PAGE_COOKIE)) or TR_PAGE_DEFAULT
    total = tr_count(DB_CONN)
    pages = max(1, -(-total // per_page))
    try:
        page = int(request.args.get("page", "1") or 1)
    except (TypeError, ValueError):
        page = 1
    page = min(max(1, page), pages)
    rows = tr_list(DB_CONN, limit=per_page, offset=(page - 1) * per_page)
    sel = None
    if sel_id:
        r = tr_get(DB_CONN, sel_id)
        sel = tr_view(DB_CONN, r, gateway.my_id) if r else None
    else:
        newest = rows[:1] if page == 1 else tr_list(DB_CONN, limit=1)
        if newest:
            sel = tr_view(DB_CONN, newest[0], gateway.my_id)
    history = []
    for r in rows:
        v = tr_view(DB_CONN, r, gateway.my_id)
        history.append(v)
    busy, wait = tr_busy(DB_CONN)
    try:
        hop_default = int(get_setting(DB_CONN, TRACEROUTE_HOPS_KEY, str(TRACEROUTE_DEFAULT_HOPS)))
    except Exception:
        hop_default = TRACEROUTE_DEFAULT_HOPS
    try:
        all_nodes = list_all_nodes_for_picker(DB_CONN)
    except Exception:
        all_nodes = []
    resp = make_response(render_template(
                           "traceroute.html", host=HOST, sel=sel, history=history,
                           page=page, pages=pages, per_page=per_page, total=total,
                           page_sizes=TR_PAGE_SIZES, page_links=page_links(page, pages), sel_id=sel_id,
                           target=target or (sel["target"]["id"] if sel else ""),
                           all_nodes=all_nodes, my_id=(gateway.my_id or ""),
                           hop_default=hop_default, busy=busy, wait=wait,
                           connected=gateway.is_connected(),
                           min_interval=TRACEROUTE_MIN_INTERVAL_SEC,
                           msg=(request.args.get("msg", "") or "")))
    if asked:
        resp.set_cookie(TR_PAGE_COOKIE, str(asked), max_age=365 * 86400, samesite="Lax")
    return resp


@app.post("/traceroute/start")
def traceroute_start():
    target = (request.form.get("target", "") or "").strip().lower()
    try:
        hops = int(request.form.get("hops", str(TRACEROUTE_DEFAULT_HOPS)))
    except Exception:
        hops = TRACEROUTE_DEFAULT_HOPS
    hops = max(1, min(hops, 7))
    if not re.fullmatch(r"![0-9a-fA-F]{8}", target):
        return redirect(url_for("traceroute_view", msg="Choose a node first."))
    if gateway.my_id and target == gateway.my_id:
        return redirect(url_for("traceroute_view", msg="That is the gateway's own node."))
    busy, wait = tr_busy(DB_CONN)
    if busy:
        return redirect(url_for("traceroute_view", target=target,
                                msg="A traceroute is already running; wait for its result."))
    set_setting(DB_CONN, TRACEROUTE_HOPS_KEY, str(hops))
    tr_id = tr_insert(DB_CONN, target, hops, source="web")
    # If the 30 s spacing is not over yet, the gateway sends it as soon as it is.
    return redirect(url_for("traceroute_view", id=tr_id))


@app.get("/traceroute/<int:tr_id>.json")
def traceroute_json(tr_id: int):
    r = tr_get(DB_CONN, tr_id)
    if not r:
        abort(404)
    return jsonify(tr_view(DB_CONN, r, gateway.my_id))


@app.get("/map/data")
def map_data():
    window = normalize_window(request.args.get("window"))
    win_sec = parse_window_to_seconds(window)
    # Track period of the side panel: the number of track points per node in it.
    # Nodes with a track in it are listed even when they were not heard within
    # the window (e.g. "the last 6 hours" with the 2h window, or a chosen day).
    t0, t1 = _track_window()
    counts = track_counts(DB_CONN, t0, t1)
    extra = {k for k, v in counts.items() if v}
    rows = list_nodes_with_position(DB_CONN, win_sec, extra)

    # Gateway's own last known position (for distance calc).
    own_lat = own_lon = None
    if gateway.my_id:
        try:
            DB_CONN.row_factory = sqlite3.Row
            with DB_LOCK:
                cur = DB_CONN.cursor()
                cur.execute(
                    "SELECT last_lat, last_lon FROM nodes WHERE node_id = ? LIMIT 1",
                    (gateway.my_id,),
                )
                me = cur.fetchone()
            if me and me["last_lat"] is not None and me["last_lon"] is not None:
                own_lat = float(me["last_lat"])
                own_lon = float(me["last_lon"])
        except Exception:
            pass

    now_ts = utc_ts()
    RECENT_SEC = 15 * 60  # mark green if heard within last 15 minutes
    newer_ids = newer_node_ids(DB_CONN)

    nodes = []
    for r in rows:
        last_seen_ts = r["last_seen_ts"]
        try:
            age_sec = now_ts - int(last_seen_ts) if last_seen_ts is not None else None
        except Exception:
            age_sec = None
        recent = (age_sec is not None and age_sec >= 0 and age_sec <= RECENT_SEC)

        try:
            n_lat = float(r["last_lat"])
            n_lon = float(r["last_lon"])
        except Exception:
            n_lat = n_lon = None

        dist_km = None
        if own_lat is not None and own_lon is not None and n_lat is not None and n_lon is not None:
            try:
                dist_km = round(haversine_km(own_lat, own_lon, n_lat, n_lon), 1)
            except Exception:
                dist_km = None

        nodes.append({
            "node_id": r["node_id"],
            "name": node_display(r["long_name"], r["short_name"], r["node_id"]),
            "short": (r["short_name"] or "").strip(),
            "hw": r["hw_model"] or "",
            "lat": n_lat,
            "lon": n_lon,
            "alt": r["last_alt"],
            "rssi": r["last_rssi"],
            "snr": r["last_snr"],
            "last_seen": r["last_seen_iso"] or "",
            "pos_time": r["last_pos_iso"] or "",
            "pos_ts": r["last_pos_ts"],
            "last_seen_ts": last_seen_ts,
            "age_sec": age_sec,
            "recent": recent,
            "distance_km": dist_km,
            "hops": r["last_hops"],
            "direct_rssi": r["direct_rssi"],
            "direct_snr": r["direct_snr"],
            "direct_ts": r["direct_ts"],
            "track_pts": counts.get(r["node_id"], 0),
            "in_window": (last_seen_ts or 0) >= now_ts - win_sec,
            "newer_id": newer_ids.get(r["node_id"]),
        })
    home = [own_lat, own_lon] if own_lat is not None and own_lon is not None else None
    return jsonify({"nodes": nodes, "t0": t0, "t1": t1, "home": home, "now": now_ts})


def _track_window() -> Tuple[int, int]:
    """(t0, t1) of a track request: ?from=&to= (epoch seconds, a chosen day and
    time), or ?minutes= (the last N minutes; ?n= is the old name)."""
    now = utc_ts()
    try:
        t0 = int(request.args.get("from") or 0)
        t1 = int(request.args.get("to") or 0)
    except ValueError:
        t0 = t1 = 0
    if t0 and t1 and t1 > t0:
        return t0, min(t1, now + 3600)
    try:
        minutes = int(request.args.get("minutes") or request.args.get("n") or DEFAULT_MAP_TRACK_POINTS)
    except ValueError:
        minutes = DEFAULT_MAP_TRACK_POINTS
    minutes = max(1, min(minutes, POSITION_RETENTION_MAX * 1440))
    return now - minutes * 60, now


@app.get("/map/tracks")
def map_tracks():
    """Tracks of one or more nodes (?ids=a,b,c) in the chosen period."""
    ids = [s.strip() for s in (request.args.get("ids", "") or "").split(",") if s.strip()][:50]
    t0, t1 = _track_window()
    tracks: Dict[str, Any] = {}
    for node_id in ids:
        try:
            tracks[node_id] = get_track(DB_CONN, node_id, t0, t1)
        except Exception:
            tracks[node_id] = {"pts": [], "n": 0, "km": 0, "first_ts": None, "last_ts": None}
    return jsonify({"t0": t0, "t1": t1, "tracks": tracks})


@app.get("/services")
def services_view():
    master = services_master_on(DB_CONN)
    delay = get_setting(DB_CONN, METAR_DELAY_KEY, "3")
    log_filter = (request.args.get("log", "") or "").strip().lower()
    if log_filter not in SERVICE_NAMES + ["help"]:
        log_filter = ""
    now = datetime.now(timezone.utc)
    day_start = int(datetime(now.year, now.month, now.day, tzinfo=timezone.utc).timestamp())
    stats: Dict[str, Dict[str, Any]] = {}
    log_rows: List[sqlite3.Row] = []
    try:
        DB_CONN.row_factory = sqlite3.Row
        with DB_LOCK:
            cur = DB_CONN.cursor()
            cur.execute("""
                SELECT service,
                       SUM(CASE WHEN status IN ('req', 'off') AND ts >= ? THEN 1 ELSE 0 END) AS today,
                       MAX(CASE WHEN status IN ('req', 'off') THEN ts END) AS last_ts
                FROM service_log GROUP BY service
            """, (day_start,))
            for r in cur.fetchall():
                stats[r["service"]] = {"today": int(r["today"] or 0),
                                       "last": iso_utc(int(r["last_ts"])) if r["last_ts"] else "",
                                       "last_ts": int(r["last_ts"]) if r["last_ts"] else None}
            sql = """
                SELECT l.ts, l.ts_iso, l.service, l.from_id, l.query, l.status, l.note,
                       n.long_name AS from_long, n.short_name AS from_short
                FROM service_log l LEFT JOIN nodes n ON n.node_id = l.from_id
            """
            if log_filter:
                cur.execute(sql + " WHERE l.service = ? ORDER BY l.ts DESC, l.id DESC LIMIT 100", (log_filter,))
            else:
                cur.execute(sql + " ORDER BY l.ts DESC, l.id DESC LIMIT 100")
            log_rows = cur.fetchall()
    except sqlite3.OperationalError:
        pass        # no service_log table yet (nothing has been asked)
    services = []
    for x in SERVICES:
        services.append(dict(x, switch=service_switch_on(DB_CONN, x["name"]),
                             answers=master and service_switch_on(DB_CONN, x["name"]),
                             today=stats.get(x["name"], {}).get("today", 0),
                             last=stats.get(x["name"], {}).get("last", ""),
                             last_ts=stats.get(x["name"], {}).get("last_ts")))
    return render_template(
        "services.html", host=HOST, extra_head="",
        master=master, delay=delay, services=services,
        log_rows=log_rows, log_filter=log_filter,
        help_preview=help_text(DB_CONN),
        labels={**{x["name"]: x["label"] for x in SERVICES}, "help": "Help"},
    )


@app.post("/services", endpoint="services_post")
def services_save():
    """Save the reply delay (and, from older pages, the master switch)."""
    if "metar_enabled" in request.form:
        set_setting(DB_CONN, METAR_ENABLED_KEY, "1" if _on(request.form.get("metar_enabled")) else "0")
    if "metar_delay" in request.form:
        try:
            delay = int(request.form.get("metar_delay", "3") or 3)
        except Exception:
            delay = 3
        set_setting(DB_CONN, METAR_DELAY_KEY, str(max(0, min(delay, 60))))
    return redirect(url_for("services_view", log=request.args.get("log") or None))


@app.post("/services/toggle", endpoint="services_toggle")
def services_toggle():
    """One switch: name = "_master" or a service name; on = "1" / "0"."""
    name = (request.form.get("name", "") or "").strip()
    on = "1" if _on(request.form.get("on")) else "0"
    if name == "_master":
        set_setting(DB_CONN, METAR_ENABLED_KEY, on)
    elif name in SERVICE_NAMES:
        set_setting(DB_CONN, f"svc_{name}_enabled", on)
    return redirect(url_for("services_view", log=request.args.get("log") or None))


@app.get("/debug")
def debug_view():
    debug_nodes = list_debug_nodes(DB_CONN, limit=200)
    tab = request.args.get("tab")
    tab = tab if tab in ("telemetry", "stats") else "packets"
    return render_template(
        "debug.html", host=HOST, extra_head="",
        debug_nodes=debug_nodes,
        default_n=DEBUG_SHOW_DEFAULT,
        maxn=DEBUG_BUFFER_MAX,
        tab=tab, telem_node=(request.args.get("node") or "").strip(),
        my_id=(gateway.my_id or ""),
    )


def _node_names() -> Dict[str, Tuple[Optional[str], Optional[str]]]:
    with DB_LOCK:
        cur = DB_CONN.cursor()
        cur.execute("SELECT node_id, long_name, short_name FROM nodes")
        return {r[0]: (r[1], r[2]) for r in cur.fetchall()}


def _telemetry_window() -> Tuple[Optional[int], int, int]:
    """(node_num, t0, t1) from ?node= and ?range= (24h/7d/30d/1y) or ?from=&to= (zoom)."""
    num = node_num_from_id(request.args.get("node"))
    now = utc_ts()
    try:
        t1 = int(request.args.get("to") or now)
        t0 = int(request.args.get("from") or 0)
    except ValueError:
        t0, t1 = 0, now
    if not t0:
        t0 = t1 - TELEMETRY_RANGES.get(request.args.get("range") or "7d", TELEMETRY_RANGES["7d"])
    if t1 - t0 < 600:                      # zoomed in very far: at least 10 minutes
        mid = (t0 + t1) // 2
        t0, t1 = mid - 300, mid + 300
    return num, t0, t1


@app.get("/telemetry/nodes.json")
def telemetry_nodes_json():
    try:
        nodes_ = telemetry_nodes(TELEM_CONN, _node_names())
    except Exception as e:
        return jsonify({"nodes": [], "error": str(e)})
    return jsonify({"nodes": nodes_, "my_id": gateway.my_id or ""})


@app.get("/telemetry/data.json")
def telemetry_data_json():
    num, t0, t1 = _telemetry_window()
    if num is None:
        return jsonify({"error": "unknown node"}), 400
    data = telemetry_query(TELEM_CONN, num, t0, t1)
    ln, sn = _node_names().get(data["node"], (None, None))
    data["name"] = node_display(ln, sn, data["node"])
    return jsonify(data)


@app.get("/stats/data.json")
def stats_data_json():
    rng = request.args.get("range") or "24h"
    if rng not in STATS_RANGES:
        rng = "24h"
    try:        # minutes east of UTC, when the page shows local time; half-hour steps like the stored counts
        tz_min = int(float(request.args.get("tz") or 0))
    except ValueError:
        tz_min = 0
    tz_min = max(-840, min(840, tz_min)) // 30 * 30
    try:
        return jsonify(stats_cached(rng, tz_min))
    except Exception as e:
        print(f"[WEB] statistics error: {e!r}")
        return jsonify({"error": "statistics not available"}), 500


@app.get("/telemetry/csv")
def telemetry_csv():
    num, t0, t1 = _telemetry_window()
    if num is None:
        abort(400)
    head, rows = telemetry_csv_rows(TELEM_CONN, num, t0, t1)
    buf = io.StringIO()
    w = csv.writer(buf)
    w.writerow(head)
    w.writerows(rows)
    fname = "telemetry_%s_%s.csv" % (node_id_from_num(num).lstrip("!"),
                                     datetime.fromtimestamp(t1, timezone.utc).strftime("%Y%m%d"))
    return Response(buf.getvalue(), mimetype="text/csv",
                    headers={"Content-Disposition": f'attachment; filename="{fname}"'})


@app.get("/debug/data")
def debug_data():
    try:
        n = int(request.args.get("n", str(DEBUG_SHOW_DEFAULT)))
    except Exception:
        n = DEBUG_SHOW_DEFAULT
    typ = (request.args.get("typ", "all") or "all").strip().lower()
    node_id = (request.args.get("node", "") or request.args.get("node_id", "") or "").strip()
    n = max(1, min(n, DEBUG_BUFFER_MAX))
    entries = debug_filtered(n, typ, node_id)
    lines = []
    out = []
    for e in entries:
        try:
            lines.append(f"[{iso_utc(e.ts)}] {e.typ:8s} from={e.from_id}\n{e.text}\n")
            out.append({"ts": e.ts, "typ": e.typ, "from": e.from_id, "text": e.text})
        except Exception:
            lines.append(str(e))
    # "entries" lets the page show the times in UTC or local time
    return jsonify({"text": "\n".join(lines) if lines else "(no entries)", "entries": out})


@app.post("/debug/clear")
def debug_clear_post():
    debug_clear()
    return redirect(url_for("debug_view"))


@app.get("/status")
def status_view():
    connected = gateway.is_connected()

    # local node summary from DB
    local = None
    try:
        my_id = gateway.my_id
        if my_id:
            DB_CONN.row_factory = sqlite3.Row
            with DB_LOCK:
                cur = DB_CONN.cursor()
                cur.execute("""
                    SELECT node_id, node_num, long_name, short_name, hw_model, macaddr,
                           last_seen_ts, last_seen_iso, last_rssi, last_snr,
                           last_lat, last_lon, last_alt, last_pos_ts, last_pos_iso
                    FROM nodes
                    WHERE node_id = ?
                    LIMIT 1
                """, (my_id,))
                local = cur.fetchone()
    except Exception:
        local = None

    # live node JSON from iface (best-effort)
    live_node_json = ""
    iface_json = ""
    if connected:
        try:
            info = gateway.iface.getMyNodeInfo()
            live_node_json = json.dumps(info, ensure_ascii=False, indent=2, default=str)
        except Exception as e:
            live_node_json = f"(unavailable: {e})"

        try:
            nodes = getattr(gateway.iface, "nodes", {}) or {}
            summary = {
                "host": HOST,
                "my_id": gateway.my_id,
                "node_count": len(nodes),
                "time": iso_now(),
            }
            iface_json = json.dumps(summary, ensure_ascii=False, indent=2, default=str)
        except Exception as e:
            iface_json = f"(unavailable: {e})"

    # Cleanup result (set when redirected here from /status/remove_unknown).
    cleanup = None
    try:
        if request.args.get("cleanup") == "1":
            cleanup = {
                "scanned": int(request.args.get("scanned", "0") or 0),
                "removed": int(request.args.get("removed", "0") or 0),
                "failed": int(request.args.get("failed", "0") or 0),
                "skipped": int(request.args.get("skipped", "0") or 0),
            }
    except Exception:
        cleanup = None

    # Manual-remove result (set when redirected here from /status/remove_node).
    manual_remove = None
    try:
        if request.args.get("manual_remove") == "1":
            manual_remove = {
                "node_id": request.args.get("node_id", "") or "",
                "ok": (request.args.get("ok") == "1"),
                "msg": request.args.get("msg", "") or "",
            }
    except Exception:
        manual_remove = None

    # Full node list for the picker dropdown.
    try:
        all_nodes = list_all_nodes_for_picker(DB_CONN)
    except Exception:
        all_nodes = []

    # Telemetry storage (Debug -> Telemetry)
    try:
        telem = telemetry_storage_info(TELEM_CONN)
    except Exception:
        telem = {"path": TELEMETRY_DB_PATH, "size_bytes": 0, "nodes": 0, "series": 0, "points": 0,
                 "first_ts": None, "per_year_bytes": None}
    telem["retention_days"] = telemetry_retention_days(DB_CONN)
    try:
        posinfo = positions_storage_info(DB_CONN)
    except Exception:
        posinfo = {"rows": 0, "nodes": 0, "first_ts": None, "size_bytes": 0, "db_size_bytes": 0,
                   "per_year_bytes": None}
    posinfo["retention_days"] = position_retention_days(DB_CONN)
    try:
        msginfo = messages_storage_info(DB_CONN)
    except Exception:
        msginfo = {"bc_count": 0, "bc_first": None, "dm_count": 0, "dm_first": None, "log_count": 0,
                   "tr_count": 0, **msg_retention_days(DB_CONN)}

    return render_template(
        "status.html", host=HOST, extra_head="",
        connected=connected, local=local,
        live_node_json=live_node_json,
        iface_json=iface_json,
        cleanup=cleanup,
        manual_remove=manual_remove,
        all_nodes=all_nodes,
        my_id=(gateway.my_id or ""),
        unknown_auto_age_hours=UNKNOWN_NODE_AUTO_CLEAN_AGE_SEC // 3600,
        telem=telem, telem_saved=request.args.get("telem_saved"),
        retention_min=TELEMETRY_RETENTION_MIN, retention_max=TELEMETRY_RETENTION_MAX,
        posinfo=posinfo, pos_saved=request.args.get("pos_saved"),
        msginfo=msginfo, msg_saved=request.args.get("msg_saved"),
        last_rx_ts=gateway.last_rx_ts or None,
        sysinfo=_safe(system_info, {}), radio=_safe(lambda: radio_info(gateway.iface if connected else None), {}),
        now_ts=utc_ts(),
        pos_retention_min=POSITION_RETENTION_MIN, pos_retention_max=POSITION_RETENTION_MAX,
    )


def _safe(fn, default):
    try:
        return fn()
    except Exception as e:
        print(f"[WEB] status info error: {e}")
        return default


@app.post("/status/messages", endpoint="status_messages")
def status_messages():
    try:
        vals = {k: int(request.form.get(k, "")) for k in MSG_RETENTION}
    except ValueError:
        return redirect(url_for("status_view", msg_saved="bad") + "#messages")
    for k, v in vals.items():
        set_setting(DB_CONN, k, str(max(0, min(MSG_RETENTION[k][1], v))))
    threading.Thread(target=lambda: messages_prune(DB_CONN), name="messages-prune-now", daemon=True).start()
    return redirect(url_for("status_view", msg_saved="1") + "#messages")


@app.post("/status/positions", endpoint="status_positions")
def status_positions():
    try:
        days = int(request.form.get("retention_days", ""))
    except ValueError:
        return redirect(url_for("status_view", pos_saved="bad") + "#positions")
    days = max(POSITION_RETENTION_MIN, min(POSITION_RETENTION_MAX, days))
    set_setting(DB_CONN, POSITION_RETENTION_KEY, str(days))
    threading.Thread(target=lambda: positions_prune(DB_CONN, days), name="positions-prune-now",
                     daemon=True).start()
    return redirect(url_for("status_view", pos_saved=str(days)) + "#positions")


@app.post("/status/telemetry", endpoint="status_telemetry")
def status_telemetry():
    try:
        days = int(request.form.get("retention_days", ""))
    except ValueError:
        return redirect(url_for("status_view", telem_saved="bad") + "#telemetry")
    days = max(TELEMETRY_RETENTION_MIN, min(TELEMETRY_RETENTION_MAX, days))
    set_setting(DB_CONN, TELEMETRY_RETENTION_KEY, str(days))
    # Shorter retention: remove the old rows now, in the background.
    threading.Thread(target=lambda: telemetry_prune(TELEM_CONN, days), name="telemetry-prune-now",
                     daemon=True).start()
    return redirect(url_for("status_view", telem_saved=str(days)) + "#telemetry")


@app.post("/status/remove_unknown", endpoint="status_remove_unknown")
def status_remove_unknown():
    """Manual cleanup: remove all nodes with no long/short name from the
    device's NodeDB and the gateway's DB. No age filter — the user clicked
    the button knowing what they're doing."""
    try:
        res = remove_unknown_nodes(min_age_seconds=None)
    except Exception as e:
        try:
            debug_add({"ts": iso_now(), "type": "admin",
                       "note": f"manual cleanup error: {e}"})
        except Exception:
            pass
        res = {"scanned": 0, "removed": 0, "failed": 0, "skipped": 0}
    qs = (
        f"cleanup=1"
        f"&scanned={int(res.get('scanned', 0))}"
        f"&removed={int(res.get('removed', 0))}"
        f"&failed={int(res.get('failed', 0))}"
        f"&skipped={int(res.get('skipped', 0))}"
    )
    return redirect(url_for("status_view") + "?" + qs)


@app.post("/status/remove_node", endpoint="status_remove_node")
def status_remove_node():
    """Remove a single, specific node chosen from the Status-page dropdown.
    Refuses to remove the gateway's own node."""
    node_id = (request.form.get("node_id", "") or "").strip()
    ok = False
    msg = ""
    try:
        if not node_id:
            msg = "no node selected"
        elif gateway.my_id and str(node_id) == str(gateway.my_id):
            msg = "refusing to remove this gateway's own node"
        else:
            # Look up node_num for the admin command.
            DB_CONN.row_factory = sqlite3.Row
            with DB_LOCK:
                cur = DB_CONN.cursor()
                cur.execute("SELECT node_num FROM nodes WHERE node_id = ? LIMIT 1",
                            (node_id,))
                row = cur.fetchone()
            node_num = int(row["node_num"]) if row and row["node_num"] is not None else None
            ok_dev, err = remove_node_from_device(node_num, node_id=node_id)
            # Always remove from gateway DB so the UI clears, even if the
            # device-side admin call failed (e.g. node already gone there).
            try:
                delete_node_from_db(DB_CONN, node_id)
            except Exception as e:
                msg = f"db delete failed: {e}"
            if ok_dev:
                ok = True
                if not msg:
                    msg = "removed"
            else:
                msg = msg or f"device removal failed: {err or 'unknown'}"
            try:
                debug_add({"ts": iso_now(), "type": "admin",
                           "note": f"manual remove {node_id}: dev_ok={ok_dev} msg='{msg}'"})
            except Exception:
                pass
    except Exception as e:
        msg = f"error: {e}"
    return redirect(url_for("status_view", manual_remove="1", node_id=node_id,
                            ok=("1" if ok else "0"), msg=msg))


# -------------------------
# Entry point
# -------------------------
def start_gateway_thread() -> threading.Thread:
    t = threading.Thread(target=gateway.run, name="meshtastic-gateway", daemon=True)
    t.start()
    return t


def _on_sigterm(_signum, _frame) -> None:
    # systemd stops the service with SIGTERM, which would end Python at once.
    # Leave through the normal exit instead, so the "finally" below runs.
    raise SystemExit(0)


if __name__ == "__main__":
    import signal as _os_signal
    try:
        _os_signal.signal(_os_signal.SIGTERM, _on_sigterm)
    except (ValueError, OSError, AttributeError) as e:
        print(f"[GW] no SIGTERM handler: {e}")
    gw_thread = start_gateway_thread()
    cleanup_thread = start_unknown_cleanup_thread()
    retention_thread = start_retention_thread()
    try:
        app.run(host=WEB_HOST, port=WEB_PORT, debug=False, use_reloader=False, threaded=True)
    finally:
        gateway.stop()
        try:
            print(f"[GW] signal history: kept the running half hour of {signal_save_state(DB_CONN)} nodes")
        except Exception as e:
            print(f"[GW] signal state save error: {e}")
        try:
            stats_flush()
        except Exception as e:
            print(f"[GW] statistics flush error: {e}")
