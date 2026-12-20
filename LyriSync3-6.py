"""
LyriSync 3.6 - OpenLP or Yehosef's Songs -> vMix / OBS real-time lyric sync.

What changed compared to 3.5
----------------------------
  * A connection can take its words from Yehosef's Songs (the church songbook
    web app) instead of OpenLP. The PC is paired once with a short code that an
    admin approves on the Outputs page; the key it gets is only sent over HTTPS.
  * New content kinds for the songbook: section, second (second language) and
    next (the next slide), for confidence monitors and two-language titles.
  * Prev / Next / Blank buttons when the songbook allows this PC to control.

What changed in 3.5 compared to 3.4
----------------------------
Speed
  * OBS: one persistent WebSocket connection per card instead of connect +
    authenticate + disconnect on every slide (the biggest delay in 3.4).
  * vMix and OBS are updated in parallel, and multiple vMix inputs are sent
    in parallel too, instead of one after another.
  * "localhost" is resolved to 127.0.0.1. On Windows, "localhost" tries IPv6
    first, which can add a noticeable delay on every new HTTP connection.
  * The event cooldown no longer throws events away (it could drop the newest
    slide). Events are coalesced by a short debounce (15 ms by default
    instead of 80 ms) on a single worker thread, so the newest state wins.
  * When the live item changes, LyriSync polls OpenLP every 40 ms until the
    new item is served, instead of waiting on a fixed 250 ms / 550 ms / ...
    retry schedule.
  * Each card shows how long the last update took (event -> outputs).

UI
  * Rebuilt with CustomTkinter: dark / light / system theme, rounded cards,
    switches, status pills, dropdowns for the content type of each output.

Config files from 3.4 load unchanged.
"""

import tkinter as tk
from tkinter import messagebox, filedialog
import asyncio
import ipaddress
import json
import os
import platform
import re
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor, wait as futures_wait
from urllib.parse import urlsplit, urlunsplit

import requests
import websockets
import customtkinter as ctk

try:
    from obswebsocket import obsws, requests as obs_requests
    OBS_WS_AVAILABLE = True
except Exception:
    obsws = None
    obs_requests = None
    OBS_WS_AVAILABLE = False

APP_NAME = "LyriSync"
APP_VERSION = "LyriSync 3.6"
DEFAULT_HTTP_TIMEOUT = 2.5
DEFAULT_DEBOUNCE_MS = 15
OLD_DEFAULT_DEBOUNCE_MS = 80          # 3.4 default; migrated to the new default
DEFAULT_EVENT_COOLDOWN_MS = 0         # kept in the config for compatibility only
DEFAULT_OBS_PORT = 4455
ITEM_CHANGE_POLL_S = 0.04
ITEM_CHANGE_WINDOW_S = 3.0
CONTENT_KINDS = ["lyrics", "title", "author", "copyright", "footer", "section", "second", "next"]
SOURCE_OPENLP = "openlp"
SOURCE_SONGS = "songs"
SOURCE_LABELS = {SOURCE_OPENLP: "OpenLP", SOURCE_SONGS: "Yehosef's Songs"}
SONGS_WAIT_S = 20                     # the songbook holds a request this long when nothing changes

if getattr(sys, 'frozen', False):
    BASE_DIR = os.path.dirname(sys.executable)
    RES_DIR = getattr(sys, "_MEIPASS", BASE_DIR)
else:
    BASE_DIR = os.path.dirname(os.path.abspath(__file__))
    RES_DIR = BASE_DIR

CONFIG_DIR = os.path.join(os.getenv('APPDATA') or BASE_DIR, "LyriSync")
os.makedirs(CONFIG_DIR, exist_ok=True)
CONFIG_FILE = os.path.join(CONFIG_DIR, "openlp_vmix_config.json")
SETTINGS_FILE = os.path.join(CONFIG_DIR, "ui_settings.json")
ICON_CANDIDATES = [
    os.path.join(BASE_DIR, "iconLyriSync.ico"),
    os.path.join(BASE_DIR, "LyriSync3.ico"),
    os.path.join(RES_DIR, "LyriSync3.ico"),
]


def fast_host(host):
    """Use the IPv4 loopback for 'localhost' to avoid the IPv6-first delay on Windows."""
    host = (host or "").strip()
    return "127.0.0.1" if host.lower() == "localhost" else host


def fast_url(url):
    url = (url or "").strip()
    try:
        parts = urlsplit(url)
        if parts.hostname and parts.hostname.lower() == "localhost":
            netloc = parts.netloc.replace(parts.hostname, "127.0.0.1", 1)
            return urlunsplit((parts.scheme, netloc, parts.path, parts.query, parts.fragment))
    except Exception:
        pass
    return url


def _can_print():
    return sys.stdout is not None


# ═══════════════════════════════════════════════════════════════════════════
# Engine
# ═══════════════════════════════════════════════════════════════════════════

class ObsClient:
    """A persistent OBS WebSocket connection that reconnects on demand."""

    def __init__(self, host, port, password, log):
        self.host = fast_host(host) or "127.0.0.1"
        self.port = port
        self.password = password
        self.log = log
        self._ws = None
        self._lock = threading.Lock()

    def _connect(self):
        ws = obsws(self.host, self.port, self.password, timeout=DEFAULT_HTTP_TIMEOUT)
        ws.connect()
        self._ws = ws
        self.log(f"OBS connected ({self.host}:{self.port}).")

    def close(self):
        with self._lock:
            if self._ws:
                try:
                    self._ws.disconnect()
                except Exception:
                    pass
            self._ws = None

    def set_texts(self, items):
        """items: list of (source_name, text). Returns (ok_count, last_error)."""
        with self._lock:
            for attempt in (1, 2):
                try:
                    if self._ws is None:
                        self._connect()
                    ok = 0
                    last_err = None
                    for source_name, text in items:
                        try:
                            self._ws.call(obs_requests.SetInputSettings(
                                inputName=source_name,
                                inputSettings={'text': text},
                                overlay=True,
                            ))
                            ok += 1
                        except Exception as e:
                            last_err = e
                            self.log(f"OBS update error for {source_name}: {e}")
                    return ok, last_err
                except Exception as e:
                    # Connection is broken: drop it and try exactly once more.
                    try:
                        if self._ws:
                            self._ws.disconnect()
                    except Exception:
                        pass
                    self._ws = None
                    if attempt == 2:
                        return 0, e
        return 0, None


class OpenLPConnection:
    def __init__(self, config, on_status=None, on_log=None, on_preview=None,
                 on_health=None, on_item_title=None, on_latency=None):
        self.config = config
        self._running = False
        self._thread = None
        self._worker = None
        self._on_status = on_status or (lambda s: None)
        self._on_log = on_log or (lambda s: None)
        self._on_preview = on_preview or (lambda s: None)
        self._on_health = on_health or (lambda target, ok, msg='': None)
        self._on_item_title = on_item_title or (lambda title: None)
        self._on_latency = on_latency or (lambda ms: None)
        self._current_meta = {'lyrics': '', 'title': '', 'footer': '', 'author': '', 'copyright': '', 'item_id': ''}

        self._openlp_session = requests.Session()
        self._vmix_session = requests.Session()
        adapter = requests.adapters.HTTPAdapter(pool_connections=4, pool_maxsize=16)
        self._vmix_session.mount("http://", adapter)
        self._vmix_session.mount("https://", adapter)
        self._pool = ThreadPoolExecutor(max_workers=12, thread_name_prefix="lyrisync-out")
        self._obs = None

        self._openlp_base = f"http://{fast_host(config.get('openlp_ip'))}:{config.get('openlp_http_port')}"
        self._vmix_url = fast_url(config.get("vmix_server"))

        self._last_sent_text = None
        self._cached_item_id = None
        self._cached_slides = []
        self._last_ws_item = None
        self._last_ws_slide = None

        # Worker state (guarded by _cond)
        self._cond = threading.Condition()
        self._pending = None              # dict(reason, due, event_ts, clear)
        self._pending_item_target = None
        self._item_target_until = 0.0

        debounce = config.get("debounce_ms", DEFAULT_DEBOUNCE_MS)
        try:
            debounce = int(debounce)
        except Exception:
            debounce = DEFAULT_DEBOUNCE_MS
        self._debounce_s = max(0, debounce) / 1000.0

    def log(self, msg):
        self._on_log(msg)

    # ── lifecycle ──────────────────────────────────────────────────────────
    def start(self):
        if self._running:
            return
        self._running = True
        if self.config.get("obs_enabled") and OBS_WS_AVAILABLE:
            port = int(str(self.config.get("obs_port") or DEFAULT_OBS_PORT).strip())
            self._obs = ObsClient(self.config.get("obs_host") or "127.0.0.1", port,
                                  self.config.get("obs_password") or "", self.log)
            # Warm the OBS connection up front so the first slide is fast.
            self._pool.submit(self._warm_obs)
        self._worker = threading.Thread(target=self._worker_main, daemon=True)
        self._worker.start()
        self._thread = threading.Thread(target=self._thread_main, daemon=True)
        self._thread.start()
        self._on_status("Running")
        self.log("Connection started.")

    def _warm_obs(self):
        try:
            ok, err = self._obs.set_texts([])
            if err:
                self._on_health('OBS', False, str(err))
            else:
                self._on_health('OBS', True, 'Connected')
        except Exception as e:
            self._on_health('OBS', False, str(e))

    def stop(self):
        self._running = False
        with self._cond:
            self._cond.notify_all()
        self._on_status("Stopping")
        self.log("Stopping connection...")
        if self._thread and self._thread.is_alive():
            for _ in range(40):
                if not self._thread.is_alive():
                    break
                time.sleep(0.05)
        if self._obs:
            self._obs.close()
        self._pool.shutdown(wait=False)
        self._on_status("Stopped")
        self.log("Connection stopped.")

    def _thread_main(self):
        try:
            asyncio.run(self._monitor_slides())
        except Exception as e:
            self.log(f"Fatal loop error: {e}")
            self._on_status(f"Error: {e}")

    async def _monitor_slides(self):
        uri = f"ws://{fast_host(self.config['openlp_ip'])}:{self.config['openlp_ws_port']}/ws"
        backoff = 0.5
        while self._running:
            try:
                self._on_status("Connecting…")
                self.log(f"Connecting to OpenLP WebSocket: {uri}")
                async with websockets.connect(uri, ping_interval=20, ping_timeout=10,
                                              open_timeout=5, compression=None) as websocket:
                    self._on_status("Live")
                    self.log("OpenLP WebSocket connected.")
                    self._on_health("OpenLP", True, "WebSocket connected")

                    for ch in ("live", "slide", "display", "alert", "controller"):
                        await websocket.send(json.dumps({"action": "subscribe", "channel": ch}))

                    # A fresh connection: the cached item may be stale.
                    self._cached_item_id = None
                    self._request_push("initial_connect", force=True)
                    backoff = 0.5

                    while self._running:
                        try:
                            msg = await asyncio.wait_for(websocket.recv(), timeout=1.0)
                        except asyncio.TimeoutError:
                            continue
                        self._handle_ws_message(msg, time.perf_counter())

            except Exception as e:
                self._on_status(f"WS error: {e}")
                self.log(f"WebSocket error: {e}")
                self._on_health("OpenLP", False, str(e))
                if self._running:
                    self._on_status("Reconnecting")
                    await asyncio.sleep(backoff)
                    backoff = min(backoff * 2, 5)

    # ── events ─────────────────────────────────────────────────────────────
    def _handle_ws_message(self, msg, event_ts):
        if not self._running:
            return
        try:
            data = json.loads(msg)
        except Exception:
            self.log("Received non-JSON WebSocket message; ignored.")
            return

        results = data.get("results") if isinstance(data, dict) else None
        if not isinstance(results, dict):
            if self._is_relevant_message(data):
                self._request_push("websocket_event", event_ts=event_ts)
            return

        if results.get("blank") or results.get("theme") or results.get("display"):
            if self.config.get("clear_on_blank", True):
                self._request_push("blank", event_ts=event_ts, clear=True)
            return

        new_item_id = results.get("item")
        slide_no = results.get("slide")

        if new_item_id is not None and new_item_id != self._last_ws_item:
            self.log(f"New item: {new_item_id} (was {self._last_ws_item}).")
            self._last_ws_item = new_item_id
            self._last_ws_slide = slide_no
            with self._cond:
                self._pending_item_target = str(new_item_id)
                self._item_target_until = time.time() + ITEM_CHANGE_WINDOW_S
            self._request_push("item_changed", event_ts=event_ts, force=True)
            return

        if slide_no is not None:
            self._last_ws_slide = slide_no
        self._request_push("websocket_event", event_ts=event_ts)

    def _is_relevant_message(self, data):
        text = json.dumps(data).lower()
        keywords = ["live", "slide", "display", "controller", "item", "current", "results"]
        return any(k in text for k in keywords)

    def _request_push(self, reason, event_ts=None, force=False, clear=False):
        """Coalesce requests: the newest state always wins, the oldest event time is kept for latency."""
        now = time.perf_counter()
        with self._cond:
            prev = self._pending
            if prev is not None:
                force = force or prev.get("force", False)
                if prev.get("event_ts") is not None:
                    event_ts = prev["event_ts"] if event_ts is None else min(event_ts, prev["event_ts"])
            self._pending = {
                "reason": reason,
                "due": now + self._debounce_s,
                "event_ts": event_ts if event_ts is not None else now,
                "force": force,
                "clear": clear,
            }
            self._cond.notify_all()

    def _worker_main(self):
        while self._running:
            with self._cond:
                while self._running and self._pending is None:
                    self._cond.wait(timeout=0.5)
                if not self._running:
                    return
                delay = self._pending["due"] - time.perf_counter()
                if delay > 0:
                    self._cond.wait(timeout=delay)
                    continue           # re-check: a newer event may have pushed "due" later
                job = self._pending
                self._pending = None
            try:
                self._run_job(job)
            except Exception as e:
                self.log(f"Update error: {e}")

    def _run_job(self, job):
        if job["clear"]:
            self._send_text_to_outputs("", job["event_ts"])
            return

        force = job["force"]
        with self._cond:
            target = self._pending_item_target
            until = self._item_target_until

        if target is not None and time.time() < until:
            # Item changed: poll fast until OpenLP serves the new item.
            # Accept as soon as the served id is the target, or at least no longer
            # the previous item (in case an OpenLP version formats ids differently).
            prev_id = str(self._cached_item_id or "")
            data = None
            while self._running and time.time() < until:
                data = self._fetch_live_items()
                if data is not None:
                    served = str(data.get("id") or "")
                    if not served or served == target or served != prev_id:
                        break
                with self._cond:
                    if self._pending is not None and self._pending_item_target != target:
                        return     # yet another item was selected; let the worker pick it up
                time.sleep(ITEM_CHANGE_POLL_S)
            with self._cond:
                if self._pending_item_target == target:
                    self._pending_item_target = None
            if data is None:
                return
            text = self._cache_and_resolve_live_item(data, self._last_ws_item, self._last_ws_slide)
            self._send_text_to_outputs(text, job["event_ts"])
            return

        text = self._get_current_slide_fast(force_refresh=force)
        if text is None:
            return
        if text == self._last_sent_text and not force:
            return
        self._send_text_to_outputs(text, job["event_ts"])

    # ── OpenLP ─────────────────────────────────────────────────────────────
    def _get_current_slide_fast(self, force_refresh=False):
        item_id = self._last_ws_item
        slide_no = self._last_ws_slide
        if (not force_refresh and item_id is not None and self._cached_item_id is not None
                and str(self._cached_item_id) == str(item_id)
                and self._cached_slides and slide_no is not None):
            text = self._text_from_cached_slide_number(slide_no)
            if text is not None:
                self._current_meta["lyrics"] = text
                return text
        data = self._fetch_live_items()
        if data is None:
            return None
        return self._cache_and_resolve_live_item(data, item_id=item_id, slide_no=slide_no)

    def _fetch_live_items(self):
        try:
            res = self._openlp_session.get(
                f"{self._openlp_base}/api/v2/controller/live-items",
                params={"_": str(time.time())},
                headers={"Cache-Control": "no-cache", "Pragma": "no-cache"},
                timeout=DEFAULT_HTTP_TIMEOUT,
            )
            res.raise_for_status()
            return res.json()
        except Exception as e:
            self.log(f"Slide fetch error: {e}")
            self._on_health("OpenLP", False, str(e))
            return None

    def _cache_and_resolve_live_item(self, data, item_id=None, slide_no=None):
        slides = data.get("slides", []) or []
        live_item_id = data.get("id") or item_id or ""
        self._cached_item_id = live_item_id
        self._cached_slides = slides

        title = self._extract_item_title(data)
        footer = self._extract_footer(data)
        selected_text = ""
        found = False

        for slide in slides:
            if slide.get("selected"):
                selected_text = self._normalize_text(slide.get("text") or "")
                found = True
                break

        if not found and slide_no is not None:
            text = self._text_from_cached_slide_number(slide_no)
            if text is not None:
                selected_text = text
                found = True

        if not found and slides:
            selected_text = self._normalize_text(slides[0].get("text") or "")

        self._current_meta = {
            "lyrics": selected_text,
            "title": title,
            "footer": footer,
            "author": self._extract_author(footer),
            "copyright": self._extract_copyright(footer),
            "item_id": str(live_item_id or ""),
        }
        self._on_item_title(title or str(live_item_id or ""))
        return selected_text

    def _extract_item_title(self, data):
        for key in ("title", "name", "label"):
            value = data.get(key)
            if isinstance(value, str) and value.strip():
                return self._normalize_text(value)
        item = data.get("item")
        if isinstance(item, dict):
            for key in ("title", "name", "label"):
                value = item.get(key)
                if isinstance(value, str) and value.strip():
                    return self._normalize_text(value)
        return ""

    def _extract_footer(self, data):
        footer = data.get("footer")
        if isinstance(footer, list):
            return self._normalize_text("\n".join(str(x) for x in footer if x is not None))
        if isinstance(footer, str):
            return self._normalize_text(footer)
        return ""

    def _extract_author(self, footer):
        if not footer:
            return ""
        for line in footer.split("\n"):
            low = line.lower()
            if "written by" in low or "author" in low or "words" in low or "music" in low:
                return self._normalize_text(re.sub(r"^(written by|author|words|music)\s*:?\s*", "", line, flags=re.IGNORECASE))
        return ""

    def _extract_copyright(self, footer):
        if not footer:
            return ""
        lines = [line for line in footer.split("\n")
                 if "copyright" in line.lower() or "©" in line or "ccli" in line.lower()]
        return self._normalize_text("\n".join(lines))

    def _payload_for_kind(self, kind, lyrics):
        kind = (kind or "lyrics").strip().lower()
        meta = dict(self._current_meta or {})
        meta["lyrics"] = lyrics
        return meta.get(kind, lyrics) or ""

    def _text_from_cached_slide_number(self, slide_no):
        if slide_no is None or not self._cached_slides:
            return None
        if isinstance(slide_no, str):
            try:
                slide_no = int(slide_no)
            except Exception:
                return None
        if 0 <= slide_no < len(self._cached_slides):
            return self._normalize_text(self._cached_slides[slide_no].get("text") or "")
        idx = slide_no - 1
        if 0 <= idx < len(self._cached_slides):
            return self._normalize_text(self._cached_slides[idx].get("text") or "")
        return None

    _RE_BR = re.compile(r"<br\s*/?>", re.IGNORECASE)
    _RE_TAG = re.compile(r"<[^>]+>")
    _RE_WS = re.compile(r"[ \t]+")

    def _normalize_text(self, text):
        value = text or ""
        if self.config.get("strip_html", True):
            value = self._RE_BR.sub("\n", value)
            value = self._RE_TAG.sub("", value)
        value = value.replace("\r\n", "\n").replace("\r", "\n")
        if self.config.get("normalize_whitespace", True):
            value = "\n".join(self._RE_WS.sub(" ", line).strip() for line in value.split("\n")).strip()
        return value

    # ── outputs ────────────────────────────────────────────────────────────
    def _send_text_to_outputs(self, text, event_ts=None):
        futures = []
        if self.config.get("vmix_enabled", True) and self._vmix_url:
            for input_name, field, kind in self._vmix_targets():
                futures.append(self._pool.submit(self._vmix_set_text, input_name, field,
                                                 self._payload_for_kind(kind, text)))
        if self.config.get("obs_enabled", False):
            futures.append(self._pool.submit(self._update_obs_text, text))

        if not futures:
            self.log("No output is configured.")
            return

        done, _ = futures_wait(futures, timeout=DEFAULT_HTTP_TIMEOUT + 1)
        ok_any = any(f.done() and not f.exception() and f.result() for f in done)
        if ok_any:
            self._last_sent_text = text
            self._on_preview(text)
            if event_ts is not None:
                ms = (time.perf_counter() - event_ts) * 1000.0
                self._on_latency(ms)
                self.log(f"Outputs updated in {ms:.0f} ms.")
        else:
            self.log("No output was updated.")

    def _vmix_targets(self):
        vmix_inputs = self.config.get("vmix_inputs", [])
        if isinstance(vmix_inputs, dict):
            items = [(k, v, 'lyrics') for k, v in vmix_inputs.items()]
        else:
            items = [(it.get('input', ''), it.get('field', ''), it.get('kind', 'lyrics')) for it in vmix_inputs]
        return [(i, f, k) for i, f, k in items if i and f]

    def _vmix_set_text(self, input_name, field, value):
        try:
            r = self._vmix_session.get(
                self._vmix_url,
                params={"Function": "SetText", "Input": input_name, "SelectedName": field, "Value": value},
                timeout=DEFAULT_HTTP_TIMEOUT,
            )
            r.close()
            self._on_health('vMix', True, 'Updated')
            return True
        except Exception as e:
            self._on_health('vMix', False, str(e))
            self.log(f"vMix update error for {input_name}/{field}: {e}")
            return False

    def _update_obs_text(self, text):
        if not OBS_WS_AVAILABLE:
            self.log("OBS support package missing. Install: pip install obs-websocket-py")
            self._on_health('OBS', False, 'obs-websocket-py missing')
            return False
        if self._obs is None:
            return False
        obs_sources = self.config.get("obs_sources", []) or [
            {'source': (self.config.get("obs_source_name") or "Lyrics").strip(), 'kind': 'lyrics'}]
        items = [((it.get("source") or "").strip(), self._payload_for_kind(it.get('kind', 'lyrics'), text))
                 for it in obs_sources]
        items = [(s, t) for s, t in items if s]
        ok, err = self._obs.set_texts(items)
        if ok:
            self._on_health('OBS', True, 'Updated')
        elif err:
            self._on_health('OBS', False, str(err))
            self.log(f"OBS error: {err}")
        return ok > 0


# ═══════════════════════════════════════════════════════════════════════════
# Yehosef's Songs (the church songbook web app) as the source of the words
# ═══════════════════════════════════════════════════════════════════════════

class SongsError(Exception):
    pass


def songs_base(url):
    """Clean up the songbook address. The device key only travels over HTTPS
    (plain HTTP is allowed for this PC and the local network, for testing)."""
    url = (url or "").strip().rstrip("/")
    if not url:
        raise SongsError("Enter the songbook address, for example https://songs.example.org")
    if "://" not in url:
        url = "https://" + url
    parts = urlsplit(url)
    if parts.scheme not in ("http", "https") or not parts.hostname:
        raise SongsError("The songbook address must start with https://")
    if parts.scheme == "http":
        host = parts.hostname
        local = host.lower() == "localhost"
        try:
            ip = ipaddress.ip_address(host)
            local = local or ip.is_private or ip.is_loopback
        except ValueError:
            pass
        if not local:
            raise SongsError("Use https:// for the songbook: the key must not travel unencrypted.")
    return fast_url(urlunsplit((parts.scheme, parts.netloc, parts.path, "", "")))


def songs_request(method, base, path, key=None, timeout=10, **kw):
    headers = {"Accept": "application/json", "User-Agent": APP_VERSION}
    if key:
        headers["Authorization"] = f"Bearer {key}"
    r = requests.request(method, base + path, headers=headers, timeout=timeout, **kw)
    try:
        data = r.json()
    except ValueError:
        raise SongsError(f"Not a Yehosef's Songs address (HTTP {r.status_code}).")
    if r.status_code >= 400 or not data.get("ok", True):
        raise SongsError(data.get("error") or f"HTTP {r.status_code}")
    return data


class SongsConnection(OpenLPConnection):
    """Long-polls the songbook: it answers at once when the slide changes, else after SONGS_WAIT_S.
    The words go out through the same vMix / OBS outputs as OpenLP's."""

    HEALTH = "Songs"

    def __init__(self, config, **kw):
        super().__init__(config, **kw)
        self._songs_session = requests.Session()
        self._songs_base = ""
        self._last_v = -1
        self._last_payload = None

    def _thread_main(self):
        try:
            self._songs_base = songs_base(self.config.get("songs_url"))
        except SongsError as e:
            self._on_status(f"Error: {e}")
            self._on_health(self.HEALTH, False, str(e))
            return
        key = self.config.get("songs_key") or ""
        if not key:
            self._on_status("Error: pair this PC first")
            self._on_health(self.HEALTH, False, "not paired")
            return
        headers = {"Authorization": f"Bearer {key}", "Accept": "application/json", "User-Agent": APP_VERSION}
        backoff = 0.5
        first = True
        while self._running:
            try:
                if first:
                    self._on_status("Connecting…")
                r = self._songs_session.get(f"{self._songs_base}/api/v1/live/",
                                            params={"v": self._last_v, "wait": SONGS_WAIT_S},
                                            headers=headers, timeout=SONGS_WAIT_S + 10)
                got = time.perf_counter()
                if r.status_code in (401, 403):
                    try:
                        msg = r.json().get("error") or "refused"
                    except ValueError:
                        msg = "refused"
                    self._on_status(f"Error: {msg}")
                    self._on_health(self.HEALTH, False, msg)
                    self.log(f"Songbook refused the key: {msg}")
                    for _ in range(100):      # wait 10 s (a service window may open, an IP may be added)
                        if not self._running:
                            return
                        time.sleep(0.1)
                    continue
                r.raise_for_status()
                data = r.json()
                if first:
                    self.log(f"Connected to {data.get('org', 'the songbook')} as {data.get('device', '')}.")
                    first = False
                self._on_status("Live")
                self._on_health(self.HEALTH, True, "Connected")
                backoff = 0.5
                self._last_v = int(data.get("v", -1))
                self._apply_payload(data, got)
            except Exception as e:
                if not self._running:
                    return
                self._on_status("Reconnecting")
                self._on_health(self.HEALTH, False, str(e))
                self.log(f"Songbook error: {e}")
                first = True
                time.sleep(backoff)
                backoff = min(backoff * 2, 5)

    def _apply_payload(self, data, event_ts):
        lines = [str(x) for x in data.get("lines") or []]
        payload = {
            "live": bool(data.get("live")),
            "lyrics": self._normalize_text("\n".join(lines)),
            "title": self._normalize_text(data.get("title") or ""),
            "section": self._normalize_text(data.get("section") or ""),
            "second": self._normalize_text("\n".join(str(x) for x in data.get("second") or [])),
            "next": self._normalize_text("\n".join(str(x) for x in data.get("next") or [])),
        }
        if payload == self._last_payload:
            return
        self._last_payload = payload
        if not payload["live"] or not payload["lyrics"]:
            if self.config.get("clear_on_blank", True):
                self._current_meta = {k: "" for k in ("lyrics", "title", "footer", "author", "copyright",
                                                      "item_id", "section", "second", "next")}
                self._send_text_to_outputs("", event_ts)
            self._on_item_title("closed" if data.get("closed") else "")
            return
        self._current_meta = {"lyrics": payload["lyrics"], "title": payload["title"], "footer": "", "author": "",
                              "copyright": "", "item_id": payload["title"], "section": payload["section"],
                              "second": payload["second"], "next": payload["next"]}
        label = payload["title"] + (f"  ·  {payload['section']}" if payload["section"] else "")
        self._on_item_title(label)
        self._send_text_to_outputs(payload["lyrics"], event_ts)

    def act(self, action):
        """Prev / next / blank, when the songbook lets this PC control."""
        songs_request("POST", self._songs_base or songs_base(self.config.get("songs_url")), "/api/v1/live/act/",
                      key=self.config.get("songs_key"), json={"action": action})


# ═══════════════════════════════════════════════════════════════════════════
# UI
# ═══════════════════════════════════════════════════════════════════════════

ACCENT = ("#4f46e5", "#6366f1")
ACCENT_HOVER = ("#4338ca", "#4f46e5")
CARD = ("#ffffff", "#1c1f26")
CARD_INNER = ("#f4f5f7", "#242833")
APP_BG = ("#eceef2", "#12141a")
BORDER = ("#dfe2e8", "#2d3240")
MUTED = ("#6b7280", "#8b93a7")
TEXT = ("#111827", "#e5e7eb")
GOOD = "#22c55e"
WARN = "#f59e0b"
BAD = "#ef4444"
IDLE = ("#9ca3af", "#4b5263")
SUBTLE_BTN = ("#e5e7eb", "#2d3240")
SUBTLE_BTN_HOVER = ("#d1d5db", "#3a4052")
DANGER_BTN = ("#fee2e2", "#3b1f24")
DANGER_BTN_HOVER = ("#fecaca", "#4c252c")
DANGER_TEXT = ("#b91c1c", "#fca5a5")


def font(size=13, weight="normal"):
    return ctk.CTkFont(family="Segoe UI", size=size, weight=weight)


def subtle_button(parent, text, command, width=90, danger=False):
    return ctk.CTkButton(
        parent, text=text, command=command, width=width, height=30, corner_radius=8,
        fg_color=DANGER_BTN if danger else SUBTLE_BTN,
        hover_color=DANGER_BTN_HOVER if danger else SUBTLE_BTN_HOVER,
        text_color=DANGER_TEXT if danger else TEXT, font=font(12),
    )


def accent_button(parent, text, command, width=110):
    return ctk.CTkButton(parent, text=text, command=command, width=width, height=32, corner_radius=8,
                         fg_color=ACCENT, hover_color=ACCENT_HOVER, font=font(12, "bold"))


class StatusPill(ctk.CTkFrame):
    def __init__(self, parent, text="Idle"):
        super().__init__(parent, fg_color=CARD_INNER, corner_radius=12, height=26)
        self.dot = ctk.CTkLabel(self, text="●", text_color=IDLE, font=font(12), width=10)
        self.dot.pack(side="left", padx=(10, 4), pady=2)
        self.label = ctk.CTkLabel(self, text=text, text_color=TEXT, font=font(12, "bold"))
        self.label.pack(side="left", padx=(0, 12), pady=2)

    def set(self, text, color):
        self.label.configure(text=text)
        self.dot.configure(text_color=color)


class ConnectionCard(ctk.CTkFrame):
    def __init__(self, parent, index, preset=None,
                 on_remove=None, on_move_up=None, on_move_down=None,
                 on_start_one=None, on_stop_one=None, on_changed=None):
        super().__init__(parent, fg_color=CARD, corner_radius=14, border_width=1, border_color=BORDER)
        self.on_remove = on_remove
        self.on_move_up = on_move_up
        self.on_move_down = on_move_down
        self.on_start_one = on_start_one
        self.on_stop_one = on_stop_one
        self.on_changed = on_changed or (lambda: None)
        self._save_job = None
        preset = preset or {}

        debounce = preset.get("debounce_ms", DEFAULT_DEBOUNCE_MS)
        if str(debounce).strip() == str(OLD_DEFAULT_DEBOUNCE_MS):
            debounce = DEFAULT_DEBOUNCE_MS
        self._event_cooldown = preset.get("event_cooldown_ms", DEFAULT_EVENT_COOLDOWN_MS)

        self.enabled_var = tk.BooleanVar(value=preset.get("enabled", True))
        self.vmix_enabled_var = tk.BooleanVar(value=preset.get("vmix_enabled", True))
        self.obs_enabled_var = tk.BooleanVar(value=preset.get("obs_enabled", False))
        self.normalize_var = tk.BooleanVar(value=preset.get("normalize_whitespace", True))
        self.strip_html_var = tk.BooleanVar(value=preset.get("strip_html", True))
        self.clear_blank_var = tk.BooleanVar(value=preset.get("clear_on_blank", True))
        self.source_var = tk.StringVar(value=SOURCE_LABELS.get(preset.get("source"), SOURCE_LABELS[SOURCE_OPENLP]))
        self._songs = {k: preset.get(k, d) for k, d in (("songs_key", ""), ("songs_org", ""),
                                                        ("songs_device", ""), ("songs_control", False))}
        self._pairing = None

        self.grid_columnconfigure(0, weight=1)

        # ── Header ────────────────────────────────────────────────────────
        header = ctk.CTkFrame(self, fg_color="transparent")
        header.grid(row=0, column=0, sticky="ew", padx=18, pady=(14, 6))
        header.grid_columnconfigure(1, weight=1)

        self.title_lbl = ctk.CTkLabel(header, text=f"Connection {index}", font=font(16, "bold"), text_color=TEXT)
        self.title_lbl.grid(row=0, column=0, sticky="w")

        self.health_frame = ctk.CTkFrame(header, fg_color="transparent")
        self.health_frame.grid(row=0, column=1, sticky="w", padx=16)
        self.health_labels = {}
        for name in ("OpenLP", "Songs", "vMix", "OBS"):
            lbl = ctk.CTkLabel(self.health_frame, text=f"● {name}", text_color=IDLE, font=font(12))
            lbl.pack(side="left", padx=(0, 12))
            self.health_labels[name] = lbl

        self.latency_lbl = ctk.CTkLabel(header, text="", text_color=MUTED, font=font(12))
        self.latency_lbl.grid(row=0, column=2, sticky="e", padx=(0, 10))

        self.status_pill = StatusPill(header, "Idle")
        self.status_pill.grid(row=0, column=3, sticky="e")

        # ── Switches ──────────────────────────────────────────────────────
        switches = ctk.CTkFrame(self, fg_color="transparent")
        switches.grid(row=1, column=0, sticky="ew", padx=18, pady=(0, 8))
        self._switch(switches, "Enabled", self.enabled_var).pack(side="left", padx=(0, 18))
        self._switch(switches, "vMix", self.vmix_enabled_var, self._on_vmix_toggle).pack(side="left", padx=(0, 18))
        self._switch(switches, "OBS", self.obs_enabled_var, self._on_obs_toggle).pack(side="left")
        ctk.CTkLabel(switches, text="Words from", text_color=MUTED, font=font(12)).pack(side="left", padx=(28, 8))
        ctk.CTkSegmentedButton(switches, values=list(SOURCE_LABELS.values()), variable=self.source_var,
                               command=lambda _v: self._on_source_change(), font=font(12),
                               selected_color=ACCENT, selected_hover_color=ACCENT_HOVER).pack(side="left")

        # ── Body: OpenLP | Outputs ───────────────────────────────────────
        body = ctk.CTkFrame(self, fg_color="transparent")
        body.grid(row=2, column=0, sticky="ew", padx=12)
        body.grid_columnconfigure((0, 1), weight=1, uniform="cols")

        # Yehosef's Songs block (shown instead of OpenLP's connection fields)
        self.songs_box = self._section(body, "Yehosef's Songs")
        self.songs_url = self._field(self.songs_box, "Songbook address", preset.get("songs_url", "https://"))
        self.songs_state_lbl = ctk.CTkLabel(self.songs_box, text="", text_color=MUTED, font=font(12),
                                            anchor="w", justify="left", wraplength=320)
        self.songs_state_lbl.pack(fill="x", padx=14, pady=(2, 6))
        sb = ctk.CTkFrame(self.songs_box, fg_color="transparent")
        sb.pack(fill="x", padx=14, pady=(0, 6))
        self.pair_btn = accent_button(sb, "Pair this PC", self._pair, width=120)
        self.pair_btn.pack(side="left", padx=(0, 6))
        self.forget_btn = subtle_button(sb, "Forget key", self._forget_key, width=100, danger=True)
        self.forget_btn.pack(side="left")
        sopts = ctk.CTkFrame(self.songs_box, fg_color="transparent")
        sopts.pack(fill="x", padx=14, pady=(6, 14))
        self._check(sopts, "Clear outputs on blank", self.clear_blank_var).pack(anchor="w", pady=2)

        openlp = self._section(body, "OpenLP")
        self.openlp_box = openlp
        self.openlp_ip = self._field(openlp, "Host / IP", preset.get("openlp_ip", "127.0.0.1"))
        ports = ctk.CTkFrame(openlp, fg_color="transparent")
        ports.pack(fill="x", padx=14, pady=(0, 4))
        ports.grid_columnconfigure((0, 1), weight=1)
        self.openlp_http_port = self._field(ports, "HTTP port", str(preset.get("openlp_http_port", "4316")), grid=(0, 0))
        self.openlp_ws_port = self._field(ports, "WebSocket port", str(preset.get("openlp_ws_port", "4317")), grid=(0, 1))
        self.debounce_ms = self._field(openlp, "Debounce (ms) — lower is faster", str(debounce))
        opts = ctk.CTkFrame(openlp, fg_color="transparent")
        opts.pack(fill="x", padx=14, pady=(6, 14))
        self._check(opts, "Normalize whitespace", self.normalize_var).pack(anchor="w", pady=2)
        self._check(opts, "Strip HTML", self.strip_html_var).pack(anchor="w", pady=2)
        self._check(opts, "Clear outputs on blank", self.clear_blank_var).pack(anchor="w", pady=2)

        outputs = self._section(body, "Outputs")
        outputs.grid(row=0, column=1, sticky="nsew", padx=6, pady=6)
        self.outputs_hint = ctk.CTkLabel(outputs, text="Turn on vMix or OBS above to add outputs.",
                                         text_color=MUTED, font=font(12))

        # vMix block
        self.vmix_block = ctk.CTkFrame(outputs, fg_color="transparent")
        self.vmix_server = self._field(self.vmix_block, "vMix API URL",
                                       preset.get("vmix_server", "http://localhost:8088/api"))
        self._col_header(self.vmix_block, ("Input", "Title field", "Content"))
        self.vmix_rows_frame = ctk.CTkFrame(self.vmix_block, fg_color="transparent")
        self.vmix_rows_frame.pack(fill="x", padx=14)
        self._vmix_rows = []
        preset_inputs = preset.get("vmix_inputs", [])
        if isinstance(preset_inputs, dict):
            for k, v in preset_inputs.items():
                self._add_vmix_row({"input": k, "field": v})
        elif isinstance(preset_inputs, list) and preset_inputs:
            for it in preset_inputs:
                self._add_vmix_row(it)
        else:
            self._add_vmix_row()
        subtle_button(self.vmix_block, "+ Add input", lambda: (self._add_vmix_row(), self._changed()),
                      width=100).pack(anchor="w", padx=14, pady=(4, 12))

        # OBS block
        self.obs_block = ctk.CTkFrame(outputs, fg_color="transparent")
        obs_conn = ctk.CTkFrame(self.obs_block, fg_color="transparent")
        obs_conn.pack(fill="x", padx=14, pady=(0, 4))
        obs_conn.grid_columnconfigure(0, weight=3)
        obs_conn.grid_columnconfigure((1, 2), weight=2)
        self.obs_host = self._field(obs_conn, "OBS host", preset.get("obs_host", "127.0.0.1"), grid=(0, 0))
        self.obs_port = self._field(obs_conn, "Port", str(preset.get("obs_port", DEFAULT_OBS_PORT)), grid=(0, 1))
        self.obs_password = self._field(obs_conn, "Password", preset.get("obs_password", ""), grid=(0, 2), show="•")
        self._col_header(self.obs_block, ("Text source", "Content"))
        self.obs_rows_frame = ctk.CTkFrame(self.obs_block, fg_color="transparent")
        self.obs_rows_frame.pack(fill="x", padx=14)
        self._obs_rows = []
        preset_obs = preset.get("obs_sources", [])
        if isinstance(preset_obs, list) and preset_obs:
            for it in preset_obs:
                self._add_obs_row(it)
        else:
            self._add_obs_row({"source": preset.get("obs_source_name", "Lyrics")})
        subtle_button(self.obs_block, "+ Add source", lambda: (self._add_obs_row(), self._changed()),
                      width=100).pack(anchor="w", padx=14, pady=(4, 12))

        # ── Live preview ─────────────────────────────────────────────────
        prev = ctk.CTkFrame(self, fg_color=CARD_INNER, corner_radius=10)
        prev.grid(row=3, column=0, sticky="ew", padx=18, pady=(6, 8))
        prev.grid_columnconfigure(0, weight=1)
        ctk.CTkLabel(prev, text="LIVE NOW", text_color=MUTED, font=font(11, "bold")).grid(
            row=0, column=0, sticky="w", padx=14, pady=(10, 0))
        self.current_item_lbl = ctk.CTkLabel(prev, text="—", text_color=TEXT, font=font(12, "bold"), anchor="e")
        self.current_item_lbl.grid(row=0, column=1, sticky="e", padx=14, pady=(10, 0))
        self.preview = ctk.CTkTextbox(prev, height=96, wrap="word", font=font(15), fg_color="transparent",
                                      text_color=TEXT, activate_scrollbars=False)
        self.preview.grid(row=1, column=0, columnspan=2, sticky="ew", padx=8, pady=(0, 8))
        self.preview.configure(state="disabled")

        # ── Actions ──────────────────────────────────────────────────────
        actions = ctk.CTkFrame(self, fg_color="transparent")
        actions.grid(row=4, column=0, sticky="ew", padx=18, pady=(0, 16))
        self.test_src_btn = subtle_button(actions, "Test OpenLP", self._test_source, width=100)
        self.test_src_btn.pack(side="left", padx=(0, 6))
        self.ctl_frame = ctk.CTkFrame(actions, fg_color="transparent")
        for txt, a, w in (("◀ Prev", "prev", 70), ("Blank", "blank", 60), ("Next ▶", "next", 70)):
            subtle_button(self.ctl_frame, txt, lambda a=a: self._control(a), width=w).pack(side="left", padx=(0, 4))
        self.on_control = None
        self._test_vmix_btn = subtle_button(actions, "Test vMix", self._test_vmix, width=90)
        self._test_obs_btn = subtle_button(actions, "Test OBS", self._test_obs, width=90)
        self._actions_anchor = ctk.CTkFrame(actions, fg_color="transparent", width=1, height=1)
        self._actions_anchor.pack(side="left")
        subtle_button(actions, "↑", lambda: self.on_move_up and self.on_move_up(self), width=34).pack(side="left", padx=(12, 4))
        subtle_button(actions, "↓", lambda: self.on_move_down and self.on_move_down(self), width=34).pack(side="left")

        self.start_btn = accent_button(actions, "▶  Start", self._toggle_run, width=100)
        self.start_btn.pack(side="right")
        subtle_button(actions, "Delete", self._delete_self, width=80, danger=True).pack(side="right", padx=(0, 8))

        self._apply_visibility()
        self._apply_source()

    # ── widget helpers ────────────────────────────────────────────────────
    def _section(self, parent, title):
        frame = ctk.CTkFrame(parent, fg_color=CARD_INNER, corner_radius=10)
        ctk.CTkLabel(frame, text=title.upper(), text_color=MUTED, font=font(11, "bold")).pack(
            anchor="w", padx=14, pady=(12, 4))
        return frame

    def _col_header(self, parent, names):
        row = ctk.CTkFrame(parent, fg_color="transparent")
        row.pack(fill="x", padx=14, pady=(6, 0))
        for i, n in enumerate(names):
            row.grid_columnconfigure(i, weight=0 if n == "Content" else 1, uniform=None)
            ctk.CTkLabel(row, text=n, text_color=MUTED, font=font(11), anchor="w",
                         width=110 if n == "Content" else 60).grid(row=0, column=i, sticky="w", padx=(0, 6))
        ctk.CTkLabel(row, text="", width=30).grid(row=0, column=len(names))

    def _switch(self, parent, text, var, command=None):
        return ctk.CTkSwitch(parent, text=text, variable=var, onvalue=True, offvalue=False,
                             command=command or self._changed, font=font(13), text_color=TEXT,
                             progress_color=ACCENT)

    def _check(self, parent, text, var):
        return ctk.CTkCheckBox(parent, text=text, variable=var, onvalue=True, offvalue=False,
                               command=self._changed, font=font(12), text_color=TEXT,
                               checkbox_width=18, checkbox_height=18, corner_radius=5,
                               fg_color=ACCENT, hover_color=ACCENT_HOVER, border_width=2)

    def _entry(self, parent, value="", show=None, width=120):
        e = ctk.CTkEntry(parent, height=32, corner_radius=8, border_width=1, border_color=BORDER,
                         fg_color=CARD, text_color=TEXT, font=font(12), width=width, show=show)
        e.insert(0, str(value))
        e.bind("<KeyRelease>", lambda _e: self._changed())
        e.bind("<FocusOut>", lambda _e: self._changed())
        return e

    def _field(self, parent, label, value, grid=None, show=None):
        wrap = ctk.CTkFrame(parent, fg_color="transparent")
        ctk.CTkLabel(wrap, text=label, text_color=MUTED, font=font(11), anchor="w").pack(anchor="w")
        e = self._entry(wrap, value, show=show)
        e.pack(fill="x")
        if grid:
            wrap.grid(row=grid[0], column=grid[1], sticky="ew", padx=(0, 8) if grid[1] == 0 else (0, 8), pady=2)
        else:
            wrap.pack(fill="x", padx=14, pady=(0, 6))
        return e

    def _kind_box(self, parent, value):
        box = ctk.CTkComboBox(parent, values=CONTENT_KINDS, width=110, height=32, corner_radius=8,
                              border_width=1, border_color=BORDER, fg_color=CARD, text_color=TEXT,
                              button_color=SUBTLE_BTN, button_hover_color=SUBTLE_BTN_HOVER,
                              font=font(12), dropdown_font=font(12), command=lambda _v: self._changed())
        box.set(value or "lyrics")
        box.bind("<KeyRelease>", lambda _e: self._changed())
        return box

    def _add_vmix_row(self, p=None):
        p = p or {}
        row = ctk.CTkFrame(self.vmix_rows_frame, fg_color="transparent")
        row.pack(fill="x", pady=3)
        row.grid_columnconfigure((0, 1), weight=1)
        e_input = self._entry(row, p.get("input", "Input Name"), width=60)
        e_input.grid(row=0, column=0, sticky="ew", padx=(0, 6))
        e_field = self._entry(row, p.get("field", "Message.Text"), width=60)
        e_field.grid(row=0, column=1, sticky="ew", padx=(0, 6))
        e_kind = self._kind_box(row, p.get("kind", "lyrics"))
        e_kind.grid(row=0, column=2, padx=(0, 6))
        rec = (row, e_input, e_field, e_kind)
        subtle_button(row, "✕", lambda: self._remove_row(self._vmix_rows, rec), width=30, danger=True).grid(row=0, column=3)
        self._vmix_rows.append(rec)

    def _add_obs_row(self, p=None):
        p = p or {}
        row = ctk.CTkFrame(self.obs_rows_frame, fg_color="transparent")
        row.pack(fill="x", pady=3)
        row.grid_columnconfigure(0, weight=1)
        e_source = self._entry(row, p.get("source", "Lyrics"), width=60)
        e_source.grid(row=0, column=0, sticky="ew", padx=(0, 6))
        e_kind = self._kind_box(row, p.get("kind", "lyrics"))
        e_kind.grid(row=0, column=1, padx=(0, 6))
        rec = (row, e_source, e_kind)
        subtle_button(row, "✕", lambda: self._remove_row(self._obs_rows, rec), width=30, danger=True).grid(row=0, column=2)
        self._obs_rows.append(rec)

    def _remove_row(self, rows, rec):
        if rec in rows:
            rows.remove(rec)
        rec[0].destroy()
        self._changed()

    # ── visibility ────────────────────────────────────────────────────────
    def _apply_visibility(self):
        vmix, obs = self.vmix_enabled_var.get(), self.obs_enabled_var.get()
        self.outputs_hint.pack_forget()
        self.vmix_block.pack_forget()
        self.obs_block.pack_forget()
        if vmix:
            self.vmix_block.pack(fill="x")
        if obs:
            self.obs_block.pack(fill="x", pady=(8 if vmix else 0, 0))
        if not vmix and not obs:
            self.outputs_hint.pack(anchor="w", padx=14, pady=(0, 14))

        self._test_vmix_btn.pack_forget()
        self._test_obs_btn.pack_forget()
        if vmix:
            self._test_vmix_btn.pack(side="left", padx=(0, 6), before=self._actions_anchor)
        if obs:
            self._test_obs_btn.pack(side="left", padx=(0, 6), before=self._actions_anchor)

    def source(self):
        return SOURCE_SONGS if self.source_var.get() == SOURCE_LABELS[SOURCE_SONGS] else SOURCE_OPENLP

    def _on_source_change(self):
        self._apply_source()
        self._changed()

    def _apply_source(self):
        songs = self.source() == SOURCE_SONGS
        self.openlp_box.grid_forget()
        self.songs_box.grid_forget()
        (self.songs_box if songs else self.openlp_box).grid(row=0, column=0, sticky="nsew", padx=6, pady=6)
        self.health_labels["OpenLP"].pack_forget()
        self.health_labels["Songs"].pack_forget()
        self.health_labels["Songs" if songs else "OpenLP"].pack(side="left", padx=(0, 12),
                                                                 before=self.health_labels["vMix"])
        self.test_src_btn.configure(text="Test songbook" if songs else "Test OpenLP")
        self.ctl_frame.pack_forget()
        if songs and self._songs.get("songs_control") and self._songs.get("songs_key"):
            self.ctl_frame.pack(side="left", padx=(6, 0), before=self._actions_anchor)
        if self._songs.get("songs_key"):
            who = self._songs.get("songs_org") or "the songbook"
            ctl = " It may also move the slides." if self._songs.get("songs_control") else ""
            self.songs_state_lbl.configure(text=f"✅ Paired with {who} as “{self._songs.get('songs_device') or 'this PC'}”.{ctl}",
                                           text_color=TEXT)
            self.pair_btn.configure(text="Pair again")
            self.forget_btn.configure(state="normal")
        else:
            self.songs_state_lbl.configure(text="Not paired yet. Enter the address, press Pair, and ask an admin to "
                                                "enter the code on the Outputs page.", text_color=MUTED)
            self.pair_btn.configure(text="Pair this PC")
            self.forget_btn.configure(state="disabled")

    def _forget_key(self):
        if not messagebox.askyesno("Forget key", "Remove this PC's songbook key? You will need to pair it again."):
            return
        self._songs = {"songs_key": "", "songs_org": "", "songs_device": "", "songs_control": False}
        self._apply_source()
        self._changed()

    def _pair(self):
        try:
            base = songs_base(self.songs_url.get())
        except SongsError as e:
            messagebox.showerror("Pair with Yehosef's Songs", str(e))
            return
        if self._pairing is not None and self._pairing.winfo_exists():
            self._pairing.focus()
            return
        self._pairing = PairWindow(self, base, platform.node() or "LyriSync PC", self._paired)

    def _paired(self, result):
        self._songs = {"songs_key": result.get("key", ""), "songs_org": result.get("org", ""),
                       "songs_device": result.get("device", ""), "songs_control": bool(result.get("can_control"))}
        self._apply_source()
        self._changed()

    def _control(self, action):
        if self.on_control:
            self.on_control(self, action)

    def _test_source(self):
        if self.source() == SOURCE_OPENLP:
            return self._test_openlp()
        try:
            base = songs_base(self.songs_url.get())
            t0 = time.perf_counter()
            hello = songs_request("GET", base, "/api/v1/hello/", timeout=5)
            if not self._songs.get("songs_key"):
                messagebox.showinfo("Songbook Test", f"Found {hello.get('name', 'the songbook')} ✅\nNow pair this PC.")
                return
            d = songs_request("GET", base, "/api/v1/live/", key=self._songs["songs_key"], params={"wait": 0}, timeout=5)
            ms = (time.perf_counter() - t0) * 1000
            now = "\n".join(d.get("lines") or []) or ("(the feed is closed outside service times)" if d.get("closed")
                                                      else "(nothing on screen)")
            messagebox.showinfo("Songbook Test", f"OK ✅  ({ms:.0f} ms)\n{d.get('org', '')} · {d.get('title', '')}\n\n{now[:300]}")
        except Exception as e:
            messagebox.showerror("Songbook Test", f"Failed ❌\n{e}")

    def _on_vmix_toggle(self):
        self._apply_visibility()
        self._changed()

    def _on_obs_toggle(self):
        self._apply_visibility()
        self._changed()

    def _changed(self):
        # Save at most every 400 ms while typing instead of on every key press.
        if self._save_job is not None:
            try:
                self.after_cancel(self._save_job)
            except Exception:
                pass
        self._save_job = self.after(400, self._flush_changed)

    def _flush_changed(self):
        self._save_job = None
        self.on_changed()

    # ── state from the engine ────────────────────────────────────────────
    def set_index_title(self, idx):
        self.title_lbl.configure(text=f"Connection {idx}")

    def set_running(self, running):
        if running:
            self.start_btn.configure(text="■  Stop", fg_color=SUBTLE_BTN, hover_color=SUBTLE_BTN_HOVER, text_color=TEXT)
        else:
            self.start_btn.configure(text="▶  Start", fg_color=ACCENT, hover_color=ACCENT_HOVER, text_color="#ffffff")
            self.latency_lbl.configure(text="")
            for lbl in self.health_labels.values():
                lbl.configure(text_color=IDLE)

    def set_status(self, text, color=None):
        if color is None:
            if "error" in text.lower():
                color = BAD
            elif text in ("Running", "Live", "Subscribed"):
                color = GOOD
            elif text in ("Connecting…", "Reconnecting", "Starting…", "Stopping"):
                color = WARN
            else:
                color = IDLE
        short = text if len(text) <= 38 else text[:36] + "…"
        self.status_pill.set(short, color)

    def set_preview(self, text):
        self.preview.configure(state="normal")
        self.preview.delete("1.0", "end")
        self.preview.insert("1.0", text)
        self.preview.configure(state="disabled")

    def set_current_item(self, title):
        self.current_item_lbl.configure(text=title or "—")

    def set_latency(self, ms):
        color = GOOD if ms < 100 else (WARN if ms < 300 else BAD)
        self.latency_lbl.configure(text=f"⚡ {ms:.0f} ms", text_color=color)

    def set_health(self, target, ok, msg=""):
        lbl = self.health_labels.get(target)
        if lbl:
            lbl.configure(text_color=GOOD if ok else BAD)

    def get_config(self):
        vmix_inputs = []
        for _, i, f, k in self._vmix_rows:
            iv, fv = i.get().strip(), f.get().strip()
            if iv and fv:
                vmix_inputs.append({'input': iv, 'field': fv, 'kind': k.get().strip() or "lyrics"})
        obs_sources = []
        for _, s, k in self._obs_rows:
            sv = s.get().strip()
            if sv:
                obs_sources.append({'source': sv, 'kind': k.get().strip() or "lyrics"})

        try:
            debounce = int(self.debounce_ms.get().strip() or DEFAULT_DEBOUNCE_MS)
        except ValueError:
            raise ValueError("Debounce must be a whole number of milliseconds.")

        return {
            "enabled": bool(self.enabled_var.get()),
            "openlp_ip": self.openlp_ip.get().strip(),
            "openlp_http_port": self.openlp_http_port.get().strip(),
            "openlp_ws_port": self.openlp_ws_port.get().strip(),
            "vmix_enabled": bool(self.vmix_enabled_var.get()),
            "vmix_server": self.vmix_server.get().strip(),
            "vmix_inputs": vmix_inputs,
            "obs_enabled": bool(self.obs_enabled_var.get()),
            "obs_host": self.obs_host.get().strip(),
            "obs_port": self.obs_port.get().strip(),
            "obs_password": self.obs_password.get(),
            "obs_source_name": obs_sources[0]["source"] if obs_sources else "Lyrics",
            "obs_sources": obs_sources,
            "debounce_ms": debounce,
            "event_cooldown_ms": self._event_cooldown,
            "normalize_whitespace": bool(self.normalize_var.get()),
            "strip_html": bool(self.strip_html_var.get()),
            "clear_on_blank": bool(self.clear_blank_var.get()),
            "source": self.source(),
            "songs_url": self.songs_url.get().strip(),
            **self._songs,
        }

    # ── actions ──────────────────────────────────────────────────────────
    def _toggle_run(self):
        if self.start_btn.cget("text").endswith("Stop"):
            self.on_stop_one and self.on_stop_one(self)
        else:
            self.on_start_one and self.on_start_one(self)

    def _test_openlp(self):
        try:
            url = (f"http://{fast_host(self.openlp_ip.get())}:{self.openlp_http_port.get().strip()}"
                   f"/api/v2/controller/live-items")
            t0 = time.perf_counter()
            r = requests.get(url, timeout=3)
            r.raise_for_status()
            ms = (time.perf_counter() - t0) * 1000
            data = r.json()
            slides = data.get("slides", [])
            sel = next((s for s in slides if s.get("selected")), None)
            messagebox.showinfo("OpenLP Test",
                                f"OK ✅  ({ms:.0f} ms)\nSlides: {len(slides)}\nSelected text:\n"
                                f"{(sel or {}).get('text', '')[:300]}")
        except Exception as e:
            messagebox.showerror("OpenLP Test", f"Failed ❌\n{e}")

    def _test_vmix(self):
        try:
            conf = self.get_config()
            t0 = time.perf_counter()
            for it in conf["vmix_inputs"]:
                requests.get(fast_url(conf["vmix_server"]),
                             params={"Function": "SetText", "Input": it["input"],
                                     "SelectedName": it["field"], "Value": "[TEST]"},
                             timeout=3)
            ms = (time.perf_counter() - t0) * 1000
            messagebox.showinfo("vMix Test", f"OK ✅  ({ms:.0f} ms)\nSetText requests sent.")
        except Exception as e:
            messagebox.showerror("vMix Test", f"Failed ❌\n{e}")

    def _test_obs(self):
        try:
            conf = self.get_config()
            if not OBS_WS_AVAILABLE:
                raise RuntimeError("obs-websocket-py is not installed.")
            ws = obsws(fast_host(conf["obs_host"]) or "127.0.0.1",
                       int(conf["obs_port"] or DEFAULT_OBS_PORT), conf["obs_password"] or "", timeout=3)
            ws.connect()
            count = 0
            try:
                for item in conf.get("obs_sources", []):
                    name = item.get("source", "").strip()
                    if name:
                        ws.call(obs_requests.SetInputSettings(inputName=name, inputSettings={"text": "[TEST]"},
                                                              overlay=True))
                        count += 1
            finally:
                ws.disconnect()
            messagebox.showinfo("OBS Test", f"OK ✅\nOBS text update sent to {count} source(s).")
        except Exception as e:
            messagebox.showerror("OBS Test", f"Failed ❌\n{e}")

    def _delete_self(self):
        if messagebox.askyesno("Delete connection", "Delete this connection?") and self.on_remove:
            self.on_remove(self)


class PairWindow(ctk.CTkToplevel):
    """Shows the pairing code and waits until an admin approves it on the songbook's Outputs page."""

    def __init__(self, card, base, name, on_done):
        super().__init__(card)
        self.title("Pair with Yehosef's Songs")
        self.geometry("440x300")
        self.configure(fg_color=APP_BG)
        self.resizable(False, False)
        self._base, self._done, self._secret, self._until = base, on_done, None, 0
        self._closed = False
        self.protocol("WM_DELETE_WINDOW", self._close)
        ctk.CTkLabel(self, text="Pairing code", font=font(14, "bold"), text_color=MUTED).pack(pady=(26, 4))
        self.code_lbl = ctk.CTkLabel(self, text="…", font=ctk.CTkFont(family="Consolas", size=40, weight="bold"),
                                     text_color=TEXT)
        self.code_lbl.pack()
        self.msg = ctk.CTkLabel(self, text="Asking the songbook…", font=font(12), text_color=MUTED,
                                wraplength=380, justify="center")
        self.msg.pack(pady=(10, 14), padx=20)
        subtle_button(self, "Cancel", self._close, width=90).pack()
        threading.Thread(target=self._start, args=(name,), daemon=True).start()

    def _ui(self, fn, *a):
        if not self._closed:
            try:
                self.after(0, fn, *a)
            except Exception:
                pass

    def _start(self, name):
        try:
            songs_request("GET", self._base, "/api/v1/hello/", timeout=8)
            d = songs_request("POST", self._base, "/api/v1/pair/start/", json={"name": name[:80]}, timeout=8)
        except Exception as e:
            self._ui(self._fail, str(e))
            return
        self._secret = d["secret"]
        self._until = time.time() + 60 * int(d.get("minutes") or 10)
        self._ui(self._show_code, d["code"])
        while not self._closed and time.time() < self._until:
            time.sleep(3)
            if self._closed:
                return
            try:
                r = songs_request("POST", self._base, "/api/v1/pair/finish/", json={"secret": self._secret}, timeout=8)
            except Exception:
                continue        # a short network hiccup: keep waiting
            if r.get("state") == "ready":
                self._ui(self._finish, r)
                return
            if r.get("state") == "gone":
                self._ui(self._fail, "The code was refused or has expired. Press Pair again.")
                return
        self._ui(self._fail, "The code expired. Press Pair again.")

    def _show_code(self, code):
        self.code_lbl.configure(text=" ".join(code))
        self.msg.configure(text="Ask an admin to enter this code on the songbook:\n"
                                "Outputs → Live feed devices → Pair a LyriSync PC.\nWaiting for approval…")

    def _finish(self, r):
        self._done(r)
        messagebox.showinfo("Paired ✅", f"This PC is paired with {r.get('org', 'the songbook')}.\n"
                                         "Press Start on the connection to send the words to vMix / OBS.", parent=self)
        self._close()

    def _fail(self, msg):
        self.code_lbl.configure(text="—")
        self.msg.configure(text=msg, text_color=BAD)

    def _close(self):
        self._closed = True
        self.destroy()


HELP_TEXT = f"""{APP_VERSION}

1. OpenLP
• OpenLP usually uses HTTP port 4316 and WebSocket port 4317.
• If LyriSync runs on the same PC as OpenLP, use 127.0.0.1.
• If OpenLP runs on another PC, use that PC's local IP address
  (Windows: open Command Prompt, type ipconfig, look for IPv4 Address).

2. vMix
• vMix API is usually on: http://YOUR-IP:8088/api
• Add one or more inputs. Input must match the vMix title input's name;
  the title field is often Message.Text.
• Content picks what is sent: lyrics, title, author, copyright or footer.

3. OBS
• OBS 28 and newer has WebSocket built in: Tools → WebSocket Server Settings.
• Enable the server, note the port (usually 4455) and password.
• Create Text sources in OBS (for example Lyrics) and add them here.

4. Yehosef's Songs instead of OpenLP
• Pick "Words from: Yehosef's Songs" on a connection.
• Enter the songbook's address (https://…), press "Pair this PC", and ask
  an admin to enter the code on the songbook: Outputs → Live feed devices →
  Pair a LyriSync PC. The key is stored only on this PC.
• Content can also be section, second (second language) and next (the next
  slide), for a confidence monitor or a two-language title.
• The songbook can limit the feed to service times and to your church's IP
  address. Outside those, the outputs stay empty.
• If the admin allowed it, Prev / Next / Blank move the slides from here.

5. Speed tips
• The ⚡ number on each card is the time from OpenLP's event to vMix/OBS
  being updated.
• Debounce: 0-15 ms is fastest. Raise it only if outputs flicker when you
  click through slides very quickly.
• Use 127.0.0.1 rather than localhost (LyriSync does this for you).
• LyriSync keeps one OBS connection open and updates every output in parallel.

6. Packages
pip install customtkinter websockets requests obs-websocket-py

7. EXE build
pyinstaller --noconfirm --onefile --windowed --icon LyriSync3.ico --collect-data customtkinter LyriSync3-6.py
"""


class HelpWindow(ctk.CTkToplevel):
    def __init__(self, parent):
        super().__init__(parent)
        self.title("LyriSync Help")
        self.geometry("760x640")
        self.configure(fg_color=APP_BG)
        ctk.CTkLabel(self, text="Connecting OpenLP, vMix and OBS", font=font(20, "bold"),
                     text_color=TEXT).pack(anchor="w", padx=24, pady=(20, 8))
        box = ctk.CTkTextbox(self, wrap="word", font=font(13), fg_color=CARD, text_color=TEXT,
                             corner_radius=12, border_width=1, border_color=BORDER)
        box.pack(fill="both", expand=True, padx=24, pady=(0, 24))
        box.insert("1.0", HELP_TEXT)
        box.configure(state="disabled")
        self.after(100, self.lift)


class App(ctk.CTk):
    def __init__(self):
        self._settings = self._load_settings()
        ctk.set_appearance_mode(self._settings.get("appearance", "Dark"))
        ctk.set_default_color_theme("blue")
        super().__init__()
        self.title(APP_VERSION)
        self.geometry(self._settings.get("geometry", "1180x880"))
        self.minsize(940, 600)
        self.configure(fg_color=APP_BG)

        for icon in ICON_CANDIDATES:
            if os.path.exists(icon):
                try:
                    self.iconbitmap(icon)
                    break
                except Exception:
                    pass

        self.connections_map = {}
        self.cards = []
        self._help = None

        self._build_ui()
        self._load_config_into_ui()
        self.protocol("WM_DELETE_WINDOW", self._on_close)

    # ── settings ──────────────────────────────────────────────────────────
    def _load_settings(self):
        try:
            with open(SETTINGS_FILE, "r", encoding="utf-8") as f:
                data = json.load(f)
                return data if isinstance(data, dict) else {}
        except Exception:
            return {}

    def _save_settings(self):
        try:
            self._settings["geometry"] = self.geometry()
            with open(SETTINGS_FILE, "w", encoding="utf-8") as f:
                json.dump(self._settings, f, indent=2)
        except Exception:
            pass

    # ── layout ────────────────────────────────────────────────────────────
    def _build_ui(self):
        top = ctk.CTkFrame(self, fg_color=CARD, corner_radius=0, height=64, border_width=0)
        top.pack(fill="x")
        top.grid_columnconfigure(1, weight=1)

        brand = ctk.CTkFrame(top, fg_color="transparent")
        brand.grid(row=0, column=0, sticky="w", padx=20, pady=12)
        ctk.CTkLabel(brand, text="♪", font=font(24, "bold"), text_color=ACCENT).pack(side="left", padx=(0, 8))
        ctk.CTkLabel(brand, text=APP_NAME, font=font(20, "bold"), text_color=TEXT).pack(side="left")
        ctk.CTkLabel(brand, text=APP_VERSION.replace(APP_NAME, "").strip(), font=font(12),
                     text_color=MUTED).pack(side="left", padx=(8, 0), pady=(6, 0))

        self.global_pill = StatusPill(top, "Stopped")
        self.global_pill.grid(row=0, column=1, sticky="w", padx=8)

        actions = ctk.CTkFrame(top, fg_color="transparent")
        actions.grid(row=0, column=2, sticky="e", padx=20)
        self.appearance = ctk.CTkSegmentedButton(
            actions, values=["Light", "Dark", "System"], command=self._set_appearance, font=font(12),
            selected_color=ACCENT, selected_hover_color=ACCENT_HOVER)
        self.appearance.set(self._settings.get("appearance", "Dark"))
        self.appearance.pack(side="left", padx=(0, 14))
        subtle_button(actions, "Import", self._import_config, width=72).pack(side="left", padx=3)
        subtle_button(actions, "Export", self._export_config, width=72).pack(side="left", padx=3)
        subtle_button(actions, "Help", self._show_help, width=60).pack(side="left", padx=3)
        subtle_button(actions, "+ Connection", self._add_card, width=110).pack(side="left", padx=(12, 3))
        self.start_btn = accent_button(actions, "▶  Start all", self._toggle_all, width=120)
        self.start_btn.pack(side="left", padx=(3, 0))

        self.scroll = ctk.CTkScrollableFrame(self, fg_color="transparent", corner_radius=0)
        self.scroll.pack(fill="both", expand=True, padx=12, pady=(8, 0))
        self.scroll.grid_columnconfigure(0, weight=1)

        footer = ctk.CTkFrame(self, fg_color="transparent", height=28)
        footer.pack(fill="x", padx=20, pady=(2, 8))
        ctk.CTkLabel(footer, text=f"Settings are saved automatically  •  {CONFIG_FILE}",
                     font=font(11), text_color=MUTED).pack(side="left")

    def _set_appearance(self, mode):
        ctk.set_appearance_mode(mode)
        self._settings["appearance"] = mode
        self._save_settings()

    # ── cards ─────────────────────────────────────────────────────────────
    def _add_card(self, preset=None):
        card = ConnectionCard(
            self.scroll, index=len(self.cards) + 1, preset=preset,
            on_remove=self._remove_card, on_move_up=self._move_card_up, on_move_down=self._move_card_down,
            on_start_one=self._start_one, on_stop_one=self._stop_one, on_changed=self._save_config_quiet,
        )
        card.on_control = self._control
        self.cards.append(card)
        self._repack()
        if preset is None:
            self._save_config_quiet()

    def _repack(self):
        for i, c in enumerate(self.cards):
            c.grid(row=i, column=0, sticky="ew", padx=4, pady=8)
            c.set_index_title(i + 1)

    def _remove_card(self, card):
        self._stop_one(card, silent=True)
        card.destroy()
        self.cards.remove(card)
        self._repack()
        self._save_config()

    def _move_card_up(self, card):
        idx = self.cards.index(card)
        if idx > 0:
            self.cards[idx], self.cards[idx - 1] = self.cards[idx - 1], self.cards[idx]
            self._repack()
            self._save_config()

    def _move_card_down(self, card):
        idx = self.cards.index(card)
        if idx < len(self.cards) - 1:
            self.cards[idx], self.cards[idx + 1] = self.cards[idx + 1], self.cards[idx]
            self._repack()
            self._save_config()

    # ── config ────────────────────────────────────────────────────────────
    def _load_config(self):
        if os.path.exists(CONFIG_FILE):
            try:
                with open(CONFIG_FILE, "r", encoding="utf-8") as f:
                    data = json.load(f)
                    return data if isinstance(data, list) else []
            except Exception:
                return []
        return []

    def _write_config(self, conf_list):
        tmp = CONFIG_FILE + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(conf_list, f, indent=2)
        os.replace(tmp, CONFIG_FILE)

    def _save_config_quiet(self):
        try:
            self._write_config([c.get_config() for c in self.cards])
        except Exception:
            pass

    def _save_config(self):
        try:
            conf_list = [c.get_config() for c in self.cards]
        except Exception as e:
            messagebox.showerror("Invalid configuration", str(e))
            return
        try:
            self._write_config(conf_list)
        except Exception as e:
            messagebox.showerror("Error", f"Failed to save config: {e}")

    def _load_config_into_ui(self):
        presets = self._load_config()
        if presets:
            for preset in presets:
                self._add_card(preset=preset)
        else:
            self._add_card()

    def _export_config(self):
        try:
            conf_list = [c.get_config() for c in self.cards]
        except Exception as e:
            messagebox.showerror("Invalid configuration", str(e))
            return
        path = filedialog.asksaveasfilename(defaultextension=".json", filetypes=[("JSON files", "*.json")],
                                            title="Export Config")
        if not path:
            return
        try:
            with open(path, "w", encoding="utf-8") as f:
                json.dump(conf_list, f, indent=2)
            messagebox.showinfo("Export", "Configuration exported.")
        except Exception as e:
            messagebox.showerror("Export failed", str(e))

    def _import_config(self):
        path = filedialog.askopenfilename(defaultextension=".json", filetypes=[("JSON files", "*.json")],
                                          title="Import Config")
        if not path:
            return
        try:
            with open(path, "r", encoding="utf-8") as f:
                data = json.load(f)
            if not isinstance(data, list):
                raise ValueError("Imported file must be a JSON array of connection objects.")
        except Exception as e:
            messagebox.showerror("Import failed", f"Could not read config:\n{e}")
            return
        if not messagebox.askyesno("Replace current config",
                                   "This stops running connections and replaces them. Continue?"):
            return
        for c in list(self.cards):
            self._stop_one(c, silent=True)
            c.destroy()
        self.cards.clear()
        for preset in data:
            self._add_card(preset=preset)
        self._save_config_quiet()
        messagebox.showinfo("Import", "Configuration imported.")

    # ── running ───────────────────────────────────────────────────────────
    def _refresh_global(self):
        if self.connections_map:
            n = len(self.connections_map)
            self.global_pill.set(f"Running · {n} connection{'s' if n != 1 else ''}", GOOD)
            self.start_btn.configure(text="■  Stop all")
        else:
            self.global_pill.set("Stopped", IDLE)
            self.start_btn.configure(text="▶  Start all")

    def _toggle_all(self):
        if not self.connections_map:
            started = False
            for card in self.cards:
                try:
                    conf = card.get_config()
                except Exception as e:
                    messagebox.showerror("Invalid configuration", str(e))
                    return
                if conf.get("enabled", True):
                    self._start_one(card, use_conf=conf, silent=True)
                    started = True
                else:
                    card.set_status("Disabled")
            if not started:
                self.global_pill.set("Nothing to run", WARN)
                return
        else:
            for card in list(self.connections_map):
                self._stop_one(card, silent=True)
        self._refresh_global()

    def _start_one(self, card, use_conf=None, silent=False):
        if card in self.connections_map:
            return
        try:
            conf = use_conf or card.get_config()
        except Exception as e:
            if not silent:
                messagebox.showerror("Invalid configuration", str(e))
            return
        if not conf.get("enabled", True):
            card.set_status("Disabled")
            if not silent:
                messagebox.showinfo("Disabled", "Turn on Enabled to start this connection.")
            return

        ui = self.after

        def log_cb(msg):
            if _can_print():
                print(msg)

        cls = SongsConnection if conf.get("source") == SOURCE_SONGS else OpenLPConnection
        conn = cls(
            conf,
            on_status=lambda m, c=card: ui(0, c.set_status, m),
            on_log=log_cb,
            on_preview=lambda t, c=card: ui(0, c.set_preview, t),
            on_health=lambda target, ok, msg="", c=card: ui(0, c.set_health, target, ok, msg),
            on_item_title=lambda t, c=card: ui(0, c.set_current_item, t),
            on_latency=lambda ms, c=card: ui(0, c.set_latency, ms),
        )
        self.connections_map[card] = conn
        card.set_status("Starting…")
        card.set_running(True)
        conn.start()
        self._refresh_global()

    def _stop_one(self, card, silent=False):
        conn = self.connections_map.pop(card, None)
        if not conn:
            return
        threading.Thread(target=conn.stop, daemon=True).start()   # don't freeze the UI
        card.set_status("Stopped")
        card.set_running(False)
        self._refresh_global()

    def _control(self, card, action):
        """Prev / Next / Blank on the songbook, off the UI thread."""
        conf = card.get_config()
        conn = self.connections_map.get(card)

        def run():
            try:
                if isinstance(conn, SongsConnection):
                    conn.act(action)
                else:
                    songs_request("POST", songs_base(conf.get("songs_url")), "/api/v1/live/act/",
                                  key=conf.get("songs_key"), json={"action": action}, timeout=5)
            except Exception as e:
                self.after(0, lambda: messagebox.showerror("Songbook", f"{action.title()} failed ❌\n{e}"))

        threading.Thread(target=run, daemon=True).start()

    def _show_help(self):
        if self._help is not None and self._help.winfo_exists():
            self._help.focus()
            return
        self._help = HelpWindow(self)

    def _on_close(self):
        for conn in list(self.connections_map.values()):
            try:
                conn.stop()
            except Exception:
                pass
        self._save_config_quiet()
        self._save_settings()
        self.destroy()


if __name__ == "__main__":
    app = App()
    app.mainloop()
