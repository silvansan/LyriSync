import tkinter as tk
from tkinter import ttk, messagebox, filedialog
import asyncio
import websockets
import requests
import json
import os
import sys
import threading
import time
import re

try:
    from obswebsocket import obsws, requests as obs_requests
    OBS_WS_AVAILABLE = True
except Exception:
    obsws = None
    obs_requests = None
    OBS_WS_AVAILABLE = False

APP_VERSION = "LyriSync 3.4"
DEFAULT_HTTP_TIMEOUT = 2.5
DEFAULT_DEBOUNCE_MS = 80
DEFAULT_EVENT_COOLDOWN_MS = 120
DEFAULT_OBS_PORT = 4455

if getattr(sys, 'frozen', False):
    BASE_DIR = os.path.dirname(sys.executable)
else:
    BASE_DIR = os.path.dirname(os.path.abspath(__file__))

CONFIG_DIR = os.path.join(os.getenv('APPDATA') or BASE_DIR, "LyriSync")
os.makedirs(CONFIG_DIR, exist_ok=True)
CONFIG_FILE = os.path.join(CONFIG_DIR, "openlp_vmix_config.json")
ICON_FILE = os.path.join(BASE_DIR, "iconLyriSync.ico")


class GreyTheme:
    def __init__(self):
        self.bg = "#d9d9d9"
        self.card = "#efefef"
        self.card2 = "#e4e4e4"
        self.fg = "#222222"
        self.muted = "#666666"
        self.border = "#b7b7b7"
        self.input = "#ffffff"
        self.preview = "#ffffff"
        self.primary = "#dcdcdc"
        self.primary_active = "#cfcfcf"
        self.danger = "#d7b0b0"
        self.danger_active = "#c99f9f"
        self.success = "#2e7d32"
        self.warning = "#9c6b00"


class OpenLPConnection:
    def __init__(self, config, on_status=None, on_log=None, on_preview=None, on_health=None, on_item_title=None):
        self.config = config
        self._running = False
        self._thread = None
        self._on_status = on_status or (lambda s: None)
        self._on_log = on_log or (lambda s: None)
        self._on_preview = on_preview or (lambda s: None)
        self._on_health = on_health or (lambda target, ok, msg='': None)
        self._on_item_title = on_item_title or (lambda title: None)
        self._current_meta = {'lyrics': '', 'title': '', 'footer': '', 'author': '', 'copyright': '', 'item_id': ''}
        self._session = requests.Session()
        self._last_event_ts = 0.0
        self._last_fetch_text = None
        self._last_sent_text = None
        self._debounce_timer = None
        self._debounce_lock = threading.Lock()
        self._cached_item_id = None
        self._cached_slides = []
        self._last_ws_item = None
        self._last_ws_slide = None
        self._pending_item_change_until = 0.0
        self._pending_item_change_target = None
        self._force_refresh_next = False

    def log(self, msg):
        self._on_log(msg)

    def start(self):
        if self._running:
            return
        self._running = True
        self._thread = threading.Thread(target=self._thread_main, daemon=True)
        self._thread.start()
        self._on_status("Running")
        self.log("Connection started.")

    def stop(self):
        self._running = False
        self._cancel_debounce()
        self._on_status("Stopping")
        self.log("Stopping connection...")
        if self._thread and self._thread.is_alive():
            for _ in range(40):
                if not self._thread.is_alive():
                    break
                time.sleep(0.05)
        self._on_status("Stopped")
        self.log("Connection stopped.")

    def _cancel_debounce(self):
        with self._debounce_lock:
            if self._debounce_timer:
                try:
                    self._debounce_timer.cancel()
                except Exception:
                    pass
                self._debounce_timer = None

    def _thread_main(self):
        try:
            asyncio.run(self._monitor_slides())
        except Exception as e:
            self.log(f"Fatal loop error: {e}")
            self._on_status(f"Error: {e}")

    async def _monitor_slides(self):
        uri = f"ws://{self.config['openlp_ip']}:{self.config['openlp_ws_port']}/ws"
        backoff = 1
        while self._running:
            try:
                self._on_status("Connecting…")
                self.log(f"Connecting to OpenLP WebSocket: {uri}")
                async with websockets.connect(uri, ping_interval=20, ping_timeout=10) as websocket:
                    self._on_status("Subscribed")
                    self.log("OpenLP WebSocket connected.")
                    self._on_health("OpenLP", True, "WebSocket connected")

                    for ch in ("live", "slide", "display", "alert", "controller"):
                        await websocket.send(json.dumps({"action": "subscribe", "channel": ch}))
                    self.log("Subscribed to live, slide, display, alert, controller.")

                    self._schedule_push_latest("initial_connect")
                    backoff = 1

                    while self._running:
                        msg = await websocket.recv()
                        self._handle_ws_message(msg)

            except Exception as e:
                self._on_status(f"WS error: {e}")
                self.log(f"WebSocket error: {e}")
                self._on_health("OpenLP", False, str(e))
                if self._running:
                    self._on_status("Reconnecting")
                    await asyncio.sleep(backoff)
                    backoff = min(backoff * 2, 10)

    def _handle_ws_message(self, msg):
        if not self._running:
            return

        try:
            data = json.loads(msg)
        except Exception:
            self.log("Received non-JSON WebSocket message; ignored.")
            return

        now = time.time()
        min_gap = float(self.config.get("event_cooldown_ms", DEFAULT_EVENT_COOLDOWN_MS)) / 1000.0
        if now - self._last_event_ts < min_gap:
            return
        self._last_event_ts = now

        results = data.get("results") if isinstance(data, dict) else None
        if isinstance(results, dict):
            self.log("RAW WS JSON: " + json.dumps(data, ensure_ascii=False))

            if results.get("blank") or results.get("theme") or results.get("display"):
                if self.config.get("clear_on_blank", True):
                    self.log("Blank/theme/display event received; clearing outputs.")
                    self._send_text_to_outputs("")
                return

            new_item_id = results.get("item")
            slide_no = results.get("slide")

            # IMPORTANT FIX:
            # OpenLP can emit the new item id before /live-items has fully refreshed.
            # When that happens, using the old cache can make LyriSync think the text
            # is unchanged. On an item change we therefore invalidate the cache, keep
            # the slide number from the event, and force a fresh HTTP read.
            if new_item_id is not None and new_item_id != self._last_ws_item:
                self.log(f"New item selected: {new_item_id} (was {self._last_ws_item}). Forcing fresh slide fetch.")
                self._last_ws_item = new_item_id
                self._last_ws_slide = slide_no
                self._cached_item_id = None
                self._cached_slides = []
                self._last_fetch_text = None
                self._force_refresh_next = True
                self._pending_item_change_until = time.time() + 3.0
                self._pending_item_change_target = new_item_id
            elif slide_no is not None:
                self._last_ws_slide = slide_no

        if self._is_relevant_message(data):
            self.log("Relevant OpenLP event received.")
            reason = "item_changed" if getattr(self, "_force_refresh_next", False) else "websocket_event"
            self._schedule_push_latest(reason)

            # Several follow-up fetches handle OpenLP timing: the WebSocket event can
            # arrive before /live-items has switched. We keep retrying for a short
            # window until the fetched text actually changes.
            if reason == "item_changed":
                for delay in (0.25, 0.55, 0.9, 1.4, 2.0, 2.7):
                    t = threading.Timer(delay, lambda d=delay: self._running and self._push_latest_to_outputs(f"item_changed_retry_{d}"))
                    t.daemon = True
                    t.start()

    def _is_relevant_message(self, data):
        text = json.dumps(data).lower()
        keywords = ["live", "slide", "display", "controller", "item", "current", "results"]
        return any(k in text for k in keywords)

    def _schedule_push_latest(self, reason="event"):
        delay = max(0.0, float(self.config.get("debounce_ms", DEFAULT_DEBOUNCE_MS)) / 1000.0)

        def run():
            try:
                if self._running:
                    self._push_latest_to_outputs(reason=reason)
            finally:
                with self._debounce_lock:
                    self._debounce_timer = None

        with self._debounce_lock:
            if self._debounce_timer:
                try:
                    self._debounce_timer.cancel()
                except Exception:
                    pass
            self._debounce_timer = threading.Timer(delay, run)
            self._debounce_timer.daemon = True
            self._debounce_timer.start()

    def _push_latest_to_outputs(self, reason="event"):
        is_item_retry = str(reason).startswith("item_changed")
        force_refresh = bool(getattr(self, "_force_refresh_next", False)) or is_item_retry
        self._force_refresh_next = False

        text = self._get_current_slide_fast(force_refresh=force_refresh)

        if text == self._last_fetch_text:
            self.log(f"Fetched text unchanged ({reason}).")
        self._last_fetch_text = text

        # After changing the LIVE service item, OpenLP can keep returning
        # the previous live item for a moment. If the fetched text is still
        # the same as the last sent text, keep waiting during the retry window.
        if is_item_retry and text == self._last_sent_text and time.time() < self._pending_item_change_until:
            self.log("Item changed, but OpenLP HTTP still returned the previous text; waiting for the new live text...")
            return

        if text == self._last_sent_text and not force_refresh:
            self.log("Outputs already have this text; skipped update.")
            return

        self._pending_item_change_until = 0.0
        self._pending_item_change_target = None
        self._send_text_to_outputs(text)

    def _get_current_slide_fast(self, force_refresh=False):
        item_id = self._last_ws_item
        slide_no = self._last_ws_slide

        if (not force_refresh and item_id and self._cached_item_id == item_id
                and self._cached_slides and slide_no is not None):
            text = self._text_from_cached_slide_number(slide_no)
            if text is not None:
                self.log(f"Using cached slide text for item {item_id}, slide {slide_no}.")
                return text

        return self._refresh_live_item_cache_and_resolve_text(item_id, slide_no)

    def _refresh_live_item_cache_and_resolve_text(self, item_id=None, slide_no=None):
        """
        Fetch OpenLP's current LIVE item and resolve the selected slide text.

        OpenLP's WebSocket can announce an item before the HTTP endpoint is
        ready. The retry logic handles that. This function always reads the
        HTTP endpoint fresh and trusts the slide marked selected first, because
        that is what the Live controller is actually showing.
        """
        try:
            url = f"http://{self.config['openlp_ip']}:{self.config['openlp_http_port']}/api/v2/controller/live-items"
            res = self._session.get(
                url,
                params={"_": str(time.time())},
                headers={"Cache-Control": "no-cache", "Pragma": "no-cache"},
                timeout=DEFAULT_HTTP_TIMEOUT,
            )
            res.raise_for_status()
            data = res.json()
            return self._cache_and_resolve_live_item(data, item_id=item_id, slide_no=slide_no)
        except Exception as e:
            self.log(f"Slide fetch error: {e}")
            return ""

    def _cache_and_resolve_live_item(self, data, item_id=None, slide_no=None):
        slides = data.get("slides", []) or []
        live_item_id = data.get("id") or item_id or ""
        self._cached_item_id = live_item_id
        self._cached_slides = slides

        title = self._extract_item_title(data)
        footer = self._extract_footer(data)
        author = self._extract_author(footer)
        copyright_text = self._extract_copyright(footer)
        selected_text = ""

        for slide in slides:
            if slide.get("selected"):
                self.log(f"Refreshed cache for item {live_item_id}; used LIVE selected slide.")
                selected_text = self._normalize_text(slide.get("text") or "")
                break

        if not selected_text and slide_no is not None:
            text = self._text_from_cached_slide_number(slide_no)
            if text is not None:
                self.log(f"Refreshed cache for item {live_item_id}; no selected flag, resolved slide {slide_no} directly.")
                selected_text = text

        if not selected_text and slides:
            self.log(f"Refreshed cache for item {live_item_id}; used first slide fallback.")
            selected_text = self._normalize_text(slides[0].get("text") or "")

        self._current_meta = {
            "lyrics": selected_text,
            "title": title,
            "footer": footer,
            "author": author,
            "copyright": copyright_text,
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
        lines = []
        for line in footer.split("\n"):
            low = line.lower()
            if "copyright" in low or "©" in line or "ccli" in low:
                lines.append(line)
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

    def _normalize_text(self, text):
        value = text or ""
        if self.config.get("strip_html", True):
            value = re.sub(r"<br\s*/?>", "\n", value, flags=re.IGNORECASE)
            value = re.sub(r"<[^>]+>", "", value)
        value = value.replace("\r\n", "\n").replace("\r", "\n")
        if self.config.get("normalize_whitespace", True):
            lines = [re.sub(r"[ \t]+", " ", line).strip() for line in value.split("\n")]
            value = "\n".join(lines).strip()
        return value

    def _send_text_to_outputs(self, text):
        vmix_ok = self._update_vmix_title(text)
        obs_ok = self._update_obs_text(text)

        if vmix_ok or obs_ok:
            self._last_sent_text = text
            self._on_preview(text)
            if vmix_ok:
                self.log("vMix title updated.")
            if obs_ok:
                self.log("OBS text updated.")
        else:
            self.log("No output was updated.")

    def _update_vmix_title(self, text):
        if not self.config.get("vmix_enabled", True):
            return False

        vmix_server = (self.config.get("vmix_server") or "").strip()
        if not vmix_server:
            return False

        vmix_inputs = self.config.get("vmix_inputs", [])
        if isinstance(vmix_inputs, dict):
            items = [(k, v, 'lyrics') for k, v in vmix_inputs.items()]
        else:
            items = [(it.get('input', ''), it.get('field', ''), it.get('kind', 'lyrics')) for it in vmix_inputs]

        sent_any = False
        for input_name, field, kind in items:
            if not input_name or not field:
                continue
            try:
                self._session.get(
                    vmix_server,
                    params={
                        "Function": "SetText",
                        "Input": input_name,
                        "SelectedName": field,
                        "Value": self._payload_for_kind(kind, text)
                    },
                    timeout=DEFAULT_HTTP_TIMEOUT
                )
                sent_any = True
                self._on_health('vMix', True, 'Updated')
            except Exception as e:
                self._on_health('vMix', False, str(e))
                self.log(f"vMix update error for {input_name}/{field}: {e}")
        return sent_any

    def _update_obs_text(self, text):
        if not self.config.get("obs_enabled", False):
            return False

        if not OBS_WS_AVAILABLE:
            self.log("OBS support package missing. Install: pip install obs-websocket-py")
            return False

        obs_host = (self.config.get("obs_host") or "127.0.0.1").strip()
        obs_port = int(str(self.config.get("obs_port") or DEFAULT_OBS_PORT).strip())
        obs_password = self.config.get("obs_password") or ""
        obs_sources = self.config.get("obs_sources", [])

        if not obs_sources:
            fallback_name = (self.config.get("obs_source_name") or "Lyrics").strip()
            obs_sources = [{'source': fallback_name, 'kind': 'lyrics'}]

        ws = None
        sent_any = False
        try:
            ws = obsws(obs_host, obs_port, obs_password, timeout=DEFAULT_HTTP_TIMEOUT)
            ws.connect()
            for item in obs_sources:
                source_name = (item.get("source") or "").strip()
                if not source_name:
                    continue
                try:
                    ws.call(
                        obs_requests.SetInputSettings(
                            inputName=source_name,
                            inputSettings={'text': self._payload_for_kind(item.get('kind', 'lyrics'), text)},
                            overlay=True,
                        )
                    )
                    sent_any = True
                    self._on_health('OBS', True, 'Updated')
                except Exception as e:
                    self._on_health('OBS', False, str(e))
                    self.log(f"OBS update error for {source_name}: {e}")
            return sent_any
        except Exception as e:
            self._on_health('OBS', False, str(e))
            self.log(f"OBS connection error: {e}")
            return False
        finally:
            try:
                if ws:
                    ws.disconnect()
            except Exception:
                pass


class ModernButton(tk.Button):
    def __init__(self, parent, theme, text, command=None, kind="normal", width=14):
        bg = theme.primary
        active = theme.primary_active
        fg = theme.fg
        if kind == "danger":
            bg = theme.danger
            active = theme.danger_active
        super().__init__(
            parent,
            text=text,
            command=command,
            relief="flat",
            bd=1,
            bg=bg,
            fg=fg,
            activebackground=active,
            activeforeground=fg,
            highlightthickness=1,
            highlightbackground=theme.border,
            padx=10,
            pady=6,
            width=width,
            cursor="hand2",
            font=("Segoe UI", 10)
        )


class ConnectionCard(tk.LabelFrame):
    def __init__(self, parent, theme, index, preset=None,
                 on_remove=None, on_move_up=None, on_move_down=None,
                 on_start_one=None, on_stop_one=None, on_log=None,
                 on_changed=None):
        super().__init__(parent, text=f"Connection {index}", bg=theme.card, fg=theme.fg,
                         font=("Segoe UI", 11, "bold"), bd=1, relief="groove", padx=10, pady=8)
        self.theme = theme
        self.on_remove = on_remove
        self.on_move_up = on_move_up
        self.on_move_down = on_move_down
        self.on_start_one = on_start_one
        self.on_stop_one = on_stop_one
        self.on_log = on_log or (lambda s: None)
        self.on_changed = on_changed or (lambda: None)

        preset = preset or {}

        self.columnconfigure(0, weight=1)
        self.columnconfigure(1, weight=1)

        # ── Row 0: status + top checkboxes ──────────────────────────────
        self.status_lbl = tk.Label(self, text="Status: Idle", bg=self.theme.card, fg=self.theme.muted,
                                   font=("Segoe UI", 10, "bold"))
        self.status_lbl.grid(row=0, column=1, sticky="e", padx=6, pady=(0, 6))

        self.health_frame = tk.Frame(self, bg=self.theme.card)
        self.health_frame.grid(row=0, column=1, sticky="w", padx=6, pady=(0, 6))
        self.health_labels = {}
        for name in ("OpenLP", "vMix", "OBS"):
            lbl = tk.Label(self.health_frame, text=f"● {name}", bg=self.theme.card, fg=self.theme.muted, font=("Segoe UI", 9, "bold"))
            lbl.pack(side="left", padx=(0, 8))
            self.health_labels[name] = lbl

        self.enabled_var = tk.BooleanVar(value=preset.get("enabled", True))
        self.vmix_enabled_var = tk.BooleanVar(value=preset.get("vmix_enabled", True))
        self.obs_enabled_var = tk.BooleanVar(value=preset.get("obs_enabled", False))
        self.normalize_var = tk.BooleanVar(value=preset.get("normalize_whitespace", True))
        self.strip_html_var = tk.BooleanVar(value=preset.get("strip_html", True))
        self.clear_blank_var = tk.BooleanVar(value=preset.get("clear_on_blank", True))

        top_flags = tk.Frame(self, bg=self.theme.card)
        top_flags.grid(row=0, column=0, sticky="w", pady=(0, 6))
        self._add_check(top_flags, "Enabled", self.enabled_var).pack(side="left")
        self._add_check(top_flags, "Send to vMix", self.vmix_enabled_var,
                        command=self._on_vmix_toggle).pack(side="left", padx=(10, 0))
        self._add_check(top_flags, "Send to OBS", self.obs_enabled_var,
                        command=self._on_obs_toggle).pack(side="left", padx=(10, 0))

        # ── Row 1: OpenLP fields (left) + output connection fields (right) ──
        left = tk.Frame(self, bg=self.theme.card)
        left.grid(row=1, column=0, sticky="nsew", padx=(0, 8), pady=4)
        right = tk.Frame(self, bg=self.theme.card)
        right.grid(row=1, column=1, sticky="nsew", padx=(8, 0), pady=4)

        self.openlp_ip = self._add_entry(left, "OpenLP IP / Host", preset.get("openlp_ip", "127.0.0.1"))
        self.openlp_http_port = self._add_entry(left, "OpenLP HTTP Port", str(preset.get("openlp_http_port", "4316")))
        self.openlp_ws_port = self._add_entry(left, "OpenLP WebSocket Port", str(preset.get("openlp_ws_port", "4317")))
        self.debounce_ms = self._add_entry(left, "Debounce (ms)", str(preset.get("debounce_ms", DEFAULT_DEBOUNCE_MS)))
        self.cooldown_ms = self._add_entry(left, "Event cooldown (ms)", str(preset.get("event_cooldown_ms", DEFAULT_EVENT_COOLDOWN_MS)))

        # vMix connection fields — shown/hidden with checkbox
        self.vmix_conn_frame = tk.Frame(right, bg=self.theme.card)
        self.vmix_server = self._add_entry(self.vmix_conn_frame, "vMix API URL",
                                           preset.get("vmix_server", "http://localhost:8088/api"))

        # OBS connection fields — shown/hidden with checkbox
        self.obs_conn_frame = tk.Frame(right, bg=self.theme.card)
        self.obs_host = self._add_entry(self.obs_conn_frame, "OBS IP / Host", preset.get("obs_host", "127.0.0.1"))
        self.obs_port = self._add_entry(self.obs_conn_frame, "OBS WebSocket Port",
                                        str(preset.get("obs_port", DEFAULT_OBS_PORT)))
        self.obs_password = self._add_entry(self.obs_conn_frame, "OBS Password",
                                            preset.get("obs_password", ""), show="*")

        # ── Row 2: behaviour options ─────────────────────────────────────
        row_opts = tk.Frame(self, bg=self.theme.card)
        row_opts.grid(row=2, column=0, columnspan=2, sticky="ew", pady=4)
        self._add_check(row_opts, "Normalize whitespace", self.normalize_var).pack(side="left")
        self._add_check(row_opts, "Strip HTML", self.strip_html_var).pack(side="left", padx=(10, 0))
        self._add_check(row_opts, "Clear on blank", self.clear_blank_var).pack(side="left", padx=(10, 0))

        # ── Row 3: vMix inputs panel (shown/hidden) ──────────────────────
        self.vmix_wrap = tk.LabelFrame(self, text="vMix Inputs (Input Name → Title Field)",
                                       bg=self.theme.card2, fg=self.theme.fg,
                                       font=("Segoe UI", 10, "bold"), bd=1, relief="groove", padx=8, pady=8)

        self.vmix_frame = tk.Frame(self.vmix_wrap, bg=self.theme.card2)
        self.vmix_frame.pack(fill="x")
        self._vmix_rows = []

        def add_vmix_row(p=None):
            row = tk.Frame(self.vmix_frame, bg=self.theme.card2)
            row.pack(fill="x", pady=3)
            e_input = self._entry_widget(row)
            e_input.pack(side="left", expand=True, fill="x")
            e_input.insert(0, (p or {}).get("input", "Input Name"))
            e_field = self._entry_widget(row)
            e_field.pack(side="left", expand=True, fill="x", padx=6)
            e_field.insert(0, (p or {}).get("field", "Message.Text"))
            e_kind = self._entry_widget(row)
            e_kind.pack(side="left", fill="x", padx=(0, 6))
            e_kind.insert(0, (p or {}).get("kind", "lyrics"))
            self._bind_change_entry(e_input)
            self._bind_change_entry(e_field)
            self._bind_change_entry(e_kind)
            self._vmix_rows.append((row, e_input, e_field, e_kind))
            ModernButton(row, self.theme, "x", width=3,
                         command=lambda: self._remove_vmix_row(row, e_input, e_field),
                         kind="danger").pack(side="right")

        preset_inputs = preset.get("vmix_inputs", [])
        if isinstance(preset_inputs, dict):
            for k, v in preset_inputs.items():
                add_vmix_row({"input": k, "field": v})
        elif isinstance(preset_inputs, list) and preset_inputs:
            for it in preset_inputs:
                add_vmix_row(it)
        else:
            add_vmix_row()

        ModernButton(self.vmix_wrap, self.theme, "+ Add Input",
                     command=lambda: add_vmix_row(), width=12).pack(anchor="w", pady=(6, 0))

        # ── Row 4: OBS sources panel (shown/hidden) ──────────────────────
        self.obs_wrap = tk.LabelFrame(self, text="OBS Sources to update",
                                      bg=self.theme.card2, fg=self.theme.fg,
                                      font=("Segoe UI", 10, "bold"), bd=1, relief="groove", padx=8, pady=8)

        self.obs_frame = tk.Frame(self.obs_wrap, bg=self.theme.card2)
        self.obs_frame.pack(fill="x")
        self._obs_rows = []

        def add_obs_row(p=None):
            row = tk.Frame(self.obs_frame, bg=self.theme.card2)
            row.pack(fill="x", pady=3)
            e_source = self._entry_widget(row)
            e_source.pack(side="left", expand=True, fill="x")
            e_source.insert(0, (p or {}).get("source", "Lyrics"))
            e_kind = self._entry_widget(row)
            e_kind.pack(side="left", fill="x", padx=(6, 6))
            e_kind.insert(0, (p or {}).get("kind", "lyrics"))
            self._bind_change_entry(e_source)
            self._bind_change_entry(e_kind)
            self._obs_rows.append((row, e_source, e_kind))
            ModernButton(row, self.theme, "x", width=3,
                         command=lambda: self._remove_obs_row(row, e_source),
                         kind="danger").pack(side="right")

        preset_obs_sources = preset.get("obs_sources", [])
        if isinstance(preset_obs_sources, list) and preset_obs_sources:
            for it in preset_obs_sources:
                add_obs_row(it)
        else:
            add_obs_row({"source": preset.get("obs_source_name", "Lyrics")})

        ModernButton(self.obs_wrap, self.theme, "+ Add Source",
                     command=lambda: add_obs_row(), width=12).pack(anchor="w", pady=(6, 0))

        # ── Row 5: current item + preview ───────────────────────────────
        self.current_item_lbl = tk.Label(self, text="Current item: —", bg=self.theme.card, fg=self.theme.fg,
                                         anchor="w", font=("Segoe UI", 10, "bold"))
        self.current_item_lbl.grid(row=5, column=0, columnspan=2, sticky="ew", pady=(4, 0))

        preview_wrap = tk.LabelFrame(self, text="Last sent text preview", bg=self.theme.card2, fg=self.theme.fg,
                                     font=("Segoe UI", 10, "bold"), bd=1, relief="groove", padx=8, pady=8)
        preview_wrap.grid(row=6, column=0, columnspan=2, sticky="ew", pady=(4, 6))
        self.preview = tk.Text(preview_wrap, height=5, wrap="word", relief="sunken", bd=1,
                               bg=self.theme.preview, fg=self.theme.fg, insertbackground=self.theme.fg,
                               padx=8, pady=8)
        self.preview.pack(fill="both", expand=True)

        # ── Row 6: action buttons ────────────────────────────────────────
        btns = tk.Frame(self, bg=self.theme.card)
        btns.grid(row=7, column=0, columnspan=2, sticky="ew", pady=(4, 2))

        self._test_openlp_btn = ModernButton(btns, self.theme, "Test OpenLP",
                                             command=self._test_openlp, width=10)
        self._test_openlp_btn.pack(side="left")

        self._test_vmix_btn = ModernButton(btns, self.theme, "Test vMix",
                                           command=self._test_vmix, width=10)
        # packed conditionally by _apply_vmix_visibility

        self._test_obs_btn = ModernButton(btns, self.theme, "Test OBS",
                                          command=self._test_obs, width=10)
        # packed conditionally by _apply_obs_visibility

        ModernButton(btns, self.theme, "▲ Move Up",
                     command=lambda: self.on_move_up and self.on_move_up(self), width=10).pack(side="left", padx=(10, 5))
        ModernButton(btns, self.theme, "▼ Move Down",
                     command=lambda: self.on_move_down and self.on_move_down(self), width=10).pack(side="left", padx=5)
        ModernButton(btns, self.theme, "Start",
                     command=lambda: self.on_start_one and self.on_start_one(self), width=8).pack(side="right")
        ModernButton(btns, self.theme, "Stop",
                     command=lambda: self.on_stop_one and self.on_stop_one(self), width=8).pack(side="right", padx=5)
        ModernButton(btns, self.theme, "Delete", command=self._delete_self,
                     kind="danger", width=8).pack(side="right", padx=(5, 0))

        # Apply initial visibility based on saved checkbox states
        self._apply_vmix_visibility()
        self._apply_obs_visibility()

    # ------------------------------------------------------------------ #
    # Visibility helpers
    # ------------------------------------------------------------------ #

    def _apply_vmix_visibility(self):
        if self.vmix_enabled_var.get():
            self.vmix_conn_frame.pack(fill="x")
            self.vmix_wrap.grid(row=3, column=0, columnspan=2, sticky="ew", pady=(8, 6))
            self._test_vmix_btn.pack(side="left", padx=(5, 0), after=self._test_openlp_btn)
        else:
            self.vmix_conn_frame.pack_forget()
            self.vmix_wrap.grid_remove()
            self._test_vmix_btn.pack_forget()

    def _apply_obs_visibility(self):
        if self.obs_enabled_var.get():
            self.obs_conn_frame.pack(fill="x")
            self.obs_wrap.grid(row=4, column=0, columnspan=2, sticky="ew", pady=(4, 6))
            self._test_obs_btn.pack(side="left", padx=(5, 0), after=self._test_vmix_btn)
        else:
            self.obs_conn_frame.pack_forget()
            self.obs_wrap.grid_remove()
            self._test_obs_btn.pack_forget()

    def _on_vmix_toggle(self):
        self._apply_vmix_visibility()
        self.on_changed()

    def _on_obs_toggle(self):
        self._apply_obs_visibility()
        self.on_changed()

    # ------------------------------------------------------------------ #

    def _add_check(self, parent, text, variable, command=None):
        return tk.Checkbutton(
            parent,
            text=text,
            variable=variable,
            bg=self.theme.card,
            fg=self.theme.fg,
            selectcolor=self.theme.input,
            activebackground=self.theme.card,
            activeforeground=self.theme.fg,
            font=("Segoe UI", 10),
            command=command or self.on_changed,
        )

    def _entry_widget(self, parent, show=None):
        return tk.Entry(parent, relief="sunken", bd=1, show=show,
                        bg=self.theme.input, fg=self.theme.fg,
                        insertbackground=self.theme.fg,
                        font=("Segoe UI", 10))

    def _bind_change_entry(self, entry):
        entry.bind("<KeyRelease>", lambda e: self.on_changed())
        entry.bind("<FocusOut>", lambda e: self.on_changed())

    def _add_entry(self, parent, label, default, show=None):
        row = tk.Frame(parent, bg=self.theme.card)
        row.pack(fill="x", pady=4)
        tk.Label(row, text=label, width=20, anchor="w", bg=self.theme.card, fg=self.theme.fg,
                 font=("Segoe UI", 10)).pack(side="left")
        e = self._entry_widget(row, show=show)
        e.insert(0, str(default))
        e.pack(side="right", fill="x", expand=True)
        self._bind_change_entry(e)
        return e

    def _remove_vmix_row(self, row, e1, e2):
        try:
            self._vmix_rows.remove(next(t for t in self._vmix_rows if t[0] is row))
        except ValueError:
            pass
        row.destroy()
        self.on_changed()

    def _remove_obs_row(self, row, e1):
        try:
            self._obs_rows.remove(next(t for t in self._obs_rows if t[0] is row))
        except ValueError:
            pass
        row.destroy()
        self.on_changed()

    def set_index_title(self, idx):
        self.configure(text=f"Connection {idx}")

    def set_status(self, text, color=None):
        self.status_lbl.configure(text=f"Status: {text}")
        if color:
            self.status_lbl.configure(fg=color)
        elif "Error" in text or "WS error" in text:
            self.status_lbl.configure(fg="red")
        elif text in ("Running", "Subscribed", "Connecting…", "Reconnecting", "Starting…"):
            self.status_lbl.configure(fg=self.theme.success)
        elif text in ("Stopped", "Idle", "Disabled"):
            self.status_lbl.configure(fg=self.theme.muted)
        elif "Stopping" in text:
            self.status_lbl.configure(fg=self.theme.warning)
        else:
            self.status_lbl.configure(fg=self.theme.fg)

    def set_preview(self, text):
        self.preview.delete("1.0", "end")
        self.preview.insert("1.0", text)

    def set_current_item(self, title):
        self.current_item_lbl.configure(text=f"Current item: {title or '—'}")

    def set_health(self, target, ok, msg=""):
        lbl = self.health_labels.get(target)
        if not lbl:
            return
        lbl.configure(fg=(self.theme.success if ok else "red"))

    def get_config(self):
        vmix_inputs = []
        for row_tuple in self._vmix_rows:
            if len(row_tuple) == 4:
                _, i, f, k = row_tuple
                kind = k.get().strip() or "lyrics"
            else:
                _, i, f = row_tuple
                kind = "lyrics"
            iv = i.get().strip()
            fv = f.get().strip()
            if iv and fv:
                vmix_inputs.append({'input': iv, 'field': fv, 'kind': kind})

        obs_sources = []
        for row_tuple in self._obs_rows:
            if len(row_tuple) == 3:
                _, s, k = row_tuple
                kind = k.get().strip() or "lyrics"
            else:
                _, s = row_tuple
                kind = "lyrics"
            sv = s.get().strip()
            if sv:
                obs_sources.append({'source': sv, 'kind': kind})

        fallback_obs_name = obs_sources[0]["source"] if obs_sources else "Lyrics"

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
            "obs_source_name": fallback_obs_name,
            "obs_sources": obs_sources,
            "debounce_ms": int(self.debounce_ms.get().strip() or DEFAULT_DEBOUNCE_MS),
            "event_cooldown_ms": int(self.cooldown_ms.get().strip() or DEFAULT_EVENT_COOLDOWN_MS),
            "normalize_whitespace": bool(self.normalize_var.get()),
            "strip_html": bool(self.strip_html_var.get()),
            "clear_on_blank": bool(self.clear_blank_var.get()),
        }

    def _test_openlp(self):
        try:
            url = f"http://{self.openlp_ip.get().strip()}:{self.openlp_http_port.get().strip()}/api/v2/controller/live-items"
            r = requests.get(url, timeout=3)
            r.raise_for_status()
            data = r.json()
            slides = data.get("slides", [])
            sel = next((s for s in slides if s.get("selected")), None)
            msg = (
                f"OK ✅\n"
                f"Slides: {len(slides)}\n"
                f"Selected text:\n"
                f"{(sel or {}).get('text', '')[:300]}"
            )
            messagebox.showinfo("OpenLP Test", msg)
        except Exception as e:
            messagebox.showerror("OpenLP Test", f"Failed ❌\n{e}")

    def _test_vmix(self):
        try:
            conf = self.get_config()
            if not conf.get("vmix_enabled", True):
                messagebox.showinfo("vMix Test", "vMix is disabled on this card.")
                return
            for it in conf["vmix_inputs"]:
                requests.get(
                    conf["vmix_server"],
                    params={"Function": "SetText", "Input": it["input"],
                            "SelectedName": it["field"], "Value": "[TEST]"},
                    timeout=3
                )
            messagebox.showinfo("vMix Test", "OK ✅\nSetText requests sent.")
        except Exception as e:
            messagebox.showerror("vMix Test", f"Failed ❌\n{e}")

    def _test_obs(self):
        try:
            conf = self.get_config()
            if not conf.get("obs_enabled", False):
                messagebox.showinfo("OBS Test", "OBS is disabled on this card.")
                return
            if not OBS_WS_AVAILABLE:
                raise RuntimeError("obs-websocket-py is not installed.")
            ws = obsws(
                conf["obs_host"] or "127.0.0.1",
                int(conf["obs_port"] or DEFAULT_OBS_PORT),
                conf["obs_password"] or "",
                timeout=3,
            )
            ws.connect()
            count = 0
            for item in conf.get("obs_sources", []):
                source_name = item.get("source", "").strip()
                if not source_name:
                    continue
                ws.call(obs_requests.SetInputSettings(
                    inputName=source_name,
                    inputSettings={"text": "[TEST]"},
                    overlay=True,
                ))
                count += 1
            ws.disconnect()
            messagebox.showinfo("OBS Test", f"OK ✅\nOBS text update sent to {count} source(s).")
        except Exception as e:
            messagebox.showerror("OBS Test", f"Failed ❌\n{e}")

    def _delete_self(self):
        if messagebox.askyesno("Delete connection", "Delete this connection?") and self.on_remove:
            self.on_remove(self)


class HelpWindow(tk.Toplevel):
    def __init__(self, parent, theme):
        super().__init__(parent)
        self.title("LyriSync Help")
        self.geometry("920x700")
        self.configure(bg=theme.bg)

        wrap = tk.Frame(self, bg=theme.card, bd=1, relief="groove")
        wrap.pack(fill="both", expand=True, padx=16, pady=16)

        tk.Label(wrap, text="How to connect OpenLP, vMix and OBS", bg=theme.card, fg=theme.fg,
                 font=("Segoe UI", 16, "bold")).pack(anchor="w", padx=16, pady=(16, 8))

        text = tk.Text(wrap, wrap="word", relief="sunken", bd=1,
                       bg=theme.preview, fg=theme.fg, insertbackground=theme.fg,
                       font=("Segoe UI", 10), padx=14, pady=14)
        text.pack(fill="both", expand=True, padx=16, pady=(0, 16))

        help_text = f"""LyriSync {APP_VERSION}

1. OpenLP
- OpenLP usually uses HTTP port 4316 and WebSocket port 4317.
- If LyriSync runs on the same PC as OpenLP, use 127.0.0.1.
- If OpenLP runs on another PC, use that PC's local IP address.
- On Windows, open Command Prompt and type: ipconfig
- Look for IPv4 Address. Example: 192.168.1.50

2. vMix
- vMix API is usually on: http://YOUR-IP:8088/api
- In LyriSync, enter the full vMix API URL.
- Add one or more vMix targets in the card under vMix Inputs.
- Input Name must match the actual vMix input title object target.
- Title Field is often Message.Text

3. OBS
- OBS 28 and newer has WebSocket built in.
- In OBS, go to: Tools -> WebSocket Server Settings
- Enable the WebSocket server.
- Default port is usually 4455.
- Set or note the password.
- Create one or more Text sources in OBS, for example: Lyrics, LowerThirdLyrics
- In LyriSync, add each OBS source you want to update in the OBS Sources list.

4. Same computer vs different computer
- Same computer: use 127.0.0.1 or localhost.
- Different computers on the same network: use the target computer's local IP.
- Make sure Windows Firewall allows the ports/apps.

5. Fast workflow
- OpenLP emits WebSocket events.
- LyriSync listens, waits a tiny debounce delay, fetches the live slide, and pushes only when text changes.
- This keeps it fast and avoids unnecessary updates.

6. Test buttons
- Test OpenLP checks if the live-items endpoint responds.
- Test vMix sends [TEST] to the configured title fields.
- Test OBS sends [TEST] to all configured OBS text sources.

7. Packages
Required:
- websockets
- requests
Optional for OBS:
- obs-websocket-py

Install:
pip install websockets requests obs-websocket-py

8. EXE build example
pyinstaller --noconfirm --onefile --windowed your_file_name.py
"""
        text.insert("1.0", help_text)
        text.configure(state="disabled")


class App(tk.Tk):
    def __init__(self):
        super().__init__()
        self.theme = GreyTheme()
        self.title(APP_VERSION)
        self.geometry("1120x860")
        self.resizable(True, True)
        self.configure(bg=self.theme.bg)

        if os.path.exists(ICON_FILE):
            try:
                self.iconbitmap(ICON_FILE)
            except Exception as e:
                print("Icon load error:", e)

        self.connections_map = {}
        self.cards = []

        self._build_ui()
        self._load_config_into_ui()
        self.protocol("WM_DELETE_WINDOW", self._on_close)

    def _build_ui(self):
        menubar = tk.Menu(self)
        file_menu = tk.Menu(menubar, tearoff=0)
        file_menu.add_command(label="Import Config…", command=self._import_config)
        file_menu.add_command(label="Export Config…", command=self._export_config)
        file_menu.add_separator()
        file_menu.add_command(label="Exit", command=self._on_close)
        menubar.add_cascade(label="File", menu=file_menu)

        help_menu = tk.Menu(menubar, tearoff=0)
        help_menu.add_command(label="Connection Help", command=self._show_help)
        menubar.add_cascade(label="Help", menu=help_menu)
        self.config(menu=menubar)

        self.topbar = tk.Frame(self, bg=self.theme.bg)
        self.topbar.pack(fill="x", padx=10, pady=10)

        tk.Label(self.topbar, text=APP_VERSION, bg=self.theme.bg, fg=self.theme.fg,
                 font=("Segoe UI", 18, "bold")).pack(side="left")

        ModernButton(self.topbar, self.theme, "+ Add Connection", command=self._add_card, width=15).pack(side="left", padx=(12, 6))
        ModernButton(self.topbar, self.theme, "Save", command=self._save_config, width=8).pack(side="left", padx=6)
        self.start_btn = ModernButton(self.topbar, self.theme, "Start All", command=self._toggle_all, width=10)
        self.start_btn.pack(side="left", padx=6)
        ModernButton(self.topbar, self.theme, "Help", command=self._show_help, width=8).pack(side="left", padx=6)

        self.global_status = tk.Label(self.topbar, text="Status: Stopped", bg=self.theme.bg, fg="red",
                                      font=("Segoe UI", 10, "bold"))
        self.global_status.pack(side="right", padx=10)

        self.note = tk.Label(self, text="Fast mode: WebSocket-triggered, debounced fetch, update outputs only on text change.",
                             bg=self.theme.bg, fg=self.theme.muted, anchor="w", font=("Segoe UI", 10))
        self.note.pack(fill="x", padx=10, pady=(0, 6))

        outer = tk.Frame(self, bg=self.theme.bg)
        outer.pack(fill="both", expand=True, padx=10, pady=(0, 10))
        self.canvas = tk.Canvas(outer, bg=self.theme.bg, highlightthickness=0)
        vsb = ttk.Scrollbar(outer, orient="vertical", command=self.canvas.yview)
        self.scrollable = tk.Frame(self.canvas, bg=self.theme.bg)
        self.scrollable.bind("<Configure>", lambda e: self.canvas.configure(scrollregion=self.canvas.bbox("all")))
        self.canvas.create_window((0, 0), window=self.scrollable, anchor="nw")
        self.canvas.configure(yscrollcommand=vsb.set)
        self.canvas.pack(side="left", fill="both", expand=True)
        vsb.pack(side="right", fill="y")

        self.canvas.bind_all("<MouseWheel>", self._on_mousewheel)

    def _on_mousewheel(self, event):
        try:
            self.canvas.yview_scroll(int(-1 * (event.delta / 120)), "units")
        except Exception:
            pass

    def _add_card(self, preset=None):
        card = ConnectionCard(
            self.scrollable,
            self.theme,
            index=len(self.cards) + 1,
            preset=preset,
            on_remove=self._remove_card,
            on_move_up=self._move_card_up,
            on_move_down=self._move_card_down,
            on_start_one=self._start_one,
            on_stop_one=self._stop_one,
            on_changed=self._save_config_quiet,
        )
        card.pack(fill="x", pady=8)
        self.cards.append(card)

    def _remove_card(self, card):
        self._stop_one(card, silent=True)
        card.destroy()
        self.cards.remove(card)
        self._renumber_and_repack()
        self._save_config()

    def _move_card_up(self, card):
        idx = self.cards.index(card)
        if idx == 0:
            return
        self.cards[idx], self.cards[idx - 1] = self.cards[idx - 1], self.cards[idx]
        self._renumber_and_repack()
        self._save_config()

    def _move_card_down(self, card):
        idx = self.cards.index(card)
        if idx == len(self.cards) - 1:
            return
        self.cards[idx], self.cards[idx + 1] = self.cards[idx + 1], self.cards[idx]
        self._renumber_and_repack()
        self._save_config()

    def _renumber_and_repack(self):
        for c in self.cards:
            c.pack_forget()
        for i, c in enumerate(self.cards, start=1):
            c.set_index_title(i)
            c.pack(fill="x", pady=8)

    def _load_config(self):
        if os.path.exists(CONFIG_FILE):
            try:
                with open(CONFIG_FILE, "r", encoding="utf-8") as f:
                    data = json.load(f)
                    return data if isinstance(data, list) else []
            except Exception:
                return []
        return []

    def _save_config_quiet(self):
        try:
            conf_list = [c.get_config() for c in self.cards]
            with open(CONFIG_FILE, "w", encoding="utf-8") as f:
                json.dump(conf_list, f, indent=2)
        except Exception:
            pass

    def _save_config(self):
        try:
            conf_list = [c.get_config() for c in self.cards]
        except Exception as e:
            messagebox.showerror("Invalid configuration", str(e))
            return
        try:
            with open(CONFIG_FILE, "w", encoding="utf-8") as f:
                json.dump(conf_list, f, indent=2)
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
        path = filedialog.asksaveasfilename(
            defaultextension=".json",
            filetypes=[("JSON files", "*.json")],
            title="Export Config"
        )
        if not path:
            return
        try:
            with open(path, "w", encoding="utf-8") as f:
                json.dump(conf_list, f, indent=2)
            messagebox.showinfo("Export", "Configuration exported.")
        except Exception as e:
            messagebox.showerror("Export failed", str(e))

    def _import_config(self):
        path = filedialog.askopenfilename(
            defaultextension=".json",
            filetypes=[("JSON files", "*.json")],
            title="Import Config"
        )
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

        if self.connections_map:
            messagebox.showwarning("Running connections", "Some connections are running. They will continue, but the UI will be replaced.")
        if not messagebox.askyesno("Replace current config", "This will replace the current connections in the UI. Continue?"):
            return

        for c in list(self.cards):
            self._stop_one(c, silent=True)
            c.destroy()
        self.cards.clear()

        for preset in data:
            self._add_card(preset=preset)
        self._renumber_and_repack()

        try:
            with open(CONFIG_FILE, "w", encoding="utf-8") as f:
                json.dump(data, f, indent=2)
        except Exception:
            pass

        messagebox.showinfo("Import", "Configuration imported into UI.")

    def _toggle_all(self):
        if not self.connections_map:
            started_any = False
            for card in self.cards:
                try:
                    conf = card.get_config()
                except Exception as e:
                    messagebox.showerror("Invalid configuration", str(e))
                    return
                if conf.get("enabled", True):
                    self._start_one(card, use_conf=conf, silent=True)
                    started_any = True
                else:
                    card.set_status("Disabled")
            if started_any:
                self.global_status.configure(text="Status: Running", fg=self.theme.success)
                self.start_btn.configure(text="Stop All")
            else:
                self.global_status.configure(text="Status: Nothing to run", fg=self.theme.warning)
        else:
            self.global_status.configure(text="Status: Stopping…", fg=self.theme.warning)
            for card, conn in list(self.connections_map.items()):
                try:
                    conn.stop()
                except Exception:
                    pass
                card.set_status("Stopped")
                self.connections_map.pop(card, None)
            self.global_status.configure(text="Status: Stopped", fg="red")
            self.start_btn.configure(text="Start All")

    def _start_one(self, card, use_conf=None, silent=False):
        if card in self.connections_map:
            if not silent:
                messagebox.showinfo("Already running", "This connection is already running.")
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
                messagebox.showinfo("Disabled", "Enable this connection to start it.")
            return

        def status_cb(msg, c=card):
            self.after(0, c.set_status, msg)

        def log_cb(msg, c=card):
            print(msg)

        def preview_cb(text, c=card):
            self.after(0, c.set_preview, text)

        def health_cb(target, ok, msg="", c=card):
            self.after(0, c.set_health, target, ok, msg)

        def item_title_cb(title, c=card):
            self.after(0, c.set_current_item, title)

        conn = OpenLPConnection(conf, on_status=status_cb, on_log=log_cb, on_preview=preview_cb, on_health=health_cb, on_item_title=item_title_cb)
        self.connections_map[card] = conn
        card.set_status("Starting…")
        conn.start()

        self.global_status.configure(text="Status: Running", fg=self.theme.success)
        self.start_btn.configure(text="Stop All")

    def _stop_one(self, card, silent=False):
        conn = self.connections_map.get(card)
        if not conn:
            if not silent:
                messagebox.showinfo("Not running", "This connection is not running.")
            return
        try:
            conn.stop()
        except Exception:
            pass
        card.set_status("Stopped")
        self.connections_map.pop(card, None)

        if not self.connections_map:
            self.global_status.configure(text="Status: Stopped", fg="red")
            self.start_btn.configure(text="Start All")

    def _show_help(self):
        HelpWindow(self, self.theme)

    def _on_close(self):
        try:
            for conn in list(self.connections_map.values()):
                try:
                    conn.stop()
                except Exception:
                    pass
            self.connections_map.clear()
            try:
                conf_list = [c.get_config() for c in self.cards]
                with open(CONFIG_FILE, "w", encoding="utf-8") as f:
                    json.dump(conf_list, f, indent=2)
            except Exception:
                pass
        finally:
            self.destroy()
            sys.exit(0)


if __name__ == "__main__":
    app = App()
    app.mainloop()