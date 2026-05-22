#!/usr/bin/env python3
"""
LANStream Server v2.0.0 — Windows Screen Capture & Streaming Server
=====================================================================
Pipeline:
    dxcam (DirectX 11, GPU-backed, ~0 CPU)
      ↓  raw BGRA frames piped via stdin
    ffmpeg subprocess  (NVENC H.264 / HEVC hardware encoder)
      ↓  RTP over UDP
    LAN → Linux client(s)

Key improvements over v1:
  • Replaces cv2 JPEG encode  → ffmpeg NVENC H.264/HEVC (hardware)
  • Replaces raw UDP chunking → RTP stream (proper packetisation)
  • One ffmpeg process per client, spawned on register
  • dxcam video_mode=True for true 60 FPS with no duplicate frames
  • Bitrate, codec, preset all configurable at runtime
  • Same TCP control / multicast discovery protocol as v1 (clients compatible)

Requirements (Windows):
    pip install dxcam numpy
    ffmpeg.exe in PATH with NVENC support (NVIDIA GPU required for NVENC;
    falls back to libx264 software encode automatically)
    Python 3.10+
"""

import asyncio
import hashlib
import hmac
import json
import logging
import os
import platform
import secrets
import shutil
import socket
import struct
import subprocess
import sys
import threading
import time
import zlib
from collections import deque
from dataclasses import dataclass, field
from typing import Dict, List, Optional, Tuple

# ── Windows-specific ──────────────────────────────────────────────────────────
if platform.system() == "Windows":
    import tkinter as tk
    from tkinter import ttk, messagebox
else:
    import tkinter as tk
    from tkinter import ttk, messagebox

try:
    import dxcam
    DXCAM_AVAILABLE = True
except ImportError:
    DXCAM_AVAILABLE = False

try:
    import numpy as np
    NUMPY_AVAILABLE = True
except ImportError:
    NUMPY_AVAILABLE = False

# ─── Constants ────────────────────────────────────────────────────────────────

VERSION           = "2.0.0"
DEFAULT_PORT      = 9876
DISCOVERY_PORT    = 9877
DISCOVERY_MCAST   = "239.255.42.99"

# RTP base port for video streams.
# Each client gets its own port: RTP_BASE + client_index * 2
RTP_BASE_PORT     = 5004

# ffmpeg codec priority (first available wins)
NVENC_CODECS      = ["h264_nvenc", "hevc_nvenc"]
SW_CODEC_FALLBACK = "libx264"

# ─── Logging ──────────────────────────────────────────────────────────────────

def _make_logger() -> logging.Logger:
    fmt = logging.Formatter("%(asctime)s [%(levelname)s] %(name)s: %(message)s")
    sh  = logging.StreamHandler(sys.stdout)
    sh.setFormatter(fmt)
    fh  = logging.FileHandler("lanstream_server.log", encoding="utf-8")
    fh.setFormatter(fmt)
    logger = logging.getLogger("lanstream.server")
    logger.setLevel(logging.INFO)
    logger.addHandler(sh)
    logger.addHandler(fh)
    return logger

log = _make_logger()


# ─── Data Classes ─────────────────────────────────────────────────────────────

@dataclass
class StreamConfig:
    monitor_index: int   = 0
    target_fps:    int   = 60
    bitrate:       str   = "8000k"   # e.g. "4000k", "8000k", "16000k"
    codec:         str   = "auto"    # "auto", "h264_nvenc", "hevc_nvenc", "libx264"
    preset:        str   = "p4"      # NVENC: p1(fast)…p7(quality); libx264: "ultrafast"
    gop_size:      int   = 60        # keyframe every N frames (= 1 s @ 60 fps)
    password_hash: Optional[bytes] = None
    bind_ip:       str   = "0.0.0.0"
    port:          int   = DEFAULT_PORT

@dataclass
class StreamStats:
    frames_sent:       int   = 0
    bytes_sent:        int   = 0
    fps_actual:        float = 0.0
    connected_clients: int   = 0
    capture_time_ms:   float = 0.0
    encode_fps:        float = 0.0
    fps_history:       deque = field(default_factory=lambda: deque(maxlen=60))


# ─── ffmpeg probe ─────────────────────────────────────────────────────────────

def _probe_best_codec(preferred: str) -> str:
    """Return the best available video encoder."""
    if preferred != "auto":
        return preferred

    ff = shutil.which("ffmpeg")
    if not ff:
        log.warning("ffmpeg not found in PATH — please install it")
        return SW_CODEC_FALLBACK

    for codec in NVENC_CODECS:
        result = subprocess.run(
            [ff, "-hide_banner", "-encoders"],
            capture_output=True, text=True,
        )
        if codec in result.stdout:
            log.info(f"Selected hardware encoder: {codec}")
            return codec

    log.info(f"NVENC not available — falling back to {SW_CODEC_FALLBACK}")
    return SW_CODEC_FALLBACK


# ─── Screen Capture (dxcam) ───────────────────────────────────────────────────

class ScreenCapturer:
    """
    Wraps dxcam for GPU-backed DirectX capture (Windows only).
    Falls back to mss (GDI) if dxcam is absent.

    Runs in video_mode=True so dxcam always delivers a fresh frame
    even if the screen hasn't changed — required for a constant-rate
    video stream.
    """

    def __init__(self, monitor_index: int = 0):
        self.monitor_index = monitor_index
        self._camera       = None
        self._sct          = None
        self._monitor_info = None
        self._backend      = "none"
        self._lock         = threading.Lock()
        self._init()

    def _init(self):
        if DXCAM_AVAILABLE:
            try:
                self._camera = dxcam.create(
                    output_idx=self.monitor_index,
                    output_color="BGRA",
                )
                self._camera.start(target_fps=60, video_mode=True)
                self._backend = "dxcam"
                log.info(f"Capture: dxcam GPU — monitor {self.monitor_index}")
                return
            except Exception as exc:
                log.warning(f"dxcam init failed: {exc}  → falling back to mss")

        try:
            import mss as _mss
            self._sct = _mss.mss()
            monitors  = self._sct.monitors
            idx = min(self.monitor_index + 1, len(monitors) - 1)
            self._monitor_info = monitors[idx]
            self._backend = "mss"
            log.info(f"Capture: mss GDI — monitor {self.monitor_index}")
        except ImportError:
            raise RuntimeError(
                "No capture backend available. "
                "Install dxcam (pip install dxcam) or mss (pip install mss)."
            )

    @property
    def backend(self) -> str:
        return self._backend

    @property
    def frame_size(self) -> Tuple[int, int]:
        """Return (width, height) of the captured monitor."""
        with self._lock:
            if self._backend == "dxcam" and self._camera:
                region = self._camera.region
                if region:
                    return region[2] - region[0], region[3] - region[1]
            if self._backend == "mss" and self._monitor_info:
                return self._monitor_info["width"], self._monitor_info["height"]
        return 1920, 1080  # sensible default

    def capture_raw_bgra(self) -> Optional[bytes]:
        """Return raw BGRA bytes of one frame, or None on failure."""
        with self._lock:
            try:
                if self._backend == "dxcam":
                    frame = self._camera.get_latest_frame()
                    if frame is None:
                        return None
                    return frame.tobytes()  # numpy array → bytes

                elif self._backend == "mss":
                    import mss as _mss
                    img = self._sct.grab(self._monitor_info)
                    return bytes(img.raw)   # already BGRA

            except Exception as exc:
                log.error(f"Capture error: {exc}")
                return None

    @staticmethod
    def list_monitors() -> List[str]:
        if DXCAM_AVAILABLE:
            try:
                count = dxcam.device_info()
                return [f"Monitor {i}" for i in range(len(count))]
            except Exception:
                pass
        try:
            import mss as _mss
            with _mss.mss() as sct:
                return [
                    f"Monitor {i}: {m['width']}×{m['height']} @ ({m['left']},{m['top']})"
                    for i, m in enumerate(sct.monitors[1:])
                ]
        except Exception:
            return ["Monitor 0 (default)"]

    def change_monitor(self, idx: int):
        with self._lock:
            self._close()
            self.monitor_index = idx
            self._init()

    def close(self):
        with self._lock:
            self._close()

    def _close(self):
        try:
            if self._camera:
                self._camera.stop()
                del self._camera
                self._camera = None
        except Exception:
            pass
        try:
            if self._sct:
                self._sct.close()
                self._sct = None
        except Exception:
            pass
        self._backend = "none"


# ─── Per-client ffmpeg RTP encoder ────────────────────────────────────────────

class ClientEncoder:
    """
    One ffmpeg subprocess per connected client.

    stdin  ← raw BGRA frames (pipe from capture loop)
    stdout → discarded (ffmpeg sends RTP directly to client_ip:rtp_port)

    ffmpeg command:
        ffmpeg -f rawvideo -pixel_format bgra -video_size WxH -framerate FPS
               -i pipe:0
               -c:v h264_nvenc -preset p4 -b:v 8000k -g 60
               -f rtp rtp://CLIENT_IP:PORT
    """

    def __init__(
        self,
        client_ip:  str,
        rtp_port:   int,
        width:      int,
        height:     int,
        fps:        int,
        codec:      str,
        bitrate:    str,
        preset:     str,
        gop:        int,
    ):
        self.client_ip = client_ip
        self.rtp_port  = rtp_port
        self._proc:    Optional[subprocess.Popen] = None
        self._lock     = threading.Lock()

        # Adjust preset for software encoder
        _preset = preset if "nvenc" in codec else "ultrafast"

        cmd = [
            "ffmpeg", "-hide_banner", "-loglevel", "error",
            # Input: raw BGRA video from stdin
            "-f", "rawvideo",
            "-pixel_format", "bgra",
            "-video_size", f"{width}x{height}",
            "-framerate", str(fps),
            "-i", "pipe:0",
            # Encode
            "-c:v", codec,
            "-preset", _preset,
            "-b:v", bitrate,
            "-maxrate", bitrate,
            "-bufsize", bitrate,
            "-g", str(gop),
            "-keyint_min", str(gop),
            # Low-latency tuning
            "-tune", "zerolatency" if "nvenc" not in codec else "zerolatency",
            "-delay", "0",
            # Output: RTP
            "-f", "rtp",
            f"rtp://{client_ip}:{rtp_port}",
        ]

        self._proc = subprocess.Popen(
            cmd,
            stdin=subprocess.PIPE,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        log.info(
            f"ffmpeg started for {client_ip}:{rtp_port} "
            f"codec={codec} bitrate={bitrate} {width}x{height}@{fps}"
        )

    def send_frame(self, bgra_bytes: bytes) -> bool:
        """Write one raw BGRA frame to ffmpeg stdin. Returns False on error."""
        with self._lock:
            if self._proc is None or self._proc.stdin is None:
                return False
            try:
                self._proc.stdin.write(bgra_bytes)
                self._proc.stdin.flush()
                return True
            except (BrokenPipeError, OSError):
                return False

    def stop(self):
        with self._lock:
            if self._proc:
                try:
                    self._proc.stdin.close()
                except Exception:
                    pass
                try:
                    self._proc.terminate()
                    self._proc.wait(timeout=3)
                except Exception:
                    try:
                        self._proc.kill()
                    except Exception:
                        pass
                self._proc = None
        log.info(f"ffmpeg stopped for {self.client_ip}:{self.rtp_port}")

    @property
    def alive(self) -> bool:
        return self._proc is not None and self._proc.poll() is None


# ─── Client Registry ──────────────────────────────────────────────────────────

class ClientRegistry:
    """
    Tracks connected clients.
    Key:   (ip, udp_control_port)
    Value: ClientEncoder  (one ffmpeg process per client)
    """

    def __init__(self, config: StreamConfig, capturer: ScreenCapturer):
        self._config   = config
        self._capturer = capturer
        self._clients: Dict[Tuple[str, int], ClientEncoder] = {}
        self._lock     = threading.Lock()
        self._rtp_port_counter = RTP_BASE_PORT
        self._codec    = _probe_best_codec(config.codec)

    def add(self, client_ip: str, udp_port: int) -> int:
        """Spawn a new ffmpeg encoder for this client. Returns RTP port."""
        key = (client_ip, udp_port)
        with self._lock:
            if key in self._clients:
                return self._clients[key].rtp_port

            rtp_port = self._rtp_port_counter
            self._rtp_port_counter += 2    # RTP uses even ports; RTCP uses odd

            w, h = self._capturer.frame_size
            enc  = ClientEncoder(
                client_ip  = client_ip,
                rtp_port   = rtp_port,
                width      = w,
                height     = h,
                fps        = self._config.target_fps,
                codec      = self._codec,
                bitrate    = self._config.bitrate,
                preset     = self._config.preset,
                gop        = self._config.gop_size,
            )
            self._clients[key] = enc
            return rtp_port

    def remove(self, client_ip: str, udp_port: int):
        key = (client_ip, udp_port)
        with self._lock:
            enc = self._clients.pop(key, None)
        if enc:
            enc.stop()

    def broadcast_frame(self, bgra: bytes) -> int:
        """Send one frame to every client encoder. Returns number of active clients."""
        with self._lock:
            clients = list(self._clients.items())

        dead = []
        for key, enc in clients:
            if enc.alive:
                enc.send_frame(bgra)
            else:
                dead.append(key)

        # Remove dead encoders outside the main lock
        for key in dead:
            with self._lock:
                enc = self._clients.pop(key, None)
            if enc:
                enc.stop()
            log.warning(f"Removed dead encoder for {key}")

        with self._lock:
            return len(self._clients)

    def count(self) -> int:
        with self._lock:
            return len(self._clients)

    def stop_all(self):
        with self._lock:
            clients = list(self._clients.values())
            self._clients.clear()
        for enc in clients:
            enc.stop()


# ─── Discovery Beacon ─────────────────────────────────────────────────────────

class DiscoveryBeacon:
    """Multicast UDP announcement every 2 s so clients auto-discover the server."""

    def __init__(self, config: StreamConfig):
        self.config   = config
        self._running = False
        self._thread: Optional[threading.Thread] = None

    def start(self):
        self._running = True
        self._thread  = threading.Thread(target=self._loop, daemon=True, name="beacon")
        self._thread.start()
        log.info(f"Discovery beacon → {DISCOVERY_MCAST}:{DISCOVERY_PORT}")

    def _loop(self):
        sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM, socket.IPPROTO_UDP)
        sock.setsockopt(socket.IPPROTO_IP, socket.IP_MULTICAST_TTL, 2)
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)

        hostname = socket.gethostname()
        try:
            probe = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
            probe.connect(("192.168.1.1", 1))
            local_ip = probe.getsockname()[0]
            probe.close()
        except Exception:
            local_ip = "127.0.0.1"

        payload = json.dumps({
            "service":       "lanstream",
            "version":       VERSION,
            "host":          hostname,
            "ip":            local_ip,
            "port":          self.config.port,
            "auth_required": self.config.password_hash is not None,
            "transport":     "rtp",
        }).encode()

        while self._running:
            try:
                sock.sendto(payload, (DISCOVERY_MCAST, DISCOVERY_PORT))
            except Exception as exc:
                log.debug(f"Beacon error: {exc}")
            time.sleep(2.0)
        sock.close()

    def stop(self):
        self._running = False


# ─── Control Server (TCP, JSON newline-delimited) ─────────────────────────────

class ControlServer:
    """
    Same JSON protocol as v1 so existing clients work unchanged.
    New field in 'registered' response: rtp_port — the port the client
    should open an RTP socket on to receive video.
    """

    def __init__(self, config: StreamConfig, registry: ClientRegistry, stats: StreamStats):
        self.config   = config
        self.registry = registry
        self.stats    = stats
        self._server: Optional[asyncio.Server] = None
        self._token   = secrets.token_hex(16)

    async def start(self):
        self._server = await asyncio.start_server(
            self._handle,
            self.config.bind_ip,
            self.config.port,
            reuse_address=True,
        )
        log.info(f"Control TCP listening on port {self.config.port}")

    async def _handle(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter):
        addr          = writer.get_extra_info("peername")
        authenticated = self.config.password_hash is None
        udp_port_reg  = None

        log.info(f"Control connection from {addr[0]}:{addr[1]}")
        try:
            while True:
                try:
                    raw = await asyncio.wait_for(reader.readline(), timeout=30.0)
                except asyncio.TimeoutError:
                    await self._send(writer, {"cmd": "keepalive"})
                    continue

                if not raw:
                    break

                try:
                    msg = json.loads(raw.decode().strip())
                except json.JSONDecodeError:
                    continue

                cmd = msg.get("cmd")

                if cmd == "hello":
                    await self._send(writer, {
                        "cmd":          "server_info",
                        "version":      VERSION,
                        "auth_required": self.config.password_hash is not None,
                        "udp_port":     self.config.port,
                        "transport":    "rtp",
                    })

                elif cmd == "auth":
                    if self.config.password_hash is None:
                        authenticated = True
                        await self._send(writer, {"cmd": "auth_ok"})
                    else:
                        provided = msg.get("password_hash", "").encode()
                        if hmac.compare_digest(provided, self.config.password_hash):
                            authenticated = True
                            await self._send(writer, {"cmd": "auth_ok"})
                        else:
                            await self._send(writer, {"cmd": "auth_fail"})
                            log.warning(f"Auth failed from {addr[0]}")
                            break

                elif cmd == "register":
                    if not authenticated:
                        await self._send(writer, {"cmd": "error", "msg": "not authenticated"})
                        continue
                    udp_port_reg = int(msg.get("udp_port", self.config.port))
                    rtp_port = self.registry.add(addr[0], udp_port_reg)
                    await self._send(writer, {
                        "cmd":      "registered",
                        "token":    self._token,
                        "rtp_port": rtp_port,
                        "transport": "rtp",
                    })

                elif cmd == "unregister":
                    port = int(msg.get("udp_port", udp_port_reg or self.config.port))
                    self.registry.remove(addr[0], port)
                    udp_port_reg = None
                    break

                elif cmd == "ping":
                    await self._send(writer, {
                        "cmd":         "pong",
                        "fps":         round(self.stats.fps_actual, 1),
                        "clients":     self.stats.connected_clients,
                        "frames_sent": self.stats.frames_sent,
                    })

                elif cmd == "stop":
                    break

        except (ConnectionResetError, BrokenPipeError, asyncio.IncompleteReadError):
            pass
        except Exception as exc:
            log.error(f"Control error from {addr}: {exc}")
        finally:
            if udp_port_reg is not None:
                self.registry.remove(addr[0], udp_port_reg)
            try:
                writer.close()
                await writer.wait_closed()
            except Exception:
                pass
            log.info(f"Control closed: {addr[0]}:{addr[1]}")

    @staticmethod
    async def _send(writer: asyncio.StreamWriter, msg: dict):
        writer.write((json.dumps(msg) + "\n").encode())
        await writer.drain()

    def stop(self):
        if self._server:
            self._server.close()


# ─── Streaming Engine ─────────────────────────────────────────────────────────

class StreamingEngine:
    """
    Orchestrates:
      • ScreenCapturer   — dxcam / mss grab loop
      • ClientRegistry   — one ffmpeg NVENC process per client
      • ControlServer    — asyncio TCP JSON
      • DiscoveryBeacon  — multicast announcements
    """

    def __init__(self, config: StreamConfig):
        self.config    = config
        self.stats     = StreamStats()
        self._capturer: Optional[ScreenCapturer]  = None
        self._registry: Optional[ClientRegistry]  = None
        self._control:  Optional[ControlServer]   = None
        self._beacon:   Optional[DiscoveryBeacon] = None
        self._running   = False
        self._loop:     Optional[asyncio.AbstractEventLoop] = None
        self._ctrl_thread:   Optional[threading.Thread] = None
        self._stream_thread: Optional[threading.Thread] = None
        self._fps_time  = time.monotonic()
        self._fps_count = 0

    def start(self):
        if self._running:
            return
        self._running   = True
        self._capturer  = ScreenCapturer(self.config.monitor_index)
        self._registry  = ClientRegistry(self.config, self._capturer)
        self._beacon    = DiscoveryBeacon(self.config)
        self._beacon.start()

        # Asyncio control server in its own thread
        self._loop    = asyncio.new_event_loop()
        self._control = ControlServer(self.config, self._registry, self.stats)

        def _run_ctrl():
            asyncio.set_event_loop(self._loop)
            async def _main():
                await self._control.start()
                await asyncio.get_event_loop().create_future()   # run forever
            try:
                self._loop.run_until_complete(_main())
            except (asyncio.CancelledError, RuntimeError):
                pass

        self._ctrl_thread = threading.Thread(target=_run_ctrl, daemon=True, name="ctrl-loop")
        self._ctrl_thread.start()

        self._stream_thread = threading.Thread(
            target=self._stream_loop, daemon=True, name="stream-loop"
        )
        self._stream_thread.start()
        log.info("Streaming engine started (dxcam → NVENC → RTP)")

    def stop(self):
        log.info("Stopping engine…")
        self._running = False
        if self._beacon:
            self._beacon.stop()
        if self._registry:
            self._registry.stop_all()
        if self._capturer:
            self._capturer.close()
        if self._control:
            self._control.stop()
        if self._loop and self._loop.is_running():
            self._loop.call_soon_threadsafe(self._loop.stop)
        if self._stream_thread and self._stream_thread.is_alive():
            self._stream_thread.join(timeout=3.0)
        log.info("Engine stopped")

    def _stream_loop(self):
        """Capture loop — runs at target_fps, broadcasts raw BGRA to all encoders."""
        frame_interval = 1.0 / max(1, self.config.target_fps)

        while self._running:
            loop_start = time.monotonic()

            if self._registry.count() == 0:
                self.stats.connected_clients = 0
                time.sleep(0.05)
                continue

            # Capture
            t0   = time.monotonic()
            bgra = self._capturer.capture_raw_bgra()
            self.stats.capture_time_ms = (time.monotonic() - t0) * 1000

            if bgra is None:
                time.sleep(0.005)
                continue

            # Broadcast to all client encoders
            n_clients = self._registry.broadcast_frame(bgra)
            self.stats.connected_clients = n_clients
            self.stats.frames_sent      += 1
            self.stats.bytes_sent       += len(bgra)

            # FPS accounting
            self._fps_count += 1
            now     = time.monotonic()
            elapsed = now - self._fps_time
            if elapsed >= 1.0:
                self.stats.fps_actual = self._fps_count / elapsed
                self.stats.fps_history.append(self.stats.fps_actual)
                self._fps_count = 0
                self._fps_time  = now

            # Frame-rate throttle
            remaining = frame_interval - (time.monotonic() - loop_start)
            if remaining > 0.001:
                time.sleep(remaining)

    # Live adjustment helpers
    def change_monitor(self, idx: int):
        self.config.monitor_index = idx
        if self._capturer:
            self._capturer.change_monitor(idx)

    def set_fps(self, fps: int):
        self.config.target_fps = fps

    def set_bitrate(self, bitrate: str):
        self.config.bitrate = bitrate
        # New clients will use updated bitrate; existing encoders continue unchanged


# ─── GUI ──────────────────────────────────────────────────────────────────────

class ServerGUI:
    """Tkinter control panel — dark blue theme matching the client."""

    _BG     = "#1a1a2e"
    _PANEL  = "#16213e"
    _ACCENT = "#7c83fd"
    _GREEN  = "#7cfc00"
    _RED    = "#e74c3c"
    _TEXT   = "#e0e0ff"
    _MUTED  = "#a0a0cc"

    def __init__(self):
        self.root = tk.Tk()
        self.root.title(f"LANStream Server  v{VERSION}")
        self.root.geometry("560x780")
        self.root.resizable(True, True)
        self.root.configure(bg=self._BG)

        self._engine: Optional[StreamingEngine] = None
        self._streaming  = False
        self._after_id   = None
        self._bytes_last = 0
        self._time_last  = time.monotonic()

        self._setup_styles()
        self._build_ui()
        self._detect_local_ip()
        self._refresh_monitors()

    # ── Styles ────────────────────────────────────────────────────────────────

    def _setup_styles(self):
        s = ttk.Style()
        s.theme_use("clam")
        s.configure("TFrame",           background=self._BG)
        s.configure("TLabel",           background=self._BG,   foreground=self._TEXT, font=("Segoe UI", 10))
        s.configure("TLabelframe",      background=self._BG,   foreground=self._ACCENT)
        s.configure("TLabelframe.Label",background=self._BG,   foreground=self._ACCENT, font=("Segoe UI", 10, "bold"))
        s.configure("TScale",           background=self._BG)
        s.configure("TCombobox",        fieldbackground=self._PANEL, background=self._PANEL, foreground=self._TEXT)
        s.configure("TCheckbutton",     background=self._BG,   foreground=self._TEXT)
        s.map("TCombobox",
              fieldbackground=[("readonly", self._PANEL)],
              foreground=[("readonly", self._TEXT)])

    # ── UI ────────────────────────────────────────────────────────────────────

    def _build_ui(self):
        P = {"padx": 12, "pady": 5}

        # Header
        hdr = tk.Frame(self.root, bg="#0f3460", pady=14)
        hdr.pack(fill="x")
        tk.Label(hdr, text="📡  LANStream Server",
                 font=("Segoe UI", 17, "bold"), bg="#0f3460", fg=self._ACCENT).pack()
        tk.Label(hdr, text=f"v{VERSION}  ·  dxcam → NVENC → RTP/UDP",
                 font=("Segoe UI", 9), bg="#0f3460", fg=self._MUTED).pack()

        # Network
        nf = ttk.LabelFrame(self.root, text="Network", padding=10)
        nf.pack(fill="x", **P)
        self._lbl(nf, "Server IP:", 0, 0)
        self.ip_var = tk.StringVar(value="Detecting…")
        tk.Label(nf, textvariable=self.ip_var, bg=self._BG, fg=self._GREEN,
                 font=("Segoe UI", 11, "bold")).grid(row=0, column=1, sticky="w", padx=10)
        self._lbl(nf, "Control Port:", 1, 0)
        self.port_var = tk.StringVar(value=str(DEFAULT_PORT))
        tk.Entry(nf, textvariable=self.port_var, width=8,
                 bg=self._PANEL, fg=self._TEXT, insertbackground=self._TEXT,
                 relief="flat", font=("Segoe UI", 10)).grid(row=1, column=1, sticky="w", padx=10)
        self._lbl(nf, "Discovery:", 2, 0)
        tk.Label(nf, text=f"Multicast {DISCOVERY_MCAST}:{DISCOVERY_PORT}",
                 bg=self._BG, fg=self._MUTED, font=("Segoe UI", 9)).grid(row=2, column=1, sticky="w", padx=10)
        self._lbl(nf, "RTP Video:", 3, 0)
        tk.Label(nf, text=f"Per-client ports from {RTP_BASE_PORT} (auto-assigned)",
                 bg=self._BG, fg=self._MUTED, font=("Segoe UI", 9)).grid(row=3, column=1, sticky="w", padx=10)

        # Display
        df = ttk.LabelFrame(self.root, text="Display", padding=10)
        df.pack(fill="x", **P)
        self._lbl(df, "Monitor:", 0, 0)
        self.monitor_var = tk.StringVar()
        self.monitor_combo = ttk.Combobox(df, textvariable=self.monitor_var, width=40, state="readonly")
        self.monitor_combo.grid(row=0, column=1, padx=10)
        self.monitor_combo.bind("<<ComboboxSelected>>", self._on_monitor_change)

        # Encoder
        ef = ttk.LabelFrame(self.root, text="Encoder  (ffmpeg NVENC)", padding=10)
        ef.pack(fill="x", **P)

        self._lbl(ef, "FPS:", 0, 0)
        self.fps_var = tk.IntVar(value=60)
        ttk.Combobox(ef, textvariable=self.fps_var, width=8, state="readonly",
                     values=[24, 30, 45, 60]).grid(row=0, column=1, sticky="w", padx=10)

        self._lbl(ef, "Codec:", 1, 0)
        self.codec_var = tk.StringVar(value="libx264")
        ttk.Combobox(ef, textvariable=self.codec_var, width=16, state="readonly",
                     values=["auto", "h264_nvenc", "hevc_nvenc", "libx264"]
                     ).grid(row=1, column=1, sticky="w", padx=10)

        self._lbl(ef, "Bitrate:", 2, 0)
        self.bitrate_var = tk.StringVar(value="8000k")
        ttk.Combobox(ef, textvariable=self.bitrate_var, width=10, state="readonly",
                     values=["2000k", "4000k", "6000k", "8000k", "12000k", "16000k", "24000k"]
                     ).grid(row=2, column=1, sticky="w", padx=10)

        self._lbl(ef, "NVENC Preset:", 3, 0)
        self.preset_var = tk.StringVar(value="ultrafast")
        ttk.Combobox(ef, textvariable=self.preset_var, width=10, state="readonly",
                     values=["ultrafast", "superfast", "veryfast", "faster", "fast", "medium", "p1", "p2", "p3", "p4", "p5", "p6", "p7"]
                     ).grid(row=3, column=1, sticky="w", padx=10)
        self._lbl(ef, "(p1=fastest, p7=best quality)", 3, 2)

        self._lbl(ef, "Capture:", 4, 0)
        hw_lbl = "dxcam (GPU, recommended)" if DXCAM_AVAILABLE else "mss (CPU fallback — install dxcam)"
        tk.Label(ef, text=hw_lbl, bg=self._BG,
                 fg=self._GREEN if DXCAM_AVAILABLE else self._RED,
                 font=("Segoe UI", 9)).grid(row=4, column=1, sticky="w", padx=10)

        # Security
        authf = ttk.LabelFrame(self.root, text="Security", padding=10)
        authf.pack(fill="x", **P)
        self.auth_var = tk.BooleanVar(value=False)
        ttk.Checkbutton(authf, text="Require Password", variable=self.auth_var,
                        command=self._toggle_auth).grid(row=0, column=0, sticky="w")
        self._lbl(authf, "Password:", 1, 0)
        self.pw_entry = tk.Entry(authf, show="●", width=24,
                                 bg=self._PANEL, fg=self._TEXT,
                                 insertbackground=self._TEXT, relief="flat",
                                 font=("Segoe UI", 10), state="disabled")
        self.pw_entry.grid(row=1, column=1, padx=10, sticky="w")

        # Stats
        statf = ttk.LabelFrame(self.root, text="Live Statistics", padding=10)
        statf.pack(fill="x", **P)
        self.status_var = tk.StringVar(value="● Stopped")
        tk.Label(statf, textvariable=self.status_var, bg=self._BG, fg=self._RED,
                 font=("Segoe UI", 11, "bold")).grid(row=0, column=0, columnspan=4, sticky="w")
        self.fps_disp     = self._stat_row(statf, "FPS:",        1, 0)
        self.clients_disp = self._stat_row(statf, "Clients:",    1, 2)
        self.bw_disp      = self._stat_row(statf, "Capture BW:", 2, 0)
        self.backend_disp = self._stat_row(statf, "Backend:",    2, 2)
        self.cap_ms_disp  = self._stat_row(statf, "Capture ms:", 3, 0)

        # Buttons
        bf = tk.Frame(self.root, bg=self._BG)
        bf.pack(pady=14)
        self.start_btn = tk.Button(
            bf, text="▶  Start Streaming", width=22, height=2,
            bg=self._ACCENT, fg="white", activebackground="#5a61d4",
            font=("Segoe UI", 12, "bold"), relief="flat", cursor="hand2",
            command=self._toggle_streaming,
        )
        self.start_btn.pack(side="left", padx=8)
        tk.Button(
            bf, text="✕  Quit", width=10, height=2,
            bg=self._RED, fg="white", activebackground="#922b21",
            font=("Segoe UI", 12), relief="flat", cursor="hand2",
            command=self._quit,
        ).pack(side="left", padx=8)

    def _lbl(self, parent, text, row, col):
        tk.Label(parent, text=text, bg=self._BG, fg=self._MUTED,
                 font=("Segoe UI", 9)).grid(row=row, column=col, sticky="w")

    def _stat_row(self, parent, label, row, col) -> tk.StringVar:
        self._lbl(parent, label, row, col)
        var = tk.StringVar(value="—")
        tk.Label(parent, textvariable=var, bg=self._BG, fg=self._GREEN,
                 font=("Courier New", 10, "bold")).grid(row=row, column=col + 1,
                                                        sticky="w", padx=8)
        return var

    # ── Handlers ──────────────────────────────────────────────────────────────

    def _detect_local_ip(self):
        try:
            s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
            s.connect(("192.168.1.1", 1))
            ip = s.getsockname()[0]
            s.close()
        except Exception:
            try:
                ip = socket.gethostbyname(socket.gethostname())
            except Exception:
                ip = "127.0.0.1"
        self.ip_var.set(ip)

    def _refresh_monitors(self):
        monitors = ScreenCapturer.list_monitors()
        self.monitor_combo["values"] = monitors
        self.monitor_combo.current(0)

    def _toggle_auth(self):
        self.pw_entry.config(state="normal" if self.auth_var.get() else "disabled")

    def _on_monitor_change(self, _=None):
        if self._engine:
            self._engine.change_monitor(self.monitor_combo.current())

    def _toggle_streaming(self):
        if not self._streaming:
            self._start()
        else:
            self._stop()

    def _start(self):
        if not shutil.which("ffmpeg"):
            messagebox.showerror("ffmpeg not found",
                                 "ffmpeg.exe must be in PATH.\n"
                                 "Download from https://ffmpeg.org/download.html")
            return
        try:
            port = int(self.port_var.get())
            assert 1024 <= port <= 65535
        except Exception:
            messagebox.showerror("Error", "Port must be 1024–65535.")
            return

        pw_hash = None
        if self.auth_var.get():
            pw = self.pw_entry.get()
            if pw:
                pw_hash = hashlib.sha256(pw.encode()).hexdigest().encode()
            else:
                messagebox.showwarning("Warning", "Password is empty — auth disabled.")

        config = StreamConfig(
            monitor_index = self.monitor_combo.current(),
            target_fps    = int(self.fps_var.get()),
            bitrate       = self.bitrate_var.get(),
            codec         = self.codec_var.get(),
            preset        = self.preset_var.get(),
            password_hash = pw_hash,
            port          = port,
        )

        try:
            self._engine = StreamingEngine(config)
            self._engine.start()
        except Exception as exc:
            messagebox.showerror("Error", f"Failed to start:\n{exc}")
            log.exception("Engine start error")
            self._engine = None
            return

        self._streaming  = True
        self._bytes_last = 0
        self._time_last  = time.monotonic()
        self.start_btn.config(text="⏹  Stop Streaming", bg=self._RED, activebackground="#922b21")
        self.status_var.set("● Streaming")
        self._schedule_stats()

    def _stop(self):
        if self._after_id:
            self.root.after_cancel(self._after_id)
            self._after_id = None
        if self._engine:
            self._engine.stop()
            self._engine = None
        self._streaming = False
        self.start_btn.config(text="▶  Start Streaming", bg=self._ACCENT, activebackground="#5a61d4")
        self.status_var.set("● Stopped")
        for v in (self.fps_disp, self.clients_disp, self.bw_disp,
                  self.backend_disp, self.cap_ms_disp):
            v.set("—")

    def _schedule_stats(self):
        self._update_stats()
        if self._streaming:
            self._after_id = self.root.after(500, self._schedule_stats)

    def _update_stats(self):
        if not self._streaming or not self._engine:
            return
        s   = self._engine.stats
        now = time.monotonic()
        elapsed = max(0.001, now - self._time_last)
        bw = (s.bytes_sent - self._bytes_last) / elapsed / 1024
        self._bytes_last = s.bytes_sent
        self._time_last  = now

        self.fps_disp.set(f"{s.fps_actual:.1f}")
        self.clients_disp.set(str(s.connected_clients))
        self.bw_disp.set(f"{bw:.0f} KB/s")
        backend = self._engine._capturer.backend if self._engine._capturer else "?"
        self.backend_disp.set(backend)
        self.cap_ms_disp.set(f"{s.capture_time_ms:.1f} ms")

    def _quit(self):
        if self._streaming:
            self._stop()
        self.root.destroy()

    def run(self):
        self.root.protocol("WM_DELETE_WINDOW", self._quit)
        self.root.mainloop()


# ─── Entry Point ──────────────────────────────────────────────────────────────

def main():
    log.info(f"LANStream Server v{VERSION} — {platform.system()} {platform.release()}")
    if platform.system() != "Windows":
        log.warning("server.py is designed for Windows. dxcam will not be available.")
    log.info(f"dxcam: {'available' if DXCAM_AVAILABLE else 'not installed (pip install dxcam)'}")
    log.info(f"ffmpeg: {'found' if shutil.which('ffmpeg') else 'NOT FOUND — install ffmpeg'}")

    app = ServerGUI()
    app.run()


if __name__ == "__main__":
    main()
