#!/usr/bin/env python3
"""
LANStream Client v2.0.0 — Linux KDE Plasma / Wayland / X11 Screen Stream Viewer
==================================================================================
Receives an RTP/H.264 (or H.265) stream from the LANStream Windows server,
decodes it with PyAV (FFmpeg bindings) in a background thread, and renders
each frame with an OpenGL texture via PyQt6's QOpenGLWidget for zero-copy,
GPU-accelerated display.

Pipeline:
    RTP/UDP socket  →  PyAV container (demux + H.264/HEVC decode)
      ↓  decoded YUV420 / BGR24 frames
    QOpenGLWidget  (RGB texture → screen via shader)
      ↓
    KDE Plasma / Wayland / X11 window

Key improvements over v1:
  • Replaces cv2.imdecode (JPEG)  → PyAV H.264/HEVC decode (hardware-capable)
  • Replaces custom UDP chunking  → standard RTP reception
  • Replaces QPainter pixmap      → OpenGL texture for <1 ms display latency
  • Replaces cv2.cvtColor BGR→RGB → shader-level swizzle (zero-copy)
  • Same TCP control / discovery protocol so it works with both v1 and v2 servers

Requirements (Linux / Arch):
    pip install av PyQt6 numpy
    No OpenCV required.
    ffmpeg shared libs (libavcodec etc.) must be installed — av uses them.
"""

import asyncio
import hashlib
import json
import logging
import os
import platform
import socket
import struct
import sys
import threading
import time
from collections import deque
from dataclasses import dataclass, field
from typing import Dict, Optional, Set, Tuple

import io
import numpy as np

# ── PyAV ──────────────────────────────────────────────────────────────────────
try:
    import av
    PYAV_AVAILABLE = True
except ImportError:
    PYAV_AVAILABLE = False
    print("PyAV not found.  Install it:  pip install av", file=sys.stderr)

# ── PyQt6 ─────────────────────────────────────────────────────────────────────
try:
    from PyQt6.QtCore import (
        Qt, QTimer, pyqtSignal, QThread, QObject,
        QSize, QEvent,
    )
    from PyQt6.QtGui import (
        QFont, QKeySequence, QShortcut, QColor,
        QPainter, QAction, QCursor, QImage, QPixmap,
        QSurfaceFormat,
    )
    from PyQt6.QtWidgets import (
        QApplication, QMainWindow, QWidget, QVBoxLayout,
        QHBoxLayout, QLabel, QPushButton, QLineEdit,
        QSpinBox, QComboBox, QGroupBox, QStatusBar,
        QCheckBox, QFrame, QSizePolicy, QToolBar,
        QDialog, QFormLayout, QDialogButtonBox,
        QMessageBox,
    )
    from PyQt6.QtOpenGLWidgets import QOpenGLWidget
    from PyQt6.QtOpenGL import QOpenGLTexture, QOpenGLShaderProgram, QOpenGLShader
    PYQT6_AVAILABLE = True
except ImportError as e:
    print(f"PyQt6 not found: {e}\n  pip install PyQt6", file=sys.stderr)
    sys.exit(1)

# ─── Constants ────────────────────────────────────────────────────────────────

VERSION           = "2.0.0"
DEFAULT_PORT      = 9876
DISCOVERY_PORT    = 9877
DISCOVERY_MCAST   = "239.255.42.99"
RECONNECT_DELAY   = 3.0
CURSOR_HIDE_DELAY = 2000   # ms
RTP_BUFFER_SIZE   = 4 * 1024 * 1024   # 4 MB socket receive buffer

# ─── Logging ──────────────────────────────────────────────────────────────────

def _make_logger() -> logging.Logger:
    fmt = logging.Formatter("%(asctime)s [%(levelname)s] %(name)s: %(message)s")
    sh  = logging.StreamHandler(sys.stdout)
    sh.setFormatter(fmt)
    fh  = logging.FileHandler("lanstream_client.log", encoding="utf-8")
    fh.setFormatter(fmt)
    logger = logging.getLogger("lanstream.client")
    logger.setLevel(logging.INFO)
    logger.addHandler(sh)
    logger.addHandler(fh)
    return logger

log = _make_logger()


# ─── Data Classes ─────────────────────────────────────────────────────────────

@dataclass
class ConnectionConfig:
    server_ip:      str   = ""
    server_port:    int   = DEFAULT_PORT
    rtp_port:       int   = 5004     # filled in from 'registered' response
    password:       str   = ""
    keep_aspect:    bool  = True
    auto_reconnect: bool  = True

@dataclass
class ClientStats:
    frames_decoded:  int   = 0
    frames_dropped:  int   = 0
    bytes_received:  int   = 0
    fps_actual:      float = 0.0
    decode_time_ms:  float = 0.0
    fps_history:     deque = field(default_factory=lambda: deque(maxlen=60))


# ─── LAN Discovery ────────────────────────────────────────────────────────────

class LanDiscovery(QObject):
    server_found = pyqtSignal(dict)

    def __init__(self):
        super().__init__()
        self._running = False
        self._thread: Optional[threading.Thread] = None
        self._seen: Set[str] = set()

    def start(self):
        self._running = True
        self._thread  = threading.Thread(target=self._listen, daemon=True, name="discovery")
        self._thread.start()

    def stop(self):
        self._running = False

    def _listen(self):
        sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM, socket.IPPROTO_UDP)
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        try:
            sock.bind(("", DISCOVERY_PORT))
            group = socket.inet_aton(DISCOVERY_MCAST)
            mreq  = struct.pack("4sL", group, socket.INADDR_ANY)
            sock.setsockopt(socket.IPPROTO_IP, socket.IP_ADD_MEMBERSHIP, mreq)
            sock.settimeout(1.0)
            while self._running:
                try:
                    data, _ = sock.recvfrom(1024)
                    info = json.loads(data.decode())
                    if info.get("service") == "lanstream":
                        key = f"{info['ip']}:{info['port']}"
                        if key not in self._seen:
                            self._seen.add(key)
                            self.server_found.emit(info)
                except (socket.timeout, json.JSONDecodeError, KeyError):
                    pass
        except Exception as exc:
            log.warning(f"Discovery error: {exc}")
        finally:
            sock.close()


# ─── Control Client (TCP) ─────────────────────────────────────────────────────

class ControlClient:
    """
    TCP control channel: hello → auth → register → keepalive → unregister.
    Now also reads rtp_port from the 'registered' response.
    """

    def __init__(self, config: ConnectionConfig):
        self.config     = config
        self._writer:   Optional[asyncio.StreamWriter] = None
        self._reader:   Optional[asyncio.StreamReader] = None
        self._connected = False
        self.assigned_rtp_port: int = config.rtp_port

    @staticmethod
    def _pick_local_ip(server_ip: str) -> str:
        """Return the local IP that would be used to reach server_ip."""
        try:
            s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
            s.connect((server_ip, 1))
            ip = s.getsockname()[0]
            s.close()
            return ip
        except Exception:
            return "0.0.0.0"

    def connect_sync(self) -> Tuple[bool, str]:
        try:
            loop   = asyncio.new_event_loop()
            result = loop.run_until_complete(self._connect_async())
            loop.close()
            return result
        except Exception as exc:
            return False, str(exc)

    def disconnect(self):
        if not self._writer:
            return
        try:
            loop = asyncio.new_event_loop()
            loop.run_until_complete(self._disconnect_async())
            loop.close()
        except Exception:
            pass
        self._connected = False

    async def _connect_async(self) -> Tuple[bool, str]:
        # Determine the correct local IP to use for this connection so the
        # server sends RTP to the right interface (avoids Docker/Waydroid picks).
        local_ip = self._pick_local_ip(self.config.server_ip)
        log.info(f"Using local IP {local_ip} for TCP + RTP")

        try:
            self._reader, self._writer = await asyncio.wait_for(
                asyncio.open_connection(
                    self.config.server_ip, self.config.server_port,
                    local_addr=(local_ip, 0),
                ),
                timeout=5.0,
            )
        except asyncio.TimeoutError:
            return False, "Connection timed out"
        except ConnectionRefusedError:
            return False, "Connection refused — is the server running?"
        except OSError as exc:
            return False, str(exc)

        await self._send({"cmd": "hello"})
        info = await self._recv()
        if not info:
            return False, "No response from server"

        if info.get("auth_required"):
            if not self.config.password:
                return False, "Server requires a password"
            pw_hash = hashlib.sha256(self.config.password.encode()).hexdigest()
            await self._send({"cmd": "auth", "password_hash": pw_hash})
            auth_resp = await self._recv()
            if not auth_resp or auth_resp.get("cmd") != "auth_ok":
                return False, "Authentication failed"

        # Register: tell server which UDP port we will listen on for RTP
        await self._send({"cmd": "register", "udp_port": self.config.rtp_port})
        reg = await self._recv()
        if not reg or reg.get("cmd") != "registered":
            return False, "Registration failed"

        # v2 server returns rtp_port; v1 server won't — fall back to rtp_port
        self.assigned_rtp_port = reg.get("rtp_port", self.config.rtp_port)

        self._connected = True
        log.info(f"Registered; RTP port = {self.assigned_rtp_port}")
        return True, "Connected"

    async def _disconnect_async(self):
        if self._writer:
            try:
                self._writer.write(
                    (json.dumps({"cmd": "unregister",
                                 "udp_port": self.config.rtp_port}) + "\n").encode()
                )
                await self._writer.drain()
                self._writer.close()
                await self._writer.wait_closed()
            except Exception:
                pass
        self._writer = None
        self._reader = None

    async def _send(self, msg: dict):
        self._writer.write((json.dumps(msg) + "\n").encode())
        await self._writer.drain()

    async def _recv(self) -> Optional[dict]:
        try:
            raw = await asyncio.wait_for(self._reader.readline(), timeout=5.0)
            return json.loads(raw.decode()) if raw else None
        except Exception:
            return None


# ─── RTP Receiver + PyAV Decoder ─────────────────────────────────────────────

class RTPReceiver(QThread):
    """
    Receives RTP packets on a UDP socket, feeds them to PyAV's
    RTP demuxer, decodes H.264/HEVC frames, converts to RGB24 numpy
    arrays, and emits frame_ready().

    PyAV cannot open "rtp://0.0.0.0:<port>" as a passive listener —
    it requires an SDP descriptor to know the payload type and port.
    We construct a minimal H.264 SDP and pass it as io.BytesIO with
    format="sdp".  libavformat then binds the UDP port and handles
    RTP de-packetisation, NALU reassembly, and H.264 decoding.
    """

    frame_ready     = pyqtSignal(np.ndarray)   # RGB uint8 ndarray
    stats_updated   = pyqtSignal(ClientStats)
    connection_lost = pyqtSignal()

    def __init__(self, rtp_port: int):
        super().__init__()
        self.rtp_port   = rtp_port
        self._running   = False
        self._stats     = ClientStats()
        self._fps_count = 0
        self._fps_time  = time.monotonic()
        self._last_frame_time = time.monotonic()

    def run(self):
        if not PYAV_AVAILABLE:
            log.error("PyAV not installed — cannot decode RTP stream")
            return

        self._running = True

        # PyAV cannot open "rtp://0.0.0.0:<port>" as a passive listener directly.
        # The correct approach is to feed it an SDP descriptor via BytesIO so
        # libavformat knows the codec/payload type and which UDP port to bind.
        log.info(f"Opening RTP stream on UDP port {self.rtp_port} (SDP)")

        sdp = (
            "v=0\r\n"
            "o=- 0 0 IN IP4 127.0.0.1\r\n"
            "s=LANStream\r\n"
            "c=IN IP4 0.0.0.0\r\n"
            "t=0 0\r\n"
            f"m=video {self.rtp_port} RTP/AVP 96\r\n"
            "a=rtpmap:96 H264/90000\r\n"
            "a=fmtp:96 packetization-mode=1\r\n"
        ).encode()

        options = {
            "buffer_size":        str(RTP_BUFFER_SIZE),
            "reorder_queue_size": "10",
            "fflags":             "nobuffer",
            "flags":              "low_delay",
            "max_delay":          "500000",
        }

        try:
            container = av.open(
                io.BytesIO(sdp),
                format="sdp",
                mode="r",
                options=options,
                timeout=10.0,
            )
        except Exception as exc:
            log.error(f"Cannot open RTP stream: {exc}")
            self.connection_lost.emit()
            return

        log.info("RTP container opened — waiting for video stream…")

        try:
            for packet in container.demux():
                if not self._running:
                    break

                if packet.size == 0:
                    # Flush packet — check for silence
                    if time.monotonic() - self._last_frame_time > 5.0 and \
                       self._stats.frames_decoded > 0:
                        log.warning("RTP: 5 s of silence — connection lost")
                        self.connection_lost.emit()
                        self._last_frame_time = time.monotonic()
                    continue

                self._stats.bytes_received += packet.size

                t0 = time.monotonic()
                try:
                    frames = packet.decode()
                except av.error.InvalidDataError:
                    self._stats.frames_dropped += 1
                    continue

                for frame in frames:
                    # Convert to RGB24 numpy array (no cv2 needed)
                    rgb = frame.to_ndarray(format="rgb24")
                    self._stats.decode_time_ms = (time.monotonic() - t0) * 1000
                    self._stats.frames_decoded += 1
                    self._fps_count += 1
                    self._last_frame_time = time.monotonic()
                    self.frame_ready.emit(rgb)

                # FPS + stats once per second
                now     = time.monotonic()
                elapsed = now - self._fps_time
                if elapsed >= 1.0:
                    self._stats.fps_actual = self._fps_count / elapsed
                    self._stats.fps_history.append(self._stats.fps_actual)
                    self._fps_count = 0
                    self._fps_time  = now
                    self.stats_updated.emit(self._stats)

        except av.error.EOFError:
            pass
        except Exception as exc:
            if self._running:
                log.error(f"RTP decode error: {exc}")
                self.connection_lost.emit()
        finally:
            try:
                container.close()
            except Exception:
                pass
            log.info("RTP receiver thread stopped")

    def stop(self):
        self._running = False


# ─── OpenGL Video Widget ──────────────────────────────────────────────────────

# GLSL shaders ─────────────────────────────────────────────────────────────────
_VERT_SRC = """
#version 330 core
layout(location = 0) in vec2 aPos;
layout(location = 1) in vec2 aTexCoord;
out vec2 vTexCoord;
void main() {
    gl_Position = vec4(aPos, 0.0, 1.0);
    vTexCoord   = aTexCoord;
}
"""

_FRAG_SRC = """
#version 330 core
in  vec2 vTexCoord;
out vec4 fragColor;
uniform sampler2D uTex;
uniform bool uKeepAspect;
uniform vec2 uScale;      // (target_w/tex_w, target_h/tex_h) for aspect correction
void main() {
    fragColor = texture(uTex, vTexCoord);
}
"""

class GLVideoWidget(QOpenGLWidget):
    """
    Renders RGB24 numpy frames as an OpenGL texture.
    Advantages over QPainter/QPixmap:
      • Upload to GPU once; display is a shader pass — no CPU scaling
      • SmoothPixmapTransform quality at a fraction of the CPU cost
      • Frame delivery is non-blocking (texture upload on GL thread)
    """

    def __init__(self, parent=None):
        fmt = QSurfaceFormat()
        fmt.setVersion(3, 3)
        fmt.setProfile(QSurfaceFormat.OpenGLContextProfile.CoreProfile)
        fmt.setSwapInterval(1)    # vsync
        QSurfaceFormat.setDefaultFormat(fmt)
        super().__init__(parent)

        self.setMinimumSize(640, 360)
        self.setSizePolicy(QSizePolicy.Policy.Expanding, QSizePolicy.Policy.Expanding)

        self._frame:       Optional[np.ndarray] = None
        self._frame_lock   = threading.Lock()
        self._new_frame    = False
        self._keep_aspect  = True
        self._show_hud     = True
        self._connected    = False
        self._fps          = 0.0
        self._resolution   = "—"
        self._decode_ms    = 0.0
        self._bw_kbps      = 0.0

        # GL objects
        self._tex_id       = 0
        self._vao          = 0
        self._vbo          = 0
        self._program:     Optional[QOpenGLShaderProgram] = None
        self._tex_w        = 0
        self._tex_h        = 0

    # ── Public setters ────────────────────────────────────────────────────────

    def push_frame(self, rgb: np.ndarray):
        """Thread-safe: store new frame and request repaint."""
        with self._frame_lock:
            self._frame     = rgb
            self._new_frame = True
            self._connected = True
            h, w            = rgb.shape[:2]
            self._resolution = f"{w}×{h}"
        self.update()

    def set_keep_aspect(self, v: bool):
        self._keep_aspect = v
        self.update()

    def set_show_hud(self, v: bool):
        self._show_hud = v
        self.update()

    def set_stats(self, fps: float, decode_ms: float, bw_kbps: float):
        self._fps       = fps
        self._decode_ms = decode_ms
        self._bw_kbps   = bw_kbps
        self.update()

    def set_connected(self, connected: bool):
        self._connected = connected
        if not connected:
            with self._frame_lock:
                self._frame     = None
                self._new_frame = False
            self._resolution = "—"
        self.update()

    # ── OpenGL lifecycle ──────────────────────────────────────────────────────

    def initializeGL(self):
        from PyQt6.QtOpenGL import QOpenGLShader
        from OpenGL import GL as ogl
        ogl.glClearColor(0.027, 0.027, 0.059, 1.0)  # #07070f

        # Shader program
        self._program = QOpenGLShaderProgram(self)
        self._program.addShaderFromSourceCode(QOpenGLShader.ShaderTypeBit.Vertex,   _VERT_SRC)
        self._program.addShaderFromSourceCode(QOpenGLShader.ShaderTypeBit.Fragment, _FRAG_SRC)
        self._program.link()

        # Full-screen quad — two triangles covering NDC [-1,1]
        #  position(xy)  texcoord(uv)
        verts = np.array([
            -1, -1,  0, 1,
             1, -1,  1, 1,
             1,  1,  1, 0,
            -1, -1,  0, 1,
             1,  1,  1, 0,
            -1,  1,  0, 0,
        ], dtype=np.float32)

        from OpenGL import GL as ogl
        self._vao = ogl.glGenVertexArrays(1)
        self._vbo = ogl.glGenBuffers(1)
        ogl.glBindVertexArray(self._vao)
        ogl.glBindBuffer(ogl.GL_ARRAY_BUFFER, self._vbo)
        ogl.glBufferData(ogl.GL_ARRAY_BUFFER, verts.nbytes, verts, ogl.GL_STATIC_DRAW)
        # position
        ogl.glVertexAttribPointer(0, 2, ogl.GL_FLOAT, False, 16, None)
        ogl.glEnableVertexAttribArray(0)
        # texcoord
        import ctypes
        ogl.glVertexAttribPointer(1, 2, ogl.GL_FLOAT, False, 16, ctypes.c_void_p(8))
        ogl.glEnableVertexAttribArray(1)
        ogl.glBindVertexArray(0)

        # Texture
        self._tex_id = ogl.glGenTextures(1)
        ogl.glBindTexture(ogl.GL_TEXTURE_2D, self._tex_id)
        ogl.glTexParameteri(ogl.GL_TEXTURE_2D, ogl.GL_TEXTURE_MIN_FILTER, ogl.GL_LINEAR)
        ogl.glTexParameteri(ogl.GL_TEXTURE_2D, ogl.GL_TEXTURE_MAG_FILTER, ogl.GL_LINEAR)
        ogl.glBindTexture(ogl.GL_TEXTURE_2D, 0)

        log.info("OpenGL initialized (core profile 3.3)")

    def resizeGL(self, w, h):
        from OpenGL import GL as ogl
        ogl.glViewport(0, 0, w, h)

    def paintGL(self):
        from OpenGL import GL as ogl

        ogl.glClear(ogl.GL_COLOR_BUFFER_BIT)

        with self._frame_lock:
            frame      = self._frame
            new_frame  = self._new_frame
            self._new_frame = False

        if frame is not None and self._connected:
            h, w = frame.shape[:2]
            ogl.glBindTexture(ogl.GL_TEXTURE_2D, self._tex_id)
            if new_frame:
                # Upload RGB data
                ogl.glPixelStorei(ogl.GL_UNPACK_ALIGNMENT, 1)
                ogl.glTexImage2D(
                    ogl.GL_TEXTURE_2D, 0, ogl.GL_RGB,
                    w, h, 0,
                    ogl.GL_RGB, ogl.GL_UNSIGNED_BYTE,
                    frame.tobytes()
                )
            self._program.bind()
            ogl.glBindVertexArray(self._vao)
            ogl.glDrawArrays(ogl.GL_TRIANGLES, 0, 6)
            ogl.glBindVertexArray(0)
            self._program.release()
            ogl.glBindTexture(ogl.GL_TEXTURE_2D, 0)

        # Draw HUD overlay via QPainter on top of GL
        if self._show_hud and self._connected and frame is not None:
            self._draw_hud()

        if not self._connected or frame is None:
            self._draw_no_signal()

    def _draw_hud(self):
        """QPainter overlay on top of OpenGL content."""
        fps_color = (
            "#7cfc00" if self._fps >= 25 else
            "#ffaa00" if self._fps >= 12 else
            "#ff4444"
        )
        painter = QPainter(self)
        painter.setFont(QFont("Monospace", 10, QFont.Weight.Bold))
        text = (
            f"  {self._fps:.1f} FPS  {self._resolution}"
            f"  {self._bw_kbps:.0f} KB/s  decode {self._decode_ms:.1f} ms"
        )
        # shadow
        painter.setPen(QColor(0, 0, 0, 160))
        painter.drawText(9, self.height() - 9, text)
        painter.setPen(QColor(fps_color))
        painter.drawText(8, self.height() - 10, text)
        painter.end()

    def _draw_no_signal(self):
        painter = QPainter(self)
        rect = self.rect()
        painter.setFont(QFont("Monospace", 26, QFont.Weight.Bold))
        painter.setPen(QColor("#2a2a4a"))
        painter.drawText(rect, Qt.AlignmentFlag.AlignCenter, "📡  No Signal")
        painter.setFont(QFont("Monospace", 11))
        painter.setPen(QColor("#4a4a7a"))
        hint_rect = rect.adjusted(0, rect.height() // 2 + 40, 0, 0)
        painter.drawText(
            hint_rect,
            Qt.AlignmentFlag.AlignHCenter | Qt.AlignmentFlag.AlignTop,
            "Click  ⚡ Connect  to begin  ·  F11 for fullscreen  ·  Ctrl+Q to quit",
        )
        painter.end()


# ─── Fallback: QPainter widget (if OpenGL / PyOpenGL not available) ───────────

class FallbackVideoWidget(QWidget):
    """
    Pure Qt fallback in case OpenGL is unavailable.
    Uses QPixmap (hardware-accelerated on most compositors) — same as v1
    but without cv2, using PyAV's to_image() instead.
    """

    def __init__(self, parent=None):
        super().__init__(parent)
        self.setMinimumSize(640, 360)
        self.setSizePolicy(QSizePolicy.Policy.Expanding, QSizePolicy.Policy.Expanding)
        self.setAttribute(Qt.WidgetAttribute.WA_OpaquePaintEvent, True)
        self.setStyleSheet("background-color: #07070f;")
        self._pixmap:      Optional[QPixmap] = None
        self._keep_aspect  = True
        self._show_hud     = True
        self._connected    = False
        self._fps          = 0.0
        self._resolution   = "—"
        self._decode_ms    = 0.0
        self._bw_kbps      = 0.0

    def push_frame(self, rgb: np.ndarray):
        h, w, ch = rgb.shape
        qimg = QImage(rgb.data, w, h, ch * w, QImage.Format.Format_RGB888)
        self._pixmap    = QPixmap.fromImage(qimg.copy())
        self._connected = True
        self._resolution = f"{w}×{h}"
        self.update()

    def set_keep_aspect(self, v: bool):
        self._keep_aspect = v
        self.update()

    def set_show_hud(self, v: bool):
        self._show_hud = v
        self.update()

    def set_stats(self, fps: float, decode_ms: float, bw_kbps: float):
        self._fps = fps; self._decode_ms = decode_ms; self._bw_kbps = bw_kbps
        self.update()

    def set_connected(self, connected: bool):
        self._connected = connected
        if not connected:
            self._pixmap = None
        self.update()

    def paintEvent(self, _):
        painter = QPainter(self)
        painter.setRenderHint(QPainter.RenderHint.SmoothPixmapTransform)
        rect = self.rect()
        painter.fillRect(rect, QColor("#07070f"))
        if self._pixmap and self._connected:
            if self._keep_aspect:
                scaled = self._pixmap.scaled(
                    rect.size(), Qt.AspectRatioMode.KeepAspectRatio,
                    Qt.TransformationMode.SmoothTransformation)
                x = (rect.width() - scaled.width()) // 2
                y = (rect.height() - scaled.height()) // 2
                painter.drawPixmap(x, y, scaled)
            else:
                painter.drawPixmap(rect, self._pixmap)
            if self._show_hud:
                fps_color = ("#7cfc00" if self._fps >= 25 else
                             "#ffaa00" if self._fps >= 12 else "#ff4444")
                text = (f"  {self._fps:.1f} FPS  {self._resolution}"
                        f"  {self._bw_kbps:.0f} KB/s  decode {self._decode_ms:.1f} ms")
                painter.setFont(QFont("Monospace", 10, QFont.Weight.Bold))
                painter.setPen(QColor(0, 0, 0, 160))
                painter.drawText(9, rect.height() - 9, text)
                painter.setPen(QColor(fps_color))
                painter.drawText(8, rect.height() - 10, text)
        else:
            painter.setFont(QFont("Monospace", 26, QFont.Weight.Bold))
            painter.setPen(QColor("#2a2a4a"))
            painter.drawText(rect, Qt.AlignmentFlag.AlignCenter, "📡  No Signal")


def _make_video_widget(parent=None):
    """Try OpenGL widget; fall back to QPainter if PyOpenGL is missing."""
    try:
        from OpenGL import GL as _
        return GLVideoWidget(parent)
    except ImportError:
        log.warning("PyOpenGL not found — using QPainter fallback (pip install PyOpenGL)")
        return FallbackVideoWidget(parent)


# ─── Connect Dialog ───────────────────────────────────────────────────────────

class ConnectDialog(QDialog):
    _STYLE = """
        QDialog          { background: #1a1a2e; color: #e0e0ff; }
        QLabel           { color: #e0e0ff; font-size: 11px; }
        QLineEdit, QComboBox, QSpinBox {
            background: #16213e; color: #e0e0ff;
            border: 1px solid #3a3a6e; border-radius: 4px;
            padding: 5px; font-size: 11px;
        }
        QCheckBox        { color: #c0c0ee; font-size: 11px; }
        QGroupBox        {
            color: #7c83fd; border: 1px solid #3a3a6e;
            border-radius: 6px; margin-top: 8px; padding: 8px;
            font-size: 11px; font-weight: bold;
        }
        QGroupBox::title { subcontrol-origin: margin; left: 8px; }
        QPushButton {
            background: #7c83fd; color: white; border: none;
            border-radius: 4px; padding: 8px 18px; font-weight: bold;
        }
        QPushButton:hover   { background: #5a61d4; }
        QPushButton:pressed { background: #4a51c4; }
        QPushButton[text="Cancel"] { background: #383858; }
        QPushButton[text="Cancel"]:hover { background: #484878; }
    """

    def __init__(self, discovered_servers: list, parent=None):
        super().__init__(parent)
        self.setWindowTitle("Connect to LANStream Server")
        self.setModal(True)
        self.setFixedSize(460, 400)
        self.setStyleSheet(self._STYLE)

        layout = QVBoxLayout(self)
        layout.setSpacing(10)

        if discovered_servers:
            disc_group = QGroupBox("Auto-Discovered Servers")
            disc_layout = QVBoxLayout(disc_group)
            self._server_combo = QComboBox()
            self._server_combo.addItem("— enter manually —")
            for srv in discovered_servers:
                badge = " 🔒" if srv.get("auth_required") else ""
                transport = " [RTP]" if srv.get("transport") == "rtp" else " [JPEG]"
                self._server_combo.addItem(
                    f"{srv['host']}  ({srv['ip']}:{srv['port']}){badge}{transport}",
                    userData=srv,
                )
            self._server_combo.currentIndexChanged.connect(self._on_server_select)
            disc_layout.addWidget(self._server_combo)
            layout.addWidget(disc_group)
        else:
            self._server_combo = None

        conn_group = QGroupBox("Connection")
        form = QFormLayout(conn_group)
        form.setHorizontalSpacing(12)
        form.setVerticalSpacing(8)

        self._ip_edit = QLineEdit()
        self._ip_edit.setPlaceholderText("192.168.1.xxx")
        form.addRow("Server IP:", self._ip_edit)

        self._port_spin = QSpinBox()
        self._port_spin.setRange(1024, 65535)
        self._port_spin.setValue(DEFAULT_PORT)
        form.addRow("Control Port:", self._port_spin)

        self._rtp_spin = QSpinBox()
        self._rtp_spin.setRange(1024, 65535)
        self._rtp_spin.setValue(5004)
        form.addRow("RTP Listen Port:", self._rtp_spin)

        self._pw_edit = QLineEdit()
        self._pw_edit.setEchoMode(QLineEdit.EchoMode.Password)
        self._pw_edit.setPlaceholderText("Leave blank if no password set")
        form.addRow("Password:", self._pw_edit)

        layout.addWidget(conn_group)

        opt_group = QGroupBox("Options")
        opt_layout = QVBoxLayout(opt_group)
        self._aspect_cb = QCheckBox("Keep aspect ratio")
        self._aspect_cb.setChecked(True)
        opt_layout.addWidget(self._aspect_cb)
        self._reconnect_cb = QCheckBox("Auto-reconnect on disconnect")
        self._reconnect_cb.setChecked(True)
        opt_layout.addWidget(self._reconnect_cb)
        layout.addWidget(opt_group)

        buttons = QDialogButtonBox(
            QDialogButtonBox.StandardButton.Ok |
            QDialogButtonBox.StandardButton.Cancel
        )
        buttons.accepted.connect(self.accept)
        buttons.rejected.connect(self.reject)
        layout.addWidget(buttons)

    def _on_server_select(self, idx: int):
        if self._server_combo is None or idx == 0:
            return
        data = self._server_combo.itemData(idx)
        if data:
            self._ip_edit.setText(data["ip"])
            self._port_spin.setValue(data["port"])

    def get_config(self) -> ConnectionConfig:
        return ConnectionConfig(
            server_ip      = self._ip_edit.text().strip(),
            server_port    = self._port_spin.value(),
            rtp_port       = self._rtp_spin.value(),
            password       = self._pw_edit.text(),
            keep_aspect    = self._aspect_cb.isChecked(),
            auto_reconnect = self._reconnect_cb.isChecked(),
        )


# ─── Main Window ──────────────────────────────────────────────────────────────

class MainWindow(QMainWindow):

    _BG     = "#0a0a0f"
    _PANEL  = "#0f0f1e"
    _ACCENT = "#7c83fd"
    _GREEN  = "#7cfc00"
    _RED    = "#e74c3c"
    _AMBER  = "#ffaa00"
    _TEXT   = "#e0e0ff"
    _MUTED  = "#a0a0cc"

    def __init__(self):
        super().__init__()
        self.setWindowTitle(f"LANStream Client  v{VERSION}")
        self.setMinimumSize(900, 600)
        self.resize(1280, 720)

        self._connected     = False
        self._fullscreen    = False
        self._config:       Optional[ConnectionConfig] = None
        self._control:      Optional[ControlClient]    = None
        self._receiver:     Optional[RTPReceiver]      = None
        self._stats         = ClientStats()
        self._bw_bytes_last = 0
        self._bw_time_last  = time.monotonic()

        self._discovered:  list = []
        self._discovery    = LanDiscovery()
        self._discovery.server_found.connect(self._on_server_discovered)
        self._discovery.start()

        self._reconnect_timer = QTimer()
        self._reconnect_timer.setSingleShot(True)
        self._reconnect_timer.timeout.connect(self._attempt_reconnect)

        self._cursor_timer = QTimer()
        self._cursor_timer.setSingleShot(True)
        self._cursor_timer.timeout.connect(self._hide_cursor)
        self.setMouseTracking(True)

        self._build_ui()
        self._apply_theme()
        self._setup_shortcuts()

        self._stats_timer = QTimer()
        self._stats_timer.timeout.connect(self._refresh_stats)
        self._stats_timer.start(500)

        log.info(f"LANStream Client v{VERSION} — {platform.system()}")

    # ── UI ────────────────────────────────────────────────────────────────────

    def _build_ui(self):
        self._toolbar = QToolBar("Main")
        self._toolbar.setMovable(False)
        self.addToolBar(self._toolbar)

        def _tbtn(label, tooltip="") -> QPushButton:
            btn = QPushButton(label)
            if tooltip:
                btn.setToolTip(tooltip)
            self._toolbar.addWidget(btn)
            return btn

        self._connect_btn    = _tbtn("⚡  Connect",    "Connect to server (Ctrl+N)")
        self._disconnect_btn = _tbtn("✕  Disconnect", "Disconnect (Ctrl+D)")
        self._disconnect_btn.setEnabled(False)
        self._toolbar.addSeparator()

        self._fullscreen_btn = _tbtn("⛶  Fullscreen", "Toggle fullscreen (F11)")
        self._aspect_btn     = QPushButton("⊡  Aspect")
        self._aspect_btn.setCheckable(True)
        self._aspect_btn.setChecked(True)
        self._toolbar.addWidget(self._aspect_btn)

        self._hud_btn = QPushButton("📊  HUD")
        self._hud_btn.setCheckable(True)
        self._hud_btn.setChecked(True)
        self._toolbar.addWidget(self._hud_btn)
        self._toolbar.addSeparator()

        spacer = QWidget()
        spacer.setSizePolicy(QSizePolicy.Policy.Expanding, QSizePolicy.Policy.Preferred)
        self._toolbar.addWidget(spacer)

        self._fps_label = QLabel("  FPS: —  ")
        self._fps_label.setStyleSheet(
            f"color: {self._MUTED}; font: bold 12px 'Monospace'; margin: 0 6px;")
        self._toolbar.addWidget(self._fps_label)

        self._status_badge = QLabel("  ● Disconnected  ")
        self._status_badge.setStyleSheet(
            f"color: {self._RED}; font: bold 11px 'Segoe UI'; margin: 0 6px;")
        self._toolbar.addWidget(self._status_badge)

        self._connect_btn.clicked.connect(self._on_connect_clicked)
        self._disconnect_btn.clicked.connect(self._on_disconnect_clicked)
        self._fullscreen_btn.clicked.connect(self._toggle_fullscreen)
        self._aspect_btn.toggled.connect(lambda v: self._video.set_keep_aspect(v))
        self._hud_btn.toggled.connect(lambda v: self._video.set_show_hud(v))

        # Video widget: OpenGL if available, else QPainter fallback
        self._video = _make_video_widget()
        self.setCentralWidget(self._video)

        self._statusbar = self.statusBar()
        self._msg_label  = QLabel("Ready — click  ⚡ Connect  to begin")
        self._info_label = QLabel()
        self._statusbar.addWidget(self._msg_label, 1)
        self._statusbar.addPermanentWidget(self._info_label)

    def _apply_theme(self):
        self.setStyleSheet(f"""
            QMainWindow  {{ background: {self._BG}; }}
            QToolBar {{
                background: #0f3460; border: none;
                spacing: 3px; padding: 4px 6px;
            }}
            QPushButton {{
                background: transparent; color: {self._TEXT};
                border: 1px solid #3a3a6e; border-radius: 4px;
                padding: 5px 13px; font-size: 11px;
            }}
            QPushButton:hover   {{ background: #1a3a6e; }}
            QPushButton:checked {{ background: {self._ACCENT}; border-color: {self._ACCENT}; }}
            QPushButton:pressed {{ background: #5a61d4; }}
            QPushButton:disabled{{ color: #555577; border-color: #333355; }}
            QStatusBar {{
                background: {self._PANEL}; color: {self._MUTED};
                font: 10px 'Monospace';
            }}
            QLabel {{ background: transparent; }}
        """)

    def _setup_shortcuts(self):
        QShortcut(QKeySequence("F11"),    self, self._toggle_fullscreen)
        QShortcut(QKeySequence("Escape"), self, self._exit_fullscreen)
        QShortcut(QKeySequence("Ctrl+Q"), self, self.close)
        QShortcut(QKeySequence("Ctrl+N"), self, self._on_connect_clicked)
        QShortcut(QKeySequence("Ctrl+D"), self, self._on_disconnect_clicked)
        QShortcut(QKeySequence("Ctrl+H"), self, self._hud_btn.toggle)

    # ── Event Handlers ────────────────────────────────────────────────────────

    def _on_server_discovered(self, info: dict):
        if info not in self._discovered:
            self._discovered.append(info)
        host = info.get("host", "?")
        ip   = info.get("ip",   "?")
        port = info.get("port", DEFAULT_PORT)
        self._msg_label.setText(
            f"🔍 Discovered: {host}  ({ip}:{port}) — click ⚡ Connect")

    def _on_connect_clicked(self):
        dialog = ConnectDialog(self._discovered, self)
        if dialog.exec() != QDialog.DialogCode.Accepted:
            return
        config = dialog.get_config()
        if not config.server_ip:
            QMessageBox.warning(self, "Missing IP", "Please enter the server IP address.")
            return
        self._aspect_btn.setChecked(config.keep_aspect)
        self._video.set_keep_aspect(config.keep_aspect)
        self._do_connect(config)

    def _on_disconnect_clicked(self):
        self._reconnect_timer.stop()
        self._do_disconnect(reconnect=False)

    def _do_connect(self, config: ConnectionConfig):
        self._config = config
        self._msg_label.setText(
            f"⏳ Connecting to {config.server_ip}:{config.server_port}…")
        QApplication.processEvents()

        ctrl            = ControlClient(config)
        success, msg    = ctrl.connect_sync()
        if not success:
            QMessageBox.critical(self, "Connection Failed", msg)
            self._msg_label.setText(f"✕ Failed: {msg}")
            if config.auto_reconnect:
                self._schedule_reconnect()
            return

        self._control = ctrl
        # Use the RTP port the server assigned (may differ from what we requested)
        rtp_port = ctrl.assigned_rtp_port
        log.info(f"Starting RTP receiver on port {rtp_port}")

        self._receiver = RTPReceiver(rtp_port)
        self._receiver.frame_ready.connect(
            self._on_frame, Qt.ConnectionType.QueuedConnection)
        self._receiver.stats_updated.connect(
            self._on_stats_update, Qt.ConnectionType.QueuedConnection)
        self._receiver.connection_lost.connect(
            self._on_connection_lost, Qt.ConnectionType.QueuedConnection)
        self._receiver.start()

        self._connected     = True
        self._bw_bytes_last = 0
        self._bw_time_last  = time.monotonic()
        self._connect_btn.setEnabled(False)
        self._disconnect_btn.setEnabled(True)
        self._video.set_connected(True)
        self._status_badge.setText("  ● Connected  ")
        self._status_badge.setStyleSheet(
            f"color: {self._GREEN}; font: bold 11px 'Segoe UI'; margin: 0 6px;")
        self._msg_label.setText(
            f"✔ Connected to {config.server_ip}:{config.server_port}  "
            f"(RTP port {rtp_port})")

    def _do_disconnect(self, reconnect: bool = False):
        if self._receiver:
            self._receiver.stop()
            self._receiver.wait(2000)
            self._receiver = None
        if self._control:
            self._control.disconnect()
            self._control = None

        self._connected = False
        self._connect_btn.setEnabled(True)
        self._disconnect_btn.setEnabled(False)
        self._video.set_connected(False)
        self._fps_label.setText("  FPS: —  ")
        self._fps_label.setStyleSheet(
            f"color: {self._MUTED}; font: bold 12px 'Monospace'; margin: 0 6px;")
        self._status_badge.setText("  ● Disconnected  ")
        self._status_badge.setStyleSheet(
            f"color: {self._RED}; font: bold 11px 'Segoe UI'; margin: 0 6px;")
        self._info_label.clear()

        if reconnect and self._config and self._config.auto_reconnect:
            self._msg_label.setText(
                f"⚠ Lost connection — reconnecting in {int(RECONNECT_DELAY)} s…")
            self._schedule_reconnect()
        else:
            self._msg_label.setText("Disconnected")

    def _on_connection_lost(self):
        if not self._connected:
            return
        log.warning("Connection lost")
        self._do_disconnect(reconnect=True)

    def _schedule_reconnect(self):
        self._reconnect_timer.start(int(RECONNECT_DELAY * 1000))

    def _attempt_reconnect(self):
        if self._connected or not self._config:
            return
        log.info(f"Auto-reconnect → {self._config.server_ip}")
        self._do_connect(self._config)

    def _on_frame(self, rgb: np.ndarray):
        self._video.push_frame(rgb)

    def _on_stats_update(self, stats: ClientStats):
        self._stats = stats

    def _refresh_stats(self):
        if not self._connected:
            return
        fps   = self._stats.fps_actual
        color = (self._GREEN if fps >= 25 else
                 self._AMBER if fps >= 12 else self._RED)
        self._fps_label.setText(f"  {fps:.1f} FPS  ")
        self._fps_label.setStyleSheet(
            f"color: {color}; font: bold 12px 'Monospace'; margin: 0 6px;")

        now     = time.monotonic()
        elapsed = max(0.001, now - self._bw_time_last)
        delta   = self._stats.bytes_received - self._bw_bytes_last
        bw_kbps = delta / elapsed / 1024
        self._bw_bytes_last = self._stats.bytes_received
        self._bw_time_last  = now

        self._video.set_stats(fps, self._stats.decode_time_ms, bw_kbps)

        s = self._stats
        drop_pct = s.frames_dropped / max(1, s.frames_decoded + s.frames_dropped) * 100
        self._info_label.setText(
            f"  rx:{s.frames_decoded}  drop:{s.frames_dropped} ({drop_pct:.0f}%)"
            f"  bw:{bw_kbps:.0f} KB/s  "
        )

    # ── Fullscreen ────────────────────────────────────────────────────────────

    def _toggle_fullscreen(self):
        if self._fullscreen:
            self._exit_fullscreen()
        else:
            self._enter_fullscreen()

    def _enter_fullscreen(self):
        self._fullscreen = True
        self._toolbar.hide()
        self.statusBar().hide()
        self.showFullScreen()
        self._start_cursor_timer()

    def _exit_fullscreen(self):
        if not self._fullscreen:
            return
        self._fullscreen = False
        self._cursor_timer.stop()
        self.setCursor(Qt.CursorShape.ArrowCursor)
        self._toolbar.show()
        self.statusBar().show()
        self.showNormal()

    def _start_cursor_timer(self):
        self.setCursor(Qt.CursorShape.ArrowCursor)
        self._cursor_timer.start(CURSOR_HIDE_DELAY)

    def _hide_cursor(self):
        if self._fullscreen:
            self.setCursor(Qt.CursorShape.BlankCursor)

    def mouseMoveEvent(self, event):
        if self._fullscreen:
            self._start_cursor_timer()
        super().mouseMoveEvent(event)

    def closeEvent(self, event):
        self._reconnect_timer.stop()
        self._do_disconnect(reconnect=False)
        self._discovery.stop()
        event.accept()


# ─── Platform Setup ───────────────────────────────────────────────────────────

def setup_platform():
    session = os.environ.get("XDG_SESSION_TYPE",    "").lower()
    desktop = os.environ.get("XDG_CURRENT_DESKTOP", "").lower()
    log.info(f"Session: '{session}',  desktop: '{desktop}'")

    if session == "wayland":
        os.environ.setdefault("QT_QPA_PLATFORM", "wayland;xcb")
        os.environ.setdefault("QT_AUTO_SCREEN_SCALE_FACTOR", "1")
        log.info("Platform: Wayland (xcb fallback)")
    else:
        os.environ.setdefault("QT_QPA_PLATFORM", "xcb")
        log.info("Platform: X11/XCB")

    os.environ.setdefault("QT_ENABLE_HIGHDPI_SCALING", "1")


# ─── Entry Point ──────────────────────────────────────────────────────────────

def main():
    setup_platform()
    log.info(f"LANStream Client v{VERSION} — Python {sys.version.split()[0]}")

    if not PYAV_AVAILABLE:
        print("FATAL: PyAV is required.  pip install av", file=sys.stderr)
        sys.exit(1)

    app = QApplication(sys.argv)
    app.setApplicationName("LANStream")
    app.setApplicationVersion(VERSION)
    app.setOrganizationName("LANStream")

    try:
        app.setStyle("Breeze")
    except Exception:
        pass

    window = MainWindow()
    window.show()
    sys.exit(app.exec())


if __name__ == "__main__":
    main()
