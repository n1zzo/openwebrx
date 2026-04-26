"""
webrtc_audio — WebRTC audio bridge for OpenWebRX+ REALTIME mode.

Provides low-latency bidirectional audio via aiortc (v1.4.0, Debian 12):
  - Server→Browser: HostAudioTrack reads from ALSA (arecord) and delivers
    Opus-encoded audio over UDP/SRTP.
  - Browser→Server: incoming mic track is consumed (drained for now;
    future: pipe to radio TX via PTT).

Signaling is carried over the existing OWRX+ WebSocket.

Install:
  host:      /opt/openwebrx/openwebrx-patch/webrtc_audio.py
  container: /usr/lib/python3/dist-packages/owrx/webrtc_audio.py
"""

import asyncio
import ctypes
import ctypes.util
import fractions
import logging
import subprocess
import threading
import time

import av
from aiortc import RTCPeerConnection, RTCSessionDescription
from aiortc.sdp import candidate_from_sdp
from aiortc.mediastreams import MediaStreamTrack

logger = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# Patch aiortc's Opus encoder: switch from VOIP to AUDIO application mode.
# VOIP mode applies aggressive noise suppression & VAD designed for speech,
# which badly distorts radio audio (SSB, CW, AM, digital modes).
# AUDIO mode preserves the full signal faithfully.
# ---------------------------------------------------------------------------

_OPUS_SET_APPLICATION = 4000
_OPUS_APPLICATION_AUDIO = 2049

try:
    _libopus_path = ctypes.util.find_library("opus")
    _libopus = ctypes.cdll.LoadLibrary(_libopus_path) if _libopus_path else None
except Exception:
    _libopus = None

if _libopus is not None:
    from aiortc.codecs.opus import OpusEncoder, ffi as _opus_ffi

    _orig_opus_init = OpusEncoder.__init__

    def _patched_opus_init(self):
        _orig_opus_init(self)
        try:
            ptr = int(_opus_ffi.cast("uintptr_t", self.encoder))
            _libopus.opus_encoder_ctl(
                ctypes.c_void_p(ptr), _OPUS_SET_APPLICATION,
                ctypes.c_int(_OPUS_APPLICATION_AUDIO)
            )
            logger.info("[webrtc_audio] Opus encoder set to AUDIO mode")
        except Exception:
            logger.warning("[webrtc_audio] failed to set Opus encoder mode")

    OpusEncoder.__init__ = _patched_opus_init
    logger.info("[webrtc_audio] OpusEncoder monkey-patch installed")
else:
    logger.warning("[webrtc_audio] libopus not found, cannot patch encoder mode")

# ---------------------------------------------------------------------------
# Shared asyncio event loop running in a dedicated daemon thread.
# All aiortc operations are dispatched here.
# ---------------------------------------------------------------------------

_loop = None
_loop_lock = threading.Lock()


def _get_loop():
    """Return the shared asyncio loop, starting the daemon thread if needed."""
    global _loop
    with _loop_lock:
        if _loop is None or not _loop.is_running():
            ready = threading.Event()

            def _run():
                global _loop
                _loop = asyncio.new_event_loop()
                asyncio.set_event_loop(_loop)
                ready.set()
                _loop.run_forever()

            t = threading.Thread(target=_run, daemon=True, name="webrtc-asyncio")
            t.start()
            ready.wait(timeout=5)
            if _loop is None:
                raise RuntimeError("Failed to start asyncio loop for WebRTC")
            logger.info("[webrtc_audio] asyncio loop started on thread %s", t.name)
    return _loop


def run_coroutine_sync(coro, timeout=10):
    """Submit a coroutine to the shared loop and block until it completes."""
    loop = _get_loop()
    future = asyncio.run_coroutine_threadsafe(coro, loop)
    return future.result(timeout=timeout)


# ---------------------------------------------------------------------------
# HostAudioTrack — custom MediaStreamTrack fed from arecord
# ---------------------------------------------------------------------------

class HostAudioTrack(MediaStreamTrack):
    """
    Audio track that captures from an ALSA device via arecord and delivers
    20ms Opus frames to the WebRTC peer connection.

    Each track spawns its own arecord process (plughw supports concurrent
    readers) so it is independent of the ADPCM-based HostAudioCapture.
    """
    kind = "audio"

    def __init__(self, device="plughw:1,0", rate=48000, channels=1):
        super().__init__()
        self.device = device
        self.rate = rate
        self.channels = channels
        # 20ms of audio at the given sample rate
        self.samples_per_frame = int(rate * 20 / 1000)  # 960 at 48kHz
        # S16_LE mono: 2 bytes per sample per channel
        self.bytes_per_frame = self.samples_per_frame * channels * 2
        self._time_base = fractions.Fraction(1, rate)
        self._proc = None
        self._start_time = None
        self._frame_count = 0
        self._loop = _get_loop()
        self._start_arecord()

    def _start_arecord(self):
        """Launch the arecord subprocess."""
        # Use buffer-time/period-time (microseconds) for low latency.
        # 20ms buffer / 5ms period minimizes capture latency while
        # remaining stable on plughw devices.
        cmd = [
            "arecord",
            "-D", self.device,
            "-f", "S16_LE",
            "-c", str(self.channels),
            "-r", str(self.rate),
            "-t", "raw",
            "--buffer-time", "20000",
            "--period-time", "5000",
        ]
        logger.info("[HostAudioTrack] starting: %s", " ".join(cmd))
        self._proc = subprocess.Popen(
            cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE, bufsize=0
        )

    def _read_exact(self, n):
        """Read exactly n bytes from arecord stdout, looping on partial reads."""
        buf = b""
        while len(buf) < n:
            chunk = self._proc.stdout.read(n - len(buf))
            if not chunk:
                return buf  # EOF
            buf += chunk
        return buf

    async def recv(self):
        """
        Called by aiortc to get the next audio frame.
        Reads exactly one 20ms chunk from arecord via run_in_executor
        to avoid blocking the asyncio loop.
        """
        if self._proc is None or self._proc.poll() is not None:
            # Log stderr for diagnostics
            stderr_msg = ""
            if self._proc is not None and self._proc.stderr:
                try:
                    stderr_msg = self._proc.stderr.read(4096).decode(errors="replace")
                except Exception:
                    pass
            raise Exception("arecord not running; stderr: " + stderr_msg)

        # Read one frame's worth of raw PCM in a thread
        data = await self._loop.run_in_executor(
            None, self._read_exact, self.bytes_per_frame
        )
        if not data or len(data) < self.bytes_per_frame:
            stderr_msg = ""
            if self._proc is not None and self._proc.stderr:
                try:
                    stderr_msg = self._proc.stderr.read(4096).decode(errors="replace")
                except Exception:
                    pass
            raise Exception(
                "arecord EOF or short read (got %d/%d); stderr: %s"
                % (len(data) if data else 0, self.bytes_per_frame, stderr_msg)
            )

        # Build av.AudioFrame
        frame = av.AudioFrame(
            format="s16", layout="mono", samples=self.samples_per_frame
        )
        frame.planes[0].update(data)
        frame.sample_rate = self.rate
        frame.time_base = self._time_base

        # Monotonic PTS — start at 0, then 960, 1920, ...
        if self._start_time is None:
            self._start_time = time.monotonic()
        frame.pts = self._frame_count * self.samples_per_frame
        self._frame_count += 1

        return frame

    def stop(self):
        """Stop the arecord process and the track."""
        super().stop()
        if self._proc is not None:
            try:
                self._proc.terminate()
                self._proc.wait(timeout=2)
            except Exception:
                try:
                    self._proc.kill()
                except Exception:
                    pass
            self._proc = None
            logger.info("[HostAudioTrack] stopped arecord")


# ---------------------------------------------------------------------------
# WebRtcSession — per-client peer connection lifecycle
# ---------------------------------------------------------------------------

class WebRtcSession:
    """
    Manages one RTCPeerConnection for a single OWRX+ client.

    Usage (from connection.py, called from OWRX+ receiver thread):
      session = WebRtcSession(send_fn, device, rate)
      answer_sdp = session.handle_offer_sync(offer_sdp)
      # ... later ...
      session.add_ice_candidate_sync(candidate_dict)
      # ... on mode switch or disconnect ...
      session.close_sync()
    """

    def __init__(self, send_fn, device="plughw:1,0", rate=48000):
        """
        Args:
            send_fn: callable(dict) — sends a JSON message to the browser
                     via the OWRX+ WebSocket (e.g. self.send from Client).
            device:  ALSA device string for arecord.
            rate:    sample rate for capture.
        """
        self._send_fn = send_fn
        self._device = device
        self._rate = rate
        self._pc = None
        self._audio_track = None
        self._closed = False

    def handle_offer_sync(self, offer_sdp, timeout=10):
        """
        Process a WebRTC offer from the browser and return the answer SDP.
        Blocks the calling thread.
        """
        return run_coroutine_sync(self._handle_offer(offer_sdp), timeout=timeout)

    def add_ice_candidate_sync(self, candidate_dict, timeout=5):
        """Add a trickle ICE candidate. Blocks the calling thread."""
        return run_coroutine_sync(
            self._add_ice_candidate(candidate_dict), timeout=timeout
        )

    def close_sync(self, timeout=5):
        """Tear down the peer connection. Blocks the calling thread."""
        if self._closed:
            return
        self._closed = True
        try:
            run_coroutine_sync(self._close(), timeout=timeout)
        except Exception:
            logger.exception("[WebRtcSession] error during close")

    # -- async internals ----------------------------------------------------

    async def _handle_offer(self, offer_sdp):
        """Create PC, add host audio track, process offer, return answer."""
        self._pc = RTCPeerConnection()
        pc = self._pc

        # Create and add the host audio track
        self._audio_track = HostAudioTrack(
            device=self._device, rate=self._rate
        )
        pc.addTrack(self._audio_track)
        logger.info("[WebRtcSession] added HostAudioTrack to peer connection")

        # Handle incoming tracks (browser microphone — drain for now)
        @pc.on("track")
        async def on_track(track):
            logger.info("[WebRtcSession] received remote track: kind=%s", track.kind)
            # Drain frames to keep the connection alive
            while True:
                try:
                    await track.recv()
                except Exception:
                    break

        # Log connection state changes
        @pc.on("connectionstatechange")
        async def on_connectionstatechange():
            logger.info(
                "[WebRtcSession] connection state: %s", pc.connectionState
            )
            if pc.connectionState in ("failed", "closed"):
                await self._close()

        # Set remote description (the offer)
        offer = RTCSessionDescription(sdp=offer_sdp, type="offer")
        await pc.setRemoteDescription(offer)

        # Create and set local description (the answer)
        # In aiortc v1.4, ICE gathering completes during createAnswer/
        # setLocalDescription — all candidates are included in the SDP.
        answer = await pc.createAnswer()
        await pc.setLocalDescription(answer)

        logger.info("[WebRtcSession] answer created, SDP length=%d", len(answer.sdp))
        return pc.localDescription.sdp

    async def _add_ice_candidate(self, candidate_dict):
        """Add a trickle ICE candidate from the browser."""
        if self._pc is None:
            logger.warning("[WebRtcSession] no PC for ICE candidate")
            return
        candidate_str = candidate_dict.get("candidate", "")
        if not candidate_str:
            return  # end-of-candidates signal

        # Strip "candidate:" prefix if present (browser sends it)
        if candidate_str.startswith("candidate:"):
            candidate_str = candidate_str[len("candidate:"):]

        # Parse the SDP candidate string into an RTCIceCandidate dataclass
        candidate = candidate_from_sdp(candidate_str)
        candidate.sdpMid = candidate_dict.get("sdpMid")
        candidate.sdpMLineIndex = candidate_dict.get("sdpMLineIndex")

        await self._pc.addIceCandidate(candidate)
        logger.debug("[WebRtcSession] added ICE candidate")

    async def _close(self):
        """Stop audio track and close peer connection.

        Safe to call multiple times (from close_sync and connectionstatechange).
        """
        # Grab references and clear them atomically to prevent double-close
        track = self._audio_track
        pc = self._pc
        self._audio_track = None
        self._pc = None

        if track is not None:
            track.stop()
        if pc is not None:
            await pc.close()
        if track is not None or pc is not None:
            logger.info("[WebRtcSession] closed")
