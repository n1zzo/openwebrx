"""
HostAudioCapture — captures PCM audio from an ALSA device,
encodes it as ADPCM (matching OpenWebRX+ default audio_compression),
and forwards it to subscribed connections via write_dsp_data().

Install:
  host:      /opt/openwebrx/owrx-patch/hostcapture.py
  container: /usr/lib/python3/dist-packages/owrx/hostcapture.py
"""

import subprocess
import threading
import logging

from pycsdr.modules import Buffer, AdpcmEncoder
from pycsdr.types import Format

logger = logging.getLogger(__name__)


class HostAudioCapture:
    """
    Singleton per server: un solo processo arecord, N subscriber (connessioni).
    Ogni subscriber riceve frames ADPCM pronti per write_dsp_data().
    """

    _instance      = None
    _instance_lock = threading.Lock()

    @classmethod
    def get_shared(cls, device: str = "plughw:1,0", rate: int = 48000):
        with cls._instance_lock:
            if cls._instance is None or not cls._instance.running:
                cls._instance = cls(device=device, rate=rate)
                cls._instance.start()
            return cls._instance

    @classmethod
    def stop_shared(cls):
        with cls._instance_lock:
            if cls._instance is not None:
                cls._instance.stop()
                cls._instance = None

    # ------------------------------------------------------------------

    def __init__(self, device: str = "plughw:1,0", rate: int = 48000, chunk_ms: int = 20):
        self.device     = device
        self.rate       = rate
        self.chunk_ms   = chunk_ms
        # S16_LE mono: 2 bytes/sample
        self.chunk_size = int(rate * chunk_ms / 1000) * 2

        self.running    = False
        self.proc       = None
        self.thread     = None

        # pycsdr ADPCM pipeline
        self._in_buf    = None
        self._encoder   = None
        self._out_buf   = None
        self._reader    = None

        # Subscribers: { conn_id (int) -> write_dsp_data (callable) }
        self._subscribers      = {}
        self._subscribers_lock = threading.Lock()

    # ------------------------------------------------------------------
    # Lifecycle
    # ------------------------------------------------------------------

    def start(self):
        if self.running:
            return

        # Build pycsdr ADPCM pipeline
        self._in_buf  = Buffer(Format.SHORT)
        self._encoder = AdpcmEncoder(sync=True)
        self._out_buf = Buffer(Format.CHAR)
        self._encoder.setReader(self._in_buf.getReader())
        self._encoder.setWriter(self._out_buf)
        self._reader  = self._out_buf.getReader()

        # Start arecord
        cmd = [
            "arecord",
            "-D", self.device,
            "-f", "S16_LE",
            "-c", "1",
            "-r", str(self.rate),
            "-t", "raw",
            "--buffer-time", "50000",
            "--period-time", "10000",
        ]
        logger.info("[HostAudioCapture] starting capture: %s", " ".join(cmd))
        self.proc    = subprocess.Popen(cmd, stdout=subprocess.PIPE, bufsize=0)
        self.running = True

        # Writer thread: arecord → pycsdr buffer
        self._write_thread = threading.Thread(
            target=self._write_pump,
            daemon=True,
            name="HostAudioCapture-write",
        )
        self._write_thread.start()

        # Reader thread: pycsdr ADPCM output → subscribers
        self._read_thread = threading.Thread(
            target=self._read_pump,
            daemon=True,
            name="HostAudioCapture-read",
        )
        self._read_thread.start()

        logger.info("[HostAudioCapture] started (device=%s, rate=%d, chunk=%dms)",
                    self.device, self.rate, self.chunk_ms)

    def stop(self):
        logger.info("[HostAudioCapture] stopping")
        self.running = False
        if self._reader:
            try:
                self._reader.stop()
            except Exception:
                pass
        if self.proc:
            try:
                self.proc.terminate()
            except Exception:
                pass
            self.proc = None

    # ------------------------------------------------------------------
    # Subscriber management
    # ------------------------------------------------------------------

    def subscribe(self, conn_id: int, write_fn):
        """Register a connection to receive REALTIME audio frames."""
        with self._subscribers_lock:
            self._subscribers[conn_id] = write_fn
        logger.info("[HostAudioCapture] +subscriber %d (total: %d)",
                    conn_id, len(self._subscribers))

    def unsubscribe(self, conn_id: int):
        """Unregister a connection. Stops capture when last subscriber leaves."""
        with self._subscribers_lock:
            self._subscribers.pop(conn_id, None)
            remaining = len(self._subscribers)
        logger.info("[HostAudioCapture] -subscriber %d (total: %d)",
                    conn_id, remaining)
        if remaining == 0:
            logger.info("[HostAudioCapture] no subscribers, stopping")
            self.stop()
            with self.__class__._instance_lock:
                self.__class__._instance = None

    # ------------------------------------------------------------------
    # Internal pump threads
    # ------------------------------------------------------------------

    def _write_pump(self):
        """Read raw PCM from arecord and write into pycsdr Buffer(SHORT)."""
        logger.debug("[HostAudioCapture] write pump started")
        try:
            while self.running and self.proc and self.proc.stdout:
                data = self.proc.stdout.read(self.chunk_size)
                if not data:
                    logger.warning("[HostAudioCapture] arecord EOF")
                    break
                self._in_buf.write(data)
        except Exception:
            logger.exception("[HostAudioCapture] write pump error")
        logger.debug("[HostAudioCapture] write pump stopped")

    def _read_pump(self):
        """Read ADPCM frames from pycsdr and dispatch to subscribers."""
        logger.debug("[HostAudioCapture] read pump started")
        try:
            chunk_count = 0
            while self.running:
                data = self._reader.read()
                if data is None or not self.running:
                    break
                chunk_count += 1
                # Log primi 5 chunk per confermare il flusso
                if chunk_count <= 5:
                    logger.info("[HostAudioCapture] chunk #%d: %d bytes", chunk_count, len(data))
                with self._subscribers_lock:
                    targets = list(self._subscribers.items())
                for conn_id, write_fn in targets:
                    try:
                        write_fn(data)
                    except Exception:
                        logger.exception("[HostAudioCapture] error writing to conn %d", conn_id)
        except Exception:
            logger.exception("[HostAudioCapture] read pump error")
        logger.debug("[HostAudioCapture] read pump stopped")
