"""
IQ Subband Extractor — streams a narrow I/Q slice to browser clients.

Per-client: Shift → FirDecimate → Convert(COMPLEX_SHORT) → callback.
The browser computes its own high-resolution FFT on the subband for a
crisp waterfall when zoomed in.

Wire format: WebSocket byte 0x05 + raw COMPLEX_SHORT samples.
"""

import threading
import logging
import math

from pycsdr.modules import Shift, FirDecimate, FractionalDecimator, Convert, Buffer
from pycsdr.types import Format

logger = logging.getLogger(__name__)

# Safety limits
MAX_IQ_STREAMS = 2
MAX_IQ_BW = 500_000   # Hz
MIN_IQ_BW = 10_000    # Hz

_active_streams_lock = threading.Lock()
_active_streams = 0


class IqSubbandExtractor:
    """Extract a narrow I/Q subband from the SDR source and deliver
    COMPLEX_SHORT chunks to a callback (one FFT frame per call)."""

    def __init__(self, sdr_source, center_offset_hz, visible_bw_hz,
                 fft_size, callback):
        """
        Args:
            sdr_source:        SdrSource instance (provides getBuffer(), getProps())
            center_offset_hz:  offset from SDR center freq to visible center (Hz)
            visible_bw_hz:     visible bandwidth (Hz), clamped to limits
            fft_size:          FFT size for chunk sizing (e.g. 4096)
            callback:          fn(bytes) called with each COMPLEX_SHORT chunk
        """
        global _active_streams
        with _active_streams_lock:
            if _active_streams >= MAX_IQ_STREAMS:
                raise RuntimeError(
                    f"IQ stream limit reached ({MAX_IQ_STREAMS})")
            _active_streams += 1

        self._sdr_source = sdr_source
        self._fft_size = fft_size
        self._callback = callback
        self._running = False
        self._pump_thread = None
        self._reader = None
        self._lock = threading.Lock()

        # Build the DSP chain
        props = sdr_source.getProps()
        self._input_rate = props["samp_rate"]
        self._center_freq = props["center_freq"]

        visible_bw_hz = max(MIN_IQ_BW, min(MAX_IQ_BW, visible_bw_hz))
        self._visible_bw = visible_bw_hz
        self._center_offset = center_offset_hz

        self._shift = Shift(0.0)
        self._update_shift(center_offset_hz)

        self._output_rate = visible_bw_hz
        self._decimation_chain = self._build_decimation(
            self._input_rate, visible_bw_hz)
        self._convert = Convert(Format.COMPLEX_FLOAT, Format.COMPLEX_SHORT)

        # Output buffer where COMPLEX_SHORT samples land
        self._out_buffer = Buffer(Format.COMPLEX_SHORT)
        self._convert.setWriter(self._out_buffer)

        # Wire: Shift → Decimation → Convert
        # Shift output → decimation input
        shift_out = Buffer(Format.COMPLEX_FLOAT)
        self._shift.setWriter(shift_out)
        self._decimation_chain.setReader(shift_out.getReader())

        # Decimation output → Convert input
        dec_out = Buffer(Format.COMPLEX_FLOAT)
        self._decimation_chain.setWriter(dec_out)
        self._convert.setReader(dec_out.getReader())

        # Chunk size: target ~20 WebSocket messages/sec.  Too many small
        # messages (e.g. 265/sec at 136 kHz with 2048-byte chunks) floods
        # the WebSocket and causes the connection to drop.  Too few means
        # stale spectra on the client.  Dynamic sizing keeps it balanced.
        # COMPLEX_SHORT = 4 bytes/sample.
        TARGET_MSG_SEC = 20
        samples_per_chunk = max(512, min(fft_size,
                                         visible_bw_hz // TARGET_MSG_SEC))
        self._chunk_bytes = samples_per_chunk * 4

        logger.info("[iq_stream] extractor created: offset=%d Hz, bw=%d Hz, "
                     "input_rate=%d, fft=%d",
                     center_offset_hz, visible_bw_hz,
                     self._input_rate, fft_size)

    def _update_shift(self, offset_hz):
        """Set shift rate as fraction of input sample rate."""
        rate = -offset_hz / self._input_rate
        self._shift.setRate(rate)

    def _build_decimation(self, input_rate, output_rate):
        """Build FirDecimate + optional FractionalDecimator chain."""
        if output_rate >= input_rate:
            # No decimation needed — passthrough with identity decimation
            output_rate = input_rate

        d = input_rate / output_rate
        d_int = max(1, int(d))
        d_frac = float(input_rate / d_int) / output_rate

        transition = 0.15 * (output_rate / float(input_rate))
        cutoff = 0.5 * d_int / (input_rate / output_rate) if output_rate < input_rate else 0.5

        workers = [FirDecimate(d_int, transition, cutoff)]
        if abs(d_frac - 1.0) > 0.001:
            workers.append(
                FractionalDecimator(Format.COMPLEX_FLOAT, d_frac))

        # If single worker, return it directly; otherwise build a mini-chain
        if len(workers) == 1:
            return workers[0]

        from csdr.chain import Chain
        return Chain(workers)

    def start(self):
        """Connect to SDR source buffer and start the pump thread."""
        with self._lock:
            if self._running:
                return
            self._running = True

        # Connect shift input to SDR I/Q buffer
        self._reader = self._sdr_source.getBuffer().getReader()
        self._shift.setReader(self._reader)

        # Start pump thread to read COMPLEX_SHORT output
        self._out_reader = self._out_buffer.getReader()
        self._pump_thread = threading.Thread(
            target=self._pump, name="iq_stream_pump", daemon=True)
        self._pump_thread.start()

        logger.info("[iq_stream] extractor started")

    def _pump(self):
        """Read COMPLEX_SHORT chunks and deliver to callback."""
        accum = b""
        while self._running:
            try:
                data = self._out_reader.read()
                if data is None or len(data) == 0:
                    break
                accum += bytes(data)
                # Deliver full FFT frames
                while len(accum) >= self._chunk_bytes:
                    chunk = accum[:self._chunk_bytes]
                    accum = accum[self._chunk_bytes:]
                    try:
                        self._callback(chunk)
                    except Exception:
                        logger.exception("[iq_stream] callback error")
                        self._running = False
                        break
            except Exception:
                if self._running:
                    logger.exception("[iq_stream] pump error")
                break

        logger.info("[iq_stream] pump thread exiting")

    def stop(self):
        """Stop the pump and release resources."""
        global _active_streams
        with self._lock:
            if not self._running:
                return
            self._running = False

        # Stop the chain components
        try:
            self._shift.stop()
        except Exception:
            pass
        try:
            if hasattr(self._decimation_chain, 'stop'):
                self._decimation_chain.stop()
        except Exception:
            pass
        try:
            self._convert.stop()
        except Exception:
            pass

        if self._pump_thread is not None:
            self._pump_thread.join(timeout=2.0)
            self._pump_thread = None

        with _active_streams_lock:
            _active_streams = max(0, _active_streams - 1)

        logger.info("[iq_stream] extractor stopped")

    def retune(self, center_offset_hz, visible_bw_hz):
        """Live retune: pan updates Shift instantly, BW changes rebuild
        decimation (brief ~50ms gap)."""
        visible_bw_hz = max(MIN_IQ_BW, min(MAX_IQ_BW, visible_bw_hz))

        # Pan: just update shift rate (instant, no gap)
        if center_offset_hz != self._center_offset:
            self._center_offset = center_offset_hz
            self._update_shift(center_offset_hz)

        # Zoom: rebuild decimation if BW changed significantly (>5%)
        if abs(visible_bw_hz - self._visible_bw) / self._visible_bw > 0.05:
            self._visible_bw = visible_bw_hz
            self._output_rate = visible_bw_hz

            # Rebuild decimation chain in place
            new_dec = self._build_decimation(self._input_rate, visible_bw_hz)

            # Rewire: shift → new_dec → convert
            shift_out = Buffer(Format.COMPLEX_FLOAT)
            self._shift.setWriter(shift_out)
            new_dec.setReader(shift_out.getReader())

            dec_out = Buffer(Format.COMPLEX_FLOAT)
            new_dec.setWriter(dec_out)
            self._convert.setReader(dec_out.getReader())

            # Stop old decimation
            try:
                if hasattr(self._decimation_chain, 'stop'):
                    self._decimation_chain.stop()
            except Exception:
                pass
            self._decimation_chain = new_dec

            # Update chunk size for new bandwidth
            TARGET_MSG_SEC = 20
            samples_per_chunk = max(512, min(self._fft_size,
                                             visible_bw_hz // TARGET_MSG_SEC))
            self._chunk_bytes = samples_per_chunk * 4

            logger.info("[iq_stream] retune: offset=%d, bw=%d, chunk=%d",
                        center_offset_hz, visible_bw_hz, self._chunk_bytes)

    def get_config(self):
        """Return config dict for the browser."""
        return {
            "samp_rate": self._output_rate,
            "center_freq": self._center_freq + self._center_offset,
            "fft_size": self._fft_size,
        }
