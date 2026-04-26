// v2.1
/*
 * ops_strip - Operation strip for OpenWebRX+
 * Adds AUDIO_MODE toggle (MONITOR/REALTIME) and PTT button.
 * REALTIME mode uses WebRTC for low-latency bidirectional audio.
 * Falls back to WS+ADPCM if WebRTC is unavailable.
 * TUNE: TODO — interlock already in place.
 *
 * v2.1: Client-side I/Q waterfall — high-resolution zoom overlay.
 *
 * License: MIT
 */

Plugins.ops_strip.init = function () {

  Plugins.ops_strip._version = 2.1;

  if (!Plugins.isLoaded('utils', 0.1)) {
    console.error('[ops_strip] missing dependency: utils >= 0.1');
    return false;
  }

  const cfg = (window._owrx_cfg && window._owrx_cfg.ops_strip) || {};
  const endpoints = cfg.endpoints || {};
  const interlock = cfg.interlock !== false;
  const hotkeys   = cfg.hotkeys   || null;
  const realtimeMaxLatencySec = cfg.realtimeMaxLatencySec || 0.25;

  let audioMode  = 'monitor';
  let pttActive  = false;
  let tuneActive = false;  // TODO
  let _trimInterval = null;
  let _origMaxBufferSize = null;
  let _pendingLatencySamples = null;

  // -------------------------------------------------------------------------
  // WebRTC state
  // -------------------------------------------------------------------------
  const webrtcSupported = (typeof RTCPeerConnection !== 'undefined');
  let rtcPeerConnection = null;
  let localStream = null;
  let remoteAudioElement = null;
  let webrtcConnected = false;
  let _volumeSliderHandler = null;
  let _origSetVolume = null;
  let _origProcessAudio = null;
  let _webrtcAudioCtx = null;
  let _webrtcGainNode = null;
  let _webrtcSourceNode = null;
  let _silentCtx = null;
  let _silentOscillator = null;
  // _hookedWs tracks which WS instance we've hooked (handles reconnects)

  if (!webrtcSupported) {
    console.warn('[ops_strip] RTCPeerConnection not available, will use WS+ADPCM fallback');
  }

  // -------------------------------------------------------------------------
  // Audio latency control (WS+ADPCM fallback path only)
  // -------------------------------------------------------------------------

  function getWorkletPort() {
    try {
      if (typeof audioEngine !== 'undefined' && audioEngine &&
          audioEngine.audioNode && audioEngine.audioNode.port) {
        return audioEngine.audioNode.port;
      }
    } catch (e) { /* ignore */ }
    return null;
  }

  function isWorkletMode() {
    try {
      return (typeof audioEngine !== 'undefined' && audioEngine &&
              audioEngine.audioNode &&
              audioEngine.audioNode.constructor.name === 'AudioWorkletNode');
    } catch (e) { return false; }
  }

  function sendWorkletLatency(samples) {
    var port = getWorkletPort();
    if (port) {
      port.postMessage(JSON.stringify({ cmd: 'setMaxLatency', samples: samples }));
      console.log('[ops_strip] worklet setMaxLatency:', samples, 'samples');
      _pendingLatencySamples = null;
      return true;
    }
    _pendingLatencySamples = samples;
    return false;
  }

  (function waitForPort() {
    var iv = setInterval(function() {
      if (_pendingLatencySamples === null) return;
      var port = getWorkletPort();
      if (port) {
        port.postMessage(JSON.stringify({ cmd: 'setMaxLatency', samples: _pendingLatencySamples }));
        console.log('[ops_strip] worklet setMaxLatency (deferred):', _pendingLatencySamples, 'samples');
        _pendingLatencySamples = null;
        clearInterval(iv);
      }
    }, 500);
  })();

  function trimAudioBuffer(targetSamples) {
    try {
      var ae = (typeof audioEngine !== 'undefined') ? audioEngine : null;
      if (!ae || !ae.audioBuffers || ae.audioBuffers.length === 0) return;
      var total = ae.getBuffersize();
      if (total <= targetSamples) return;
      while (total > targetSamples && ae.audioBuffers.length > 1) {
        var dropped = ae.audioBuffers.shift();
        total -= dropped.length;
      }
    } catch (e) { /* ignore */ }
  }

  function enableLatencyCap() {
    var ae = (typeof audioEngine !== 'undefined') ? audioEngine : null;
    if (!ae) return;
    var sr = ae.audioContext ? (ae.audioContext.sampleRate || 48000) : 48000;
    var targetSamples = Math.round(realtimeMaxLatencySec * sr);

    if (isWorkletMode()) {
      sendWorkletLatency(targetSamples);
      console.log('[ops_strip] latency cap ON (worklet): target=' + targetSamples + ' samples');
    } else {
      if (_origMaxBufferSize === null) {
        _origMaxBufferSize = ae.maxBufferSize;
      }
      ae.maxBufferSize = targetSamples;
      trimAudioBuffer(targetSamples);
      if (_trimInterval) clearInterval(_trimInterval);
      _trimInterval = setInterval(function() { trimAudioBuffer(targetSamples); }, 200);
      console.log('[ops_strip] latency cap ON (SPN fallback): target=' + targetSamples + ' samples');
    }
  }

  function disableLatencyCap() {
    var port = getWorkletPort();
    if (port) {
      port.postMessage(JSON.stringify({ cmd: 'setMaxLatency', samples: 0 }));
    }
    _pendingLatencySamples = null;
    if (_trimInterval) {
      clearInterval(_trimInterval);
      _trimInterval = null;
    }
    var ae = (typeof audioEngine !== 'undefined') ? audioEngine : null;
    if (ae && _origMaxBufferSize !== null) {
      ae.maxBufferSize = _origMaxBufferSize;
    }
    _origMaxBufferSize = null;
    console.log('[ops_strip] latency cap OFF');
  }

  // -------------------------------------------------------------------------
  // WebRTC functions
  // -------------------------------------------------------------------------

  var _hookedWs = null;

  function hookWebSocket() {
    // Hook the current WS object for WebRTC signaling. Re-hooks if the WS
    // object changed (e.g., after reconnect). Uses addEventListener so it
    // coexists with OWRX+'s onmessage handler (which ignores unknown types).
    if (!window.ws) return;
    if (_hookedWs === window.ws) return;  // already hooked this instance
    _hookedWs = window.ws;
    window.ws.addEventListener('message', function(event) {
      if (typeof event.data === 'string') {
        try {
          var msg = JSON.parse(event.data);
          if (msg.type && msg.type.startsWith('webrtc_')) {
            handleWebRtcMessage(msg);
          } else if (msg.type === 'audio_mode_reset') {
            // Server forced mode reset (e.g., SDR/profile change)
            console.log('[ops_strip] Server reset audio mode to', msg.mode);
            stopWebRTC();
            disableLatencyCap();
            audioMode = msg.mode || 'monitor';
            audioBtn.textContent = 'MONITOR';
            audioBtn.classList.remove('ops-realtime');
            setDspControlsDisabled(false);
          } else if (msg.type === 'iq_stream_config') {
            iqHandleConfig(msg.value);
          } else if (msg.type === 'iq_stream_stopped') {
            iqHandleServerStop();
          } else if (msg.type === 'radio_smeter') {
            if (audioMode === 'realtime' && typeof msg.db === 'number') {
              updateRadioSmeter(msg.db);
            }
          }
        } catch (e) { /* not JSON, ignore */ }
      }
    });
    console.log('[ops_strip] WebSocket listener added for WebRTC signaling');
  }

  function handleWebRtcMessage(msg) {
    console.log('[ops_strip] WebRTC msg:', msg.type);
    // Ignore stale WebRTC messages if we're not in REALTIME mode
    if (audioMode !== 'realtime') {
      console.log('[ops_strip] ignoring WebRTC msg in', audioMode, 'mode');
      return;
    }
    switch (msg.type) {
      case 'webrtc_ready':
        startWebRTC();
        break;
      case 'webrtc_answer':
        handleWebRtcAnswer(msg.sdp);
        break;
      case 'webrtc_ice':
        handleWebRtcIce(msg.candidate);
        break;
    }
  }

  function startWebRTC() {
    console.log('[ops_strip] Starting WebRTC...');

    // We need getUserMedia before createOffer because aiortc 1.4.0 crashes
    // if the offer direction is recvonly (no local audio track).
    // Use a timeout so a stuck permission prompt doesn't block forever.
    var micTimeout = setTimeout(function() {
      console.warn('[ops_strip] getUserMedia timeout, proceeding with silent track');
      createPeerConnectionWithSilentTrack();
    }, 5000);

    navigator.mediaDevices.getUserMedia({
      audio: { echoCancellation: false, noiseSuppression: false, autoGainControl: false }
    }).then(function(stream) {
      clearTimeout(micTimeout);
      localStream = stream;
      console.log('[ops_strip] Mic acquired');
      createPeerConnection(stream);
    }).catch(function(err) {
      clearTimeout(micTimeout);
      console.warn('[ops_strip] getUserMedia failed:', err.message, '— using silent track');
      createPeerConnectionWithSilentTrack();
    });
  }

  function createPeerConnectionWithSilentTrack() {
    // Create a silent audio track so the offer has sendrecv direction
    // (aiortc 1.4.0 crashes on recvonly offers)
    _silentCtx = new (window.AudioContext || window.webkitAudioContext)();
    _silentOscillator = _silentCtx.createOscillator();
    var dst = _silentCtx.createMediaStreamDestination();
    _silentOscillator.connect(dst);
    _silentOscillator.start();
    _silentOscillator.frequency.value = 0;
    createPeerConnection(dst.stream);
  }

  function createPeerConnection(micStream) {
    rtcPeerConnection = new RTCPeerConnection({
      // No STUN/TURN needed for LAN
      iceServers: []
    });

    // Add audio tracks (mic or silent placeholder).
    // A local audio track is required so the offer has sendrecv direction
    // (aiortc 1.4.0 crashes on recvonly offers).
    if (micStream) {
      micStream.getTracks().forEach(function(track) {
        rtcPeerConnection.addTrack(track, micStream);
      });
    }

    // Handle remote audio track (radio audio from server)
    rtcPeerConnection.ontrack = function(event) {
      console.log('[ops_strip] WebRTC ontrack:', event.track.kind);
      if (event.track.kind === 'audio') {
        // Minimize jitter buffer playout delay (Chrome/Edge only; Safari ignores).
        // On a LAN, the default ~200-400ms jitter buffer is unnecessary.
        try {
          var receiver = event.receiver;
          if (receiver && 'playoutDelayHint' in receiver) {
            receiver.playoutDelayHint = 0.0;
            console.log('[ops_strip] playoutDelayHint set to 0');
          }
        } catch (e) { /* ignore unsupported */ }

        var stream = event.streams[0] || new MediaStream([event.track]);

        // Route through Web Audio API GainNode for volume control.
        // (<audio>.volume doesn't work reliably with WebRTC MediaStreams)
        if (!_webrtcAudioCtx) {
          _webrtcAudioCtx = new (window.AudioContext || window.webkitAudioContext)({
            latencyHint: 0.005  // request lowest possible output latency
          });
        }
        _webrtcSourceNode = _webrtcAudioCtx.createMediaStreamSource(stream);
        _webrtcGainNode = _webrtcAudioCtx.createGain();
        _webrtcSourceNode.connect(_webrtcGainNode);
        _webrtcGainNode.connect(_webrtcAudioCtx.destination);

        // Also keep an <audio> element as fallback / to ensure the stream stays active
        if (!remoteAudioElement) {
          remoteAudioElement = document.createElement('audio');
          remoteAudioElement.id = 'ops-webrtc-audio';
          remoteAudioElement.style.display = 'none';
          document.body.appendChild(remoteAudioElement);
        }
        // Mute the <audio> element — we play through GainNode instead
        remoteAudioElement.muted = true;
        remoteAudioElement.srcObject = stream;
        remoteAudioElement.play().catch(function() {});

        // Apply current volume
        syncWebRtcVolume();
        console.log('[ops_strip] WebRTC audio routed through GainNode');
      }
    };

    // ICE candidate — send to server
    rtcPeerConnection.onicecandidate = function(event) {
      if (event.candidate) {
        sendCommand('webrtc_ice', {
          candidate: {
            candidate: event.candidate.candidate,
            sdpMid: event.candidate.sdpMid,
            sdpMLineIndex: event.candidate.sdpMLineIndex
          }
        });
      }
    };

    // Connection state tracking
    rtcPeerConnection.onconnectionstatechange = function() {
      var state = rtcPeerConnection ? rtcPeerConnection.connectionState : 'unknown';
      console.log('[ops_strip] WebRTC state:', state);
      if (state === 'connected') {
        webrtcConnected = true;
        muteOwrxAudio(true);
        hookVolumeSlider();
      } else if (state === 'disconnected' || state === 'failed' || state === 'closed') {
        webrtcConnected = false;
        muteOwrxAudio(false);
        unhookVolumeSlider();
      }
    };

    // Create offer (we want to receive audio from server)
    rtcPeerConnection.createOffer({ offerToReceiveAudio: true })
      .then(function(offer) {
        return rtcPeerConnection.setLocalDescription(offer);
      })
      .then(function() {
        // Send offer to server via WebSocket
        sendCommand('webrtc_offer', { sdp: rtcPeerConnection.localDescription.sdp });
        console.log('[ops_strip] WebRTC offer sent');
      })
      .catch(function(err) {
        console.error('[ops_strip] WebRTC offer error:', err);
        fallbackToAdpcm();
      });
  }

  function handleWebRtcAnswer(sdp) {
    if (!rtcPeerConnection) return;
    var answer = new RTCSessionDescription({ type: 'answer', sdp: sdp });
    rtcPeerConnection.setRemoteDescription(answer)
      .then(function() {
        console.log('[ops_strip] WebRTC answer set');
      })
      .catch(function(err) {
        console.error('[ops_strip] WebRTC setRemoteDescription error:', err);
      });
  }

  function handleWebRtcIce(candidate) {
    if (!rtcPeerConnection || !candidate) return;
    rtcPeerConnection.addIceCandidate(new RTCIceCandidate(candidate))
      .catch(function(err) {
        console.warn('[ops_strip] WebRTC addIceCandidate error:', err);
      });
  }

  function stopWebRTC() {
    console.log('[ops_strip] Stopping WebRTC...');
    webrtcConnected = false;
    unhookVolumeSlider();

    if (rtcPeerConnection) {
      // Null out handlers before close to prevent stale callbacks
      rtcPeerConnection.ontrack = null;
      rtcPeerConnection.onicecandidate = null;
      rtcPeerConnection.onconnectionstatechange = null;
      rtcPeerConnection.close();
      rtcPeerConnection = null;
    }
    if (localStream) {
      localStream.getTracks().forEach(function(t) { t.stop(); });
      localStream = null;
    }
    // Clean up silent track context
    if (_silentOscillator) {
      try { _silentOscillator.stop(); } catch (e) {}
      _silentOscillator = null;
    }
    if (_silentCtx) {
      _silentCtx.close().catch(function() {});
      _silentCtx = null;
    }
    // Clean up Web Audio API playback nodes
    if (_webrtcSourceNode) {
      _webrtcSourceNode.disconnect();
      _webrtcSourceNode = null;
    }
    if (_webrtcGainNode) {
      _webrtcGainNode.disconnect();
      _webrtcGainNode = null;
    }
    if (_webrtcAudioCtx) {
      _webrtcAudioCtx.close().catch(function() {});
      _webrtcAudioCtx = null;
    }
    if (remoteAudioElement) {
      remoteAudioElement.srcObject = null;
      remoteAudioElement.remove();
      remoteAudioElement = null;
    }
    muteOwrxAudio(false);
  }

  function muteOwrxAudio(mute) {
    // Mute DSP audio by zeroing the gain, blocking setVolume, and — crucially —
    // replacing processAudio with a no-op so incoming DSP packets are discarded
    // immediately instead of accumulating in the AudioWorklet message queue.
    // Without this, iPad (AudioWorklet mode) runs out of memory after ~1 min.
    try {
      var ae = (typeof audioEngine !== 'undefined') ? audioEngine : null;
      if (!ae || !ae.gainNode) return;
      if (mute) {
        ae.gainNode.gain.value = 0;
        if (!_origSetVolume) {
          _origSetVolume = ae.setVolume.bind(ae);
          // Route volume changes to WebRTC GainNode instead of DSP audio.
          // This makes the mute button and volume slider work in REALTIME mode.
          // Note: audioEngine.setVolume receives a LINEAR gain value (already
          // converted from the 0-150 slider by UI.setVolume), so pass it through
          // directly — no dB conversion needed here.
          ae.setVolume = function(gain) {
            if (_webrtcGainNode) {
              _webrtcGainNode.gain.value = gain;
            }
          };
        }
        // Stop processing DSP audio entirely — drop packets at the door
        if (!_origProcessAudio) {
          _origProcessAudio = ae.processAudio.bind(ae);
          ae.processAudio = function() {};
        }
        console.log('[ops_strip] OWRX+ audio muted (processAudio disabled)');
      } else {
        if (_origProcessAudio) {
          ae.processAudio = _origProcessAudio;
          _origProcessAudio = null;
        }
        if (_origSetVolume) {
          ae.setVolume = _origSetVolume;
          _origSetVolume = null;
        }
        // Re-apply current slider volume so gain is correct
        if (typeof UI !== 'undefined' && UI.volume >= 0) {
          var vol = UI.volume;
          var gain = vol > 0 ? Math.pow(10, ((vol / 2.5) - 55) / 20) : 0;
          ae.gainNode.gain.value = gain;
        }
        console.log('[ops_strip] OWRX+ audio unmuted (processAudio restored)');
      }
    } catch (e) {
      console.warn('[ops_strip] muteOwrxAudio error:', e);
    }
  }

  function syncWebRtcVolume() {
    // Map the OWRX+ volume slider (0-150) to the WebRTC GainNode.
    if (!_webrtcGainNode) return;
    try {
      var slider = document.getElementById('openwebrx-panel-volume');
      if (slider) {
        var val = parseFloat(slider.value) || 0;
        // Match the OWRX+ dB curve: 0-150 → -55..+5 dB → linear gain
        var gain = val > 0 ? Math.pow(10, ((val / 2.5) - 55) / 20) : 0;
        _webrtcGainNode.gain.value = gain;
      }
    } catch (e) { /* ignore */ }
  }

  function hookVolumeSlider() {
    // Listen for volume slider changes and apply to WebRTC <audio> element.
    var slider = document.getElementById('openwebrx-panel-volume');
    if (!slider || _volumeSliderHandler) return;
    _volumeSliderHandler = function() { syncWebRtcVolume(); };
    slider.addEventListener('input', _volumeSliderHandler);
    slider.addEventListener('change', _volumeSliderHandler);
    syncWebRtcVolume();  // apply current value
    console.log('[ops_strip] volume slider hooked for WebRTC');
  }

  function unhookVolumeSlider() {
    var slider = document.getElementById('openwebrx-panel-volume');
    if (slider && _volumeSliderHandler) {
      slider.removeEventListener('input', _volumeSliderHandler);
      slider.removeEventListener('change', _volumeSliderHandler);
    }
    _volumeSliderHandler = null;
  }

  function setDspControlsDisabled(disabled) {
    // Disable/enable squelch and NR controls — they don't apply in REALTIME
    // mode since audio comes directly from the radio.
    // Only use opacity + pointerEvents; don't touch the disabled attribute
    // on NR slider since OWRX+ manages that based on NR toggle state.
    var selectors = [
      '.openwebrx-squelch-auto',
      '.openwebrx-squelch-slider',
      '.openwebrx-nr-toggle',
      '#openwebrx-panel-nr'
    ];
    selectors.forEach(function(sel) {
      var el = document.querySelector(sel);
      if (el) {
        el.style.opacity = disabled ? '0.3' : '';
        el.style.pointerEvents = disabled ? 'none' : '';
      }
    });
  }

  function fallbackToAdpcm() {
    // Fall back to WS+ADPCM path (old behavior)
    console.warn('[ops_strip] Falling back to WS+ADPCM');
    stopWebRTC();

    // Tell the server to close WebRTC and use HostAudioCapture instead.
    // Re-sending audio_mode with webrtc:false triggers the ADPCM path.
    sendCommand('audio_mode', { mode: 'realtime', webrtc: false });
    enableLatencyCap();
  }

  // =========================================================================
  // I/Q Waterfall — Client-Side High-Resolution Zoom
  // =========================================================================

  var iqCfg = (cfg.iqWaterfall) || {};
  var IQ_ENABLED          = iqCfg.enabled !== false;
  var IQ_FFT_SIZE         = 8192;
  var IQ_RETUNE_DEBOUNCE  = iqCfg.retuneDebounceMs || 150;
  var IQ_POLL_INTERVAL    = iqCfg.pollIntervalMs || 250;
  var IQ_MAX_BW           = iqCfg.maxBandwidthHz || 500000;

  var iqActive = false;
  var iqStreamConfig = null;  // {samp_rate, center_freq, fft_size} from server
  var iqOverlayCanvas = null;
  var iqOverlayCtx = null;
  var iqOffscreen = null;
  var iqOffscreenCtx = null;
  var iqPollTimer = null;
  var iqRetuneTimer = null;
  var iqLastVisibleBw = 0;
  var iqLastCenterOffset = 0;
  var iqRenderCenterOffset = 0;  // center offset of data currently on the canvas
  var iqRenderVisibleBw = 0;     // bandwidth of data currently on the canvas
  var iqDbOffset = 0;       // auto-calibrated dB offset to match waterfall levels
  var iqDbCalibrated = false;

  // Ring buffer for overlapping FFTs
  var iqRingBuf = null;     // Int16Array[fftN*2], interleaved I,Q
  var iqRingFill = 0;       // complex samples currently in buffer
  var iqHopAccum = 0;       // new complex samples since last FFT
  var iqHopSize = 0;        // samples between FFT frames (set from config)



  // -------------------------------------------------------------------------
  // Radio S-meter (REALTIME mode) — converts Hamlib dB to S-levels
  // Hamlib 'l STRENGTH' returns dB relative to S9 = 0 dB.
  // Below S9: each S-unit = 6 dB.  Above S9: report as S9+N dB.
  // -------------------------------------------------------------------------

  function dbToSLevel(db) {
    // Returns the S-level at or above the given dB reading.
    // Hamlib scale: S9 = 0 dB, each S-unit = 6 dB below.
    if (db >= 0) {
      var over = Math.ceil(db / 10) * 10;
      return over > 0 ? 'S9+' + over : 'S9';
    }
    // ceil gives the next S-level up for intermediate values
    var s = Math.ceil((db + 54) / 6);
    if (s < 0) s = 0;
    if (s > 9) s = 9;
    return 'S' + s;
  }

  function updateRadioSmeter(db) {
    var slevel = dbToSLevel(db);
    // Bar: map -54..+30 dB to 0..1 (S0 to S9+30)
    var percent = (db + 54) / 84;
    if (percent < 0) percent = 0;
    if (percent > 1) percent = 1;
    // Update bar via same DOM as OWRX+ core
    var $meter = $("#openwebrx-smeter");
    var $bar = $meter.find(".openwebrx-smeter-bar");
    $bar.css({transform: 'translate(' + ((percent - 1) * 100) + '%) translateZ(0)'});
    if (percent > 0.9) {
      $bar.css({background: 'linear-gradient(to top, #ff5939, #961700)'});
    } else if (percent > 0.7) {
      $bar.css({background: 'linear-gradient(to top, #fff720, #a49f00)'});
    } else {
      $bar.css({background: 'linear-gradient(to top, #22ff2f, #008908)'});
    }
    // Update text: "S3 -36.0 dB"
    $("#openwebrx-smeter-db").html(slevel + '&ensp;' + db.toFixed(1) + ' dB');
  }

  // ---- Radix-2 Cooley-Tukey FFT (N=IQ_FFT_SIZE) ----

  var fftN = IQ_FFT_SIZE;
  var fftLog2N = Math.round(Math.log2(fftN));
  var fftBitRev = null;
  var fftTwiddleRe = null;
  var fftTwiddleIm = null;
  var fftWindow = null;

  function fftInit() {
    // Bit-reversal permutation table
    fftBitRev = new Uint16Array(fftN);
    for (var i = 0; i < fftN; i++) {
      var r = 0;
      for (var b = 0; b < fftLog2N; b++) {
        r = (r << 1) | ((i >> b) & 1);
      }
      fftBitRev[i] = r;
    }
    // Twiddle factors (half-size: only need N/2)
    var halfN = fftN >> 1;
    fftTwiddleRe = new Float32Array(halfN);
    fftTwiddleIm = new Float32Array(halfN);
    for (var k = 0; k < halfN; k++) {
      var angle = -2.0 * Math.PI * k / fftN;
      fftTwiddleRe[k] = Math.cos(angle);
      fftTwiddleIm[k] = Math.sin(angle);
    }
    // Blackman-Harris window
    fftWindow = new Float32Array(fftN);
    var a0 = 0.35875, a1 = 0.48829, a2 = 0.14128, a3 = 0.01168;
    for (var n = 0; n < fftN; n++) {
      var t = 2.0 * Math.PI * n / (fftN - 1);
      fftWindow[n] = a0 - a1 * Math.cos(t) + a2 * Math.cos(2 * t) - a3 * Math.cos(3 * t);
    }
  }

  /**
   * Compute power spectrum from COMPLEX_SHORT I/Q data.
   * @param {Int16Array} iq - interleaved I,Q,I,Q,... (length = 2*fftN)
   * @returns {Float32Array} dB power spectrum, length fftN, DC-centered
   */
  function powerSpectrum(iq) {
    // Convert Int16 → Float32 and apply window
    var re = new Float32Array(fftN);
    var im = new Float32Array(fftN);
    var scale = 1.0 / 32768.0;
    for (var i = 0; i < fftN; i++) {
      var w = fftWindow[i] * scale;
      re[i] = iq[i * 2] * w;
      im[i] = iq[i * 2 + 1] * w;
    }

    // Bit-reversal permutation
    for (var i = 0; i < fftN; i++) {
      var j = fftBitRev[i];
      if (j > i) {
        var tr = re[i]; re[i] = re[j]; re[j] = tr;
        var ti = im[i]; im[i] = im[j]; im[j] = ti;
      }
    }

    // Cooley-Tukey butterfly
    for (var s = 1; s <= fftLog2N; s++) {
      var m = 1 << s;
      var halfM = m >> 1;
      var step = fftN >> s;  // twiddle stride
      for (var k = 0; k < fftN; k += m) {
        for (var j = 0; j < halfM; j++) {
          var twIdx = j * step;
          var twRe = fftTwiddleRe[twIdx];
          var twIm = fftTwiddleIm[twIdx];
          var idx1 = k + j;
          var idx2 = idx1 + halfM;
          var tRe = twRe * re[idx2] - twIm * im[idx2];
          var tIm = twRe * im[idx2] + twIm * re[idx2];
          re[idx2] = re[idx1] - tRe;
          im[idx2] = im[idx1] - tIm;
          re[idx1] += tRe;
          im[idx1] += tIm;
        }
      }
    }

    // Power → dB, with DC-center (fftshift).
    // Normalize by N^2 to remove FFT processing gain → dBFS scale.
    var out = new Float32Array(fftN);
    var halfN = fftN >> 1;
    var normFactor = fftN * fftN;
    for (var i = 0; i < fftN; i++) {
      var si = (i + halfN) % fftN;  // fftshift index
      var pwr = (re[si] * re[si] + im[si] * im[si]) / normFactor;
      out[i] = 10.0 * Math.log10(pwr + 1e-30);
    }
    return out;
  }

  // ---- Overlay canvas ----

  function iqCreateOverlay() {
    if (iqOverlayCanvas) return;

    var bg = document.getElementById('webrx-canvas-background');
    if (!bg) {
      console.warn('[ops_strip] IQ waterfall: canvas background not found');
      return;
    }

    // Make the background a positioning context and isolate its stacking
    // context so the overlay's z-index doesn't bleed over the spectrum,
    // frequency scale, bookmarks, or control panels.
    bg.style.position = 'relative';
    bg.style.isolation = 'isolate';

    iqOverlayCanvas = document.createElement('canvas');
    iqOverlayCanvas.id = 'iq-waterfall-overlay';
    iqOverlayCanvas.style.position = 'absolute';
    iqOverlayCanvas.style.top = '0';
    iqOverlayCanvas.style.left = '0';
    iqOverlayCanvas.style.width = '100%';
    iqOverlayCanvas.style.height = '100%';
    iqOverlayCanvas.style.pointerEvents = 'none';
    iqOverlayCanvas.style.zIndex = '1';
    iqOverlayCanvas.style.opacity = '0';
    iqOverlayCanvas.style.transition = 'opacity 0.3s ease';
    bg.appendChild(iqOverlayCanvas);

    iqResizeOverlay();

    // Offscreen canvas for efficient scrolling
    iqOffscreen = document.createElement('canvas');
    iqOffscreen.width = iqOverlayCanvas.width;
    iqOffscreen.height = iqOverlayCanvas.height;
    iqOffscreenCtx = iqOffscreen.getContext('2d');

    iqOverlayCtx = iqOverlayCanvas.getContext('2d');

    // Resize handler
    window.addEventListener('resize', iqResizeOverlay);

    console.log('[ops_strip] IQ overlay canvas created:', iqOverlayCanvas.width, 'x', iqOverlayCanvas.height);
  }

  function iqResizeOverlay() {
    if (!iqOverlayCanvas) return;
    var bg = document.getElementById('webrx-canvas-background');
    if (!bg) return;

    var w = bg.clientWidth;
    var h = bg.clientHeight;

    // Canvas pixel dimensions match the background exactly (1:1, no stretch)
    if (w !== iqOverlayCanvas.width || h !== iqOverlayCanvas.height) {
      iqOverlayCanvas.width = w;
      iqOverlayCanvas.height = h;
      if (iqOffscreen) {
        iqOffscreen.width = w;
        iqOffscreen.height = h;
      }
      if (iqOverlayCtx) iqOverlayCtx.clearRect(0, 0, w, h);
      if (iqOffscreenCtx) iqOffscreenCtx.clearRect(0, 0, w, h);
    }
  }

  function iqShowOverlay() {
    if (iqOverlayCanvas) iqOverlayCanvas.style.opacity = '1';
  }

  function iqHideOverlay() {
    if (iqOverlayCanvas) iqOverlayCanvas.style.opacity = '0';
  }

  /**
   * Render one FFT row onto the overlay canvas.
   * @param {Float32Array} spectrum - dB values, length fftN
   */
  function iqRenderRow(spectrum) {
    if (!iqOverlayCanvas || !iqOverlayCtx || !iqOffscreenCtx) return;

    var w = iqOverlayCanvas.width;
    var h = iqOverlayCanvas.height;
    if (w === 0 || h === 0) return;

    // Scroll: copy current canvas down by 1 pixel
    iqOffscreenCtx.drawImage(iqOverlayCanvas, 0, 0);
    iqOverlayCtx.clearRect(0, 0, w, h);
    iqOverlayCtx.drawImage(iqOffscreen, 0, 1);

    // Draw new row at top (y=0)
    var imgData = iqOverlayCtx.createImageData(w, 1);
    var pixels = imgData.data;
    var specLen = spectrum.length;

    for (var x = 0; x < w; x++) {
      // Map screen pixel to spectrum bin
      var bin = Math.round((x / w) * specLen);
      if (bin >= specLen) bin = specLen - 1;
      var db = spectrum[bin] + iqDbOffset;
      var color = Waterfall.makeColor(db);
      var p = x * 4;
      pixels[p]     = color[0];
      pixels[p + 1] = color[1];
      pixels[p + 2] = color[2];
      pixels[p + 3] = 255;
    }

    iqOverlayCtx.putImageData(imgData, 0, 0);
  }

  /**
   * Transform existing waterfall content when the visible frequency range
   * changes (pan and/or zoom).  Maps old pixel positions to new pixel
   * positions so the waterfall stays aligned with the frequency ribbon.
   *
   * @param {number} oldCenter - previous center offset (Hz)
   * @param {number} oldBw     - previous visible bandwidth (Hz)
   * @param {number} newCenter - new center offset (Hz)
   * @param {number} newBw     - new visible bandwidth (Hz)
   */
  function iqTransformCanvas(oldCenter, oldBw, newCenter, newBw) {
    if (!iqOverlayCanvas || !iqOverlayCtx || !iqOffscreenCtx) return;
    if (oldBw <= 0 || newBw <= 0) return;
    var w = iqOverlayCanvas.width;
    var h = iqOverlayCanvas.height;
    if (w === 0 || h === 0) return;

    // The overlay maps [center - bw/2, center + bw/2] → [0, w].
    // Compute where the old frequency range falls in the new pixel space.
    var fLeft = oldCenter - oldBw / 2;
    var dstLeft = (fLeft - (newCenter - newBw / 2)) / newBw * w;
    var dstWidth = (oldBw / newBw) * w;

    // Skip if transform is identity (nothing changed visually)
    if (Math.abs(dstLeft) < 0.5 && Math.abs(dstWidth - w) < 0.5) return;

    // Copy current content to offscreen, then draw transformed
    iqOffscreenCtx.clearRect(0, 0, w, h);
    iqOffscreenCtx.drawImage(iqOverlayCanvas, 0, 0);
    iqOverlayCtx.clearRect(0, 0, w, h);
    iqOverlayCtx.drawImage(iqOffscreen,
      0, 0, w, h,                         // source: full old canvas
      dstLeft, 0, dstWidth, h);           // dest: transformed position/size
    iqOffscreenCtx.clearRect(0, 0, w, h);
  }

  // ---- WebSocket binary handler for 0x05 ----

  function iqHookWsBinary() {
    // Attach binary message handler. Coexists with OWRX+ core (which
    // ignores byte 0x05). Uses addEventListener on the same WS.
    if (!window.ws) return;
    window.ws.addEventListener('message', function(event) {
      if (typeof event.data !== 'string' && event.data instanceof ArrayBuffer) {
        iqHandleBinaryMessage(event.data);
      } else if (event.data instanceof Blob) {
        // Some browsers deliver WS binary as Blob
        event.data.arrayBuffer().then(function(buf) {
          iqHandleBinaryMessage(buf);
        });
      }
    });
  }

  function iqHandleBinaryMessage(buf) {
    if (buf.byteLength < 1) return;
    var view = new Uint8Array(buf);

    if (view[0] !== 0x05) return;  // not our type

    // Extract COMPLEX_SHORT I/Q data (skip type byte).
    // Copy to aligned buffer — Int16Array requires 2-byte aligned offset.
    var raw = buf.slice(1);
    var newIq = new Int16Array(raw);
    var newSamples = newIq.length >> 1;  // complex sample count
    if (newSamples === 0) return;

    // Lazy-init ring buffer
    if (!iqRingBuf) {
      iqRingBuf = new Int16Array(fftN * 2);
      iqRingFill = 0;
      iqHopAccum = 0;
    }

    // Append incoming samples to ring buffer
    var bufLen = fftN * 2;  // total Int16 values in ring buffer
    if (iqRingFill + newSamples <= fftN) {
      // Room to append without shifting
      iqRingBuf.set(newIq, iqRingFill * 2);
      iqRingFill += newSamples;
    } else {
      // Shift old data left, append new data at end
      var keep = fftN - newSamples;
      if (keep < 0) keep = 0;
      if (keep > 0) {
        iqRingBuf.copyWithin(0, (iqRingFill - keep) * 2, iqRingFill * 2);
      }
      // Write new data after kept portion
      var writeOff = keep * 2;
      if (newIq.length <= bufLen - writeOff) {
        iqRingBuf.set(newIq, writeOff);
      } else {
        // New data larger than buffer — take last fftN samples
        iqRingBuf.set(newIq.subarray(newIq.length - bufLen), 0);
      }
      iqRingFill = Math.min(fftN, keep + newSamples);
    }
    iqHopAccum += newSamples;

    // Compute overlapping FFTs whenever we have a full buffer and enough
    // new samples have accumulated.  Each FFT = one waterfall row.
    while (iqRingFill >= fftN && iqHopAccum >= iqHopSize && iqHopSize > 0) {
      var spectrum = powerSpectrum(iqRingBuf);
      iqCalibrateAndRender(spectrum);
      iqHopAccum -= iqHopSize;
    }
  }

  var _iqCalibCnt = 0;

  function iqCalibrateAndRender(spectrum) {
    // Auto-calibrate dB offset: match our FFT noise floor to the waterfall
    // level range so colors are consistent with the server waterfall.
    if (!iqDbCalibrated || (_iqCalibCnt & 127) === 0) {
      var sorted = Float32Array.from(spectrum).sort();
      var noiseFloor = sorted[Math.round(sorted.length * 0.25)];
      var peakLevel = sorted[Math.round(sorted.length * 0.98)];
      var wfMin = Waterfall.levels.min;
      var wfMax = Waterfall.levels.max;
      var targetFloor = wfMin + (wfMax - wfMin) * 0.10;
      iqDbOffset = targetFloor - noiseFloor;
      if (!iqDbCalibrated) {
        console.log('[ops_strip] IQ dB calibration: noiseFloor=' + noiseFloor.toFixed(1) +
                    ', peak=' + peakLevel.toFixed(1) +
                    ', wfLevels=' + JSON.stringify(Waterfall.levels) +
                    ', offset=' + iqDbOffset.toFixed(1));
        iqDbCalibrated = true;
      }
    }
    _iqCalibCnt++;
    iqRenderRow(spectrum);
  }

  // ---- Server message handlers ----

  function iqResetRingBuffer() {
    iqRingFill = 0;
    iqHopAccum = 0;
    if (iqRingBuf) iqRingBuf.fill(0);
  }

  function iqHandleConfig(config) {
    iqStreamConfig = config;
    // Compute hop size for overlapping FFTs.  Each FFT = one waterfall row.
    // Target ~20 rows/sec via overlap, clamped to [fftN/8, fftN].
    var sr = config.samp_rate || 50000;
    iqHopSize = Math.round(sr / 20);
    if (iqHopSize < (fftN >> 3)) iqHopSize = fftN >> 3;  // min: fftN/8
    if (iqHopSize > fftN) iqHopSize = fftN;
    // Reset ring buffer for fresh stream
    iqResetRingBuffer();
    console.log('[ops_strip] IQ stream config:', JSON.stringify(config),
                'hop_size=' + iqHopSize);
  }

  function iqHandleServerStop() {
    console.log('[ops_strip] IQ stream stopped by server');
    iqActive = false;
    iqStreamConfig = null;
    iqResetRingBuffer();
    iqHideOverlay();
  }

  // ---- Auto-enable logic ----

  function iqStartStream(centerOffset, visibleBw) {
    if (!window.ws || window.ws.readyState !== WebSocket.OPEN) return;
    iqLastCenterOffset = centerOffset;
    iqLastVisibleBw = visibleBw;
    iqRenderCenterOffset = centerOffset;
    iqRenderVisibleBw = visibleBw;
    iqDbCalibrated = false;  // recalibrate on new stream
    sendCommand('iq_stream_start', {
      center_offset: centerOffset,
      visible_bw: visibleBw,
      fft_size: IQ_FFT_SIZE
    });
    iqActive = true;
    iqCreateOverlay();
    iqShowOverlay();
    console.log('[ops_strip] IQ waterfall activated, visible_bw=' + visibleBw);
  }

  function iqStopStream() {
    if (!iqActive) return;
    sendCommand('iq_stream_stop', {});
    iqActive = false;
    iqStreamConfig = null;
    iqHideOverlay();
    console.log('[ops_strip] IQ waterfall deactivated');
  }

  function iqRetune(centerOffset, visibleBw) {
    if (!iqActive) return;
    iqLastCenterOffset = centerOffset;
    iqLastVisibleBw = visibleBw;
    // Reset ring buffer on retune — old samples are from old frequency
    iqResetRingBuffer();
    sendCommand('iq_stream_retune', {
      center_offset: centerOffset,
      visible_bw: visibleBw
    });
  }

  function iqPoll() {
    if (!IQ_ENABLED) return;
    if (typeof bandwidth === 'undefined' || !bandwidth) return;
    if (typeof center_freq === 'undefined' || !center_freq) return;
    if (typeof get_visible_freq_range !== 'function') return;

    var range = get_visible_freq_range();
    if (!range || !range.bw) return;

    var visibleBw = Math.round(range.bw);
    var centerOffset = Math.round(range.center - center_freq);

    // Activate when the server FFT has fewer bins across the visible range
    // than the screen has pixels — i.e. server bins are being stretched.
    // server_bins_on_screen = fft_size * (visible_bw / bandwidth)
    var screenW = (typeof waterfallWidth === 'function') ? waterfallWidth() : window.innerWidth;
    var serverBins = (typeof fft_size !== 'undefined' ? fft_size : 4096) * visibleBw / bandwidth;
    var localBetter = serverBins < screenW && IQ_FFT_SIZE > serverBins;

    if (localBetter && visibleBw <= IQ_MAX_BW) {
      // Should be active
      if (!iqActive) {
        iqStartStream(centerOffset, visibleBw);
        hookWebSocket();  // ensure WS is hooked for binary messages
      } else {
        // Check if pan/zoom changed enough to retune
        var bwChanged = Math.abs(visibleBw - iqLastVisibleBw) / (iqLastVisibleBw || 1) > 0.05;
        var panChanged = Math.abs(centerOffset - iqLastCenterOffset) > (visibleBw * 0.02);

        // Transform existing waterfall rows when visible range changes
        // (pan shifts horizontally, zoom stretches/compresses) so the
        // overlay stays aligned with the frequency ribbon.
        if (iqOverlayCanvas && iqRenderVisibleBw > 0) {
          if (centerOffset !== iqRenderCenterOffset || visibleBw !== iqRenderVisibleBw) {
            iqTransformCanvas(iqRenderCenterOffset, iqRenderVisibleBw,
                              centerOffset, visibleBw);
            iqRenderCenterOffset = centerOffset;
            iqRenderVisibleBw = visibleBw;
          }
        }

        if (bwChanged || panChanged) {
          // Debounce retune
          if (iqRetuneTimer) clearTimeout(iqRetuneTimer);
          var _co = centerOffset, _bw = visibleBw;
          iqRetuneTimer = setTimeout(function() {
            iqRetune(_co, _bw);
            iqRetuneTimer = null;
          }, IQ_RETUNE_DEBOUNCE);
        }
      }
    } else {
      // Should be inactive
      if (iqActive) {
        if (iqRetuneTimer) {
          clearTimeout(iqRetuneTimer);
          iqRetuneTimer = null;
        }
        iqStopStream();
      }
    }
  }

  function iqStartPolling() {
    if (iqPollTimer) return;

    // Allow deeper zoom: override OWRX+ max zoom to ~8 Hz/pixel
    // (stock is 33 Hz/pixel, 14 levels). This enables the IQ waterfall
    // at lower bandwidths and provides higher resolution.
    if (typeof zoom_max_level_hps !== 'undefined') {
      var origHps = zoom_max_level_hps;
      zoom_max_level_hps = 8;
      // Recompute zoom_levels array (mirrors openwebrx.js init_zoom logic)
      if (typeof bandwidth !== 'undefined' && typeof waterfallWidth === 'function') {
        var screenWidth = waterfallWidth();
        var maxCoeff = bandwidth / screenWidth / zoom_max_level_hps;
        if (maxCoeff < 1) maxCoeff = 1;
        var levelCount = typeof zoom_levels_count !== 'undefined' ? zoom_levels_count : 14;
        zoom_levels = [1];
        for (var i = 1; i < levelCount; i++) {
          zoom_levels.push(Math.pow(maxCoeff, i / (levelCount - 1)));
        }
        console.log('[ops_strip] zoom levels recomputed: ' + origHps + '→' + zoom_max_level_hps +
                    ' Hz/px, max coeff=' + maxCoeff.toFixed(1) +
                    ', deepest visible_bw=' + Math.round(screenWidth * zoom_max_level_hps) + ' Hz');
      }
    }

    fftInit();
    iqPollTimer = setInterval(iqPoll, IQ_POLL_INTERVAL);
    // Hook binary messages on current WS
    iqHookWsBinary();

    console.log('[ops_strip] IQ waterfall polling started (local fft=' + IQ_FFT_SIZE +
                ', server fft=' + (typeof fft_size !== 'undefined' ? fft_size : '?') + ')');
  }

  // -------------------------------------------------------------------------
  // Helpers
  // -------------------------------------------------------------------------

  function sendCommand(type, payload) {
    var msg = JSON.stringify(Object.assign({ type: type }, payload));
    if (window.ws && window.ws.readyState === WebSocket.OPEN) {
      window.ws.send(msg);
      return;
    }
    var attempts = 0;
    var interval = setInterval(function() {
      attempts++;
      if (window.ws && window.ws.readyState === WebSocket.OPEN) {
        clearInterval(interval);
        window.ws.send(msg);
      } else if (attempts > 100) {
        clearInterval(interval);
        console.error('[ops_strip] ws not available after 10s, giving up');
      }
    }, 100);
  }

  function makeButton(label, title) {
    var btn = document.createElement("button");
    btn.className = "openwebrx-button ops-strip-btn";
    btn.textContent = label;
    if (title) btn.title = title;
    btn.setAttribute('role', 'button');
    btn.setAttribute('aria-pressed', 'false');
    btn.setAttribute('tabindex', '0');
    return btn;
  }

  function setPressed(btn, on) {
    btn.classList.toggle('ops-pressed', !!on);
    btn.setAttribute('aria-pressed', on ? 'true' : 'false');
  }

  function setDisabled(btn, disabled) {
    btn.classList.toggle('disabled', !!disabled);
    btn.setAttribute('aria-disabled', disabled ? 'true' : 'false');
  }

  function bindHold(btn, setter) {
    var onDown = function(e) {
      if (btn.classList.contains('disabled')) return;
      if (e.type === 'touchstart') e.preventDefault();
      setter(true);
    };
    var onUp = function() { setter(false); };
    btn.addEventListener('mousedown',  onDown);
    btn.addEventListener('touchstart', onDown, { passive: false });
    window.addEventListener('mouseup',  onUp);
    window.addEventListener('touchend', onUp);
    window.addEventListener('blur',     onUp);
  }

  // -------------------------------------------------------------------------
  // Build strip
  // -------------------------------------------------------------------------
  var strip = document.createElement('div');
  strip.id = 'ops-strip';
  strip.setAttribute('role', 'group');
  strip.setAttribute('aria-label', 'Operations');

  var audioBtn = makeButton(
    'MONITOR',
    'Toggle audio: MONITOR (RF decoded) / REALTIME (host sound card via WebRTC)'
  );

  function setAudioMode(mode) {
    if (mode === audioMode) return;

    if (mode === 'realtime') {
      audioMode = mode;
      audioBtn.textContent = 'REALTIME';
      audioBtn.classList.add('ops-realtime');
      setDspControlsDisabled(true);

      // Hook WS for WebRTC signaling (idempotent)
      hookWebSocket();

      if (webrtcSupported) {
        // Send audio_mode command — server creates WebRtcSession,
        // replies with webrtc_ready, which triggers startWebRTC().
        sendCommand('audio_mode', { mode: 'realtime', webrtc: true });
      } else {
        // No WebRTC: use WS+ADPCM fallback — server subscribes to
        // HostAudioCapture and streams ADPCM over the WebSocket.
        sendCommand('audio_mode', { mode: 'realtime', webrtc: false });
        enableLatencyCap();
      }

    } else {
      // Switching to MONITOR
      audioMode = mode;
      audioBtn.textContent = 'MONITOR';
      audioBtn.classList.remove('ops-realtime');
      setDspControlsDisabled(false);

      // Tell server to switch mode first (closes server-side session),
      // then tear down browser-side WebRTC cleanly.
      sendCommand('audio_mode', { mode: 'monitor' });
      stopWebRTC();
      disableLatencyCap();
    }
  }

  audioBtn.addEventListener('click', function() {
    setAudioMode(audioMode === 'monitor' ? 'realtime' : 'monitor');
  });

  var pttBtn = makeButton('PTT', 'Hold to transmit');

  function setPtt(on) {
    if (on && interlock && tuneActive) return;
    pttActive = !!on;
    setPressed(pttBtn, pttActive);
    sendCommand('ptt', { on: pttActive });
  }

  bindHold(pttBtn, setPtt);

  // -------------------------------------------------------------------------
  // Keyboard shortcuts
  // -------------------------------------------------------------------------
  if (hotkeys) {
    window.addEventListener('keydown', function(e) {
      if (e.repeat) return;
      if (e.target.tagName === 'INPUT' || e.target.tagName === 'TEXTAREA') return;
      if (hotkeys.ptt         && e.code === hotkeys.ptt)
        { e.preventDefault(); setPtt(true); }
      if (hotkeys.toggleAudio && e.code === hotkeys.toggleAudio)
        { e.preventDefault(); setAudioMode(audioMode === 'monitor' ? 'realtime' : 'monitor'); }
    });
    window.addEventListener('keyup', function(e) {
      if (hotkeys.ptt && e.code === hotkeys.ptt)
        { e.preventDefault(); setPtt(false); }
    });
  }

  // -------------------------------------------------------------------------
  // Throttle wheel events at the document level to prevent crashing iPad
  // tabs.  A capturing listener intercepts wheel events before they reach
  // the OWRX+ handlers, suppresses excess events, and lets through at most
  // one per animation frame.  This limits ALL wheel processing (canvas
  // redraw, frequency update, ws.send) to display refresh rate.
  // -------------------------------------------------------------------------
  (function throttleWheel() {
    var blocked = false;
    document.addEventListener('wheel', function(e) {
      if (blocked) {
        e.stopPropagation();
        e.preventDefault();
        return;
      }
      blocked = true;
      requestAnimationFrame(function() { blocked = false; });
    }, { capture: true, passive: false });
    console.log('[ops_strip] wheel events throttled via rAF (capture phase)');
  })();

  // -------------------------------------------------------------------------
  // Mount
  // -------------------------------------------------------------------------
  strip.appendChild(audioBtn);
  strip.appendChild(pttBtn);

  var anchors = (cfg.anchors && cfg.anchors.length) ? cfg.anchors : [
    '#openwebrx-panel-receiver',
    '.openwebrx-panel-receiver',
    '#openwebrx-panel-receiver .body',
  ];

  function mount() {
    for (var i = 0; i < anchors.length; i++) {
      var el = document.querySelector(anchors[i]);
      if (el) {
        el.appendChild(strip);
        console.log('[ops_strip] mounted into "' + anchors[i] + '"');
        return true;
      }
    }
    return false;
  }

  if (!mount()) {
    Plugins.utils.on_ready(function() {
      if (!mount()) {
        console.error('[ops_strip] mount failed — no anchor found');
      }
    });
  }

  // Hook WS early if it's already available
  if (window.ws) hookWebSocket();

  // Start I/Q waterfall polling after OWRX+ globals are initialized
  if (IQ_ENABLED) {
    Plugins.utils.on_ready(function() {
      // Short delay to ensure bandwidth/center_freq are set
      setTimeout(iqStartPolling, 1000);
    });
  }

  console.log('[ops_strip] v' + Plugins.ops_strip._version + ' loaded' +
              (webrtcSupported ? ' (WebRTC OK)' : ' (WebRTC unavailable, ADPCM fallback)') +
              (IQ_ENABLED ? ' (IQ waterfall enabled)' : ''));
  return true;
};
