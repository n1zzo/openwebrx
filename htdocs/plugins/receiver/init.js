// Receiver plugins initialization for OpenWebRX+.

// Uncomment to enable verbose plugin loader output.
// Plugins._enable_debug = true;

// Cache-bust: override _load_script to add timestamp query param
(function() {
  var origLoadScript = Plugins._load_script;
  Plugins._load_script = function(src) {
    return origLoadScript(src + '?_cb=' + Date.now());
  };
})();

// ---------------------------------------------------------------------------
// ops_strip config
// ---------------------------------------------------------------------------
window._owrx_cfg = window._owrx_cfg || {};
window._owrx_cfg.ops_strip = {
  endpoints: {
    audioMode: '/api/ops/audio_mode',
    ptt:       '/api/ops/ptt',
  },
  interlock: true,
  realtimeMaxLatencySec: 0.25,
  hotkeys: {
    ptt:         'Space',
    toggleAudio: 'KeyR',
  },
  anchors: [
    '#openwebrx-panel-receiver',
    '.openwebrx-panel-receiver',
    '#openwebrx-panel-receiver .body',
  ],
  iqWaterfall: {
    enabled: true,
    zoomThreshold: 0.50,      // enable when visible < 50% of total BW
    fftSize: 8192,
    retuneDebounceMs: 150,
    pollIntervalMs: 250,
    maxBandwidthHz: 500000,
  },
};

const PluginsToLoad = [
  // 'colorful_spectrum',
];

(async () => {
  await Plugins.load('https://0xaf.github.io/openwebrxplus-plugins/receiver/utils/utils.js');
  await Plugins.load('https://0xaf.github.io/openwebrxplus-plugins/receiver/notify/notify.js');

  for (const pluginName of PluginsToLoad) {
    await Plugins.load(
      'https://0xaf.github.io/openwebrxplus-plugins/receiver/' + pluginName + '/' + pluginName + '.js'
    );
  }

  await Plugins.load('ops_strip');
})();
