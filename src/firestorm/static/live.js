// One live feed from the console, kept open: it reconnects after a drop, and notices a drop the
// browser never reports. The server sends a heartbeat whenever a feed is quiet, so a socket that
// hears nothing for SILENT_MS is dead (a sleeping laptop, a changed network) and is replaced.
// A close the server means for good (an unknown or ended session, a bad request) stops the feed.
(() => {
  const SILENT_MS = 40000;
  const FINAL_CODES = new Set([4400, 4404]);

  // liveFeed(path, {message, state}): path is the ws path and query, or a function returning it
  // (so a reconnect can resume from what was already seen). message(packet) gets every frame but
  // heartbeats; state(name) hears 'live', 'reconnecting' or 'ended'.
  window.liveFeed = (path, {message, state = () => {}}) => {
    let socket = null, watchdog = null, retry = null, delay = 1000, ended = false;
    const url = () => {
      const target = typeof path === 'function' ? path() : path;
      return `${location.protocol === 'https:' ? 'wss' : 'ws'}://${location.host}${target}`;
    };
    const quietFor = () => {
      clearTimeout(watchdog);
      watchdog = setTimeout(() => replace(), SILENT_MS);
    };
    const schedule = () => {
      clearTimeout(retry);
      retry = setTimeout(open, delay);
      delay = Math.min(delay * 2, 15000);
    };
    // Abandon the current socket without waiting for the browser to give up on it.
    const replace = () => {
      if (ended) return;
      const old = socket;
      socket = null;
      clearTimeout(watchdog);
      if (old) {
        old.onopen = old.onmessage = old.onclose = old.onerror = null;
        try { old.close(); } catch (_) {}
      }
      state('reconnecting');
      schedule();
    };
    function open() {
      if (ended || socket) return;
      clearTimeout(retry);
      const ws = socket = new WebSocket(url());
      ws.onopen = () => { delay = 1000; state('live'); quietFor(); };
      ws.onmessage = ({data}) => {
        quietFor();
        const packet = JSON.parse(data);
        if (packet.type !== 'heartbeat') message(packet);
      };
      ws.onclose = ({code}) => {
        if (socket !== ws) return;
        if (FINAL_CODES.has(code)) {
          ended = true;
          socket = null;
          clearTimeout(watchdog);
          state('ended');
          return;
        }
        replace();
      };
      ws.onerror = () => ws.close();
    }
    // Waking up or getting a network back: do not wait out the backoff or the watchdog.
    const revive = () => {
      if (ended) return;
      delay = 1000;
      if (!socket) open();
      else if (socket.readyState !== WebSocket.OPEN && socket.readyState !== WebSocket.CONNECTING) replace();
    };
    window.addEventListener('online', revive);
    document.addEventListener('visibilitychange', () => { if (document.visibilityState === 'visible') revive(); });
    open();
    return {close() { ended = true; clearTimeout(retry); clearTimeout(watchdog); if (socket) socket.close(); }};
  };
})();
