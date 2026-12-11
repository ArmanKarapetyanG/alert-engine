'use strict';

// Event stream check. It proves what alert delivery will rely on: events pass
// the proxy one by one, and after any reconnect the stream resumes from the
// last event this page has seen. Server data goes in with textContent only.
(() => {
  const el = (id) => document.getElementById(id);
  let lastSeq = 0;
  let reconnects = 0;
  let source = null;

  function countReconnect(state) {
    reconnects += 1;
    el('reconnects').textContent = String(reconnects);
    el('stream').textContent = state;
  }

  function connect() {
    const url = '/api/stream-test' + (lastSeq > 0 ? '?after=' + lastSeq : '');
    source = new EventSource(url);
    source.onopen = () => {
      el('stream').textContent = 'connected';
    };
    source.addEventListener('tick', (event) => {
      const data = JSON.parse(event.data);
      if (data.n <= lastSeq) {
        return; // already shown
      }
      lastSeq = data.n;
      el('last').textContent = String(data.n);
      el('resumed').textContent = String(data.resumed_from);
    });
    source.onerror = () => {
      if (source.readyState === EventSource.CLOSED) {
        // Any non-200 answer, such as a 502 while the service restarts,
        // closes an EventSource for good: reopen it from the last event seen.
        countReconnect('reopening');
        setTimeout(connect, 1000);
        return;
      }
      countReconnect('reconnecting'); // EventSource retries by itself
    };
  }

  async function refreshHealth() {
    try {
      const response = await fetch('/api/health', { cache: 'no-store' });
      const body = await response.json();
      el('version').textContent = body.version;
      el('health').textContent = body.status;
    } catch (err) {
      el('health').textContent = 'unreachable';
    }
  }

  connect();
  refreshHealth();
  setInterval(refreshHealth, 5000);
})();
