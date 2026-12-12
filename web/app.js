'use strict';

// The status page: the service version and health, and a check of the event
// stream. The check proves what alert delivery will rely on: events pass the
// proxy one by one, and after any reconnect the stream resumes from the last
// event this page has seen.
(() => {
  let source = null;
  let lastSeq = 0;
  let reconnectCount = 0;

  // Server data enters the page only here, and only as text.
  function show(id, text) {
    document.getElementById(id).textContent = text;
  }

  function connect() {
    const url = '/api/stream-test' + (lastSeq > 0 ? '?after=' + lastSeq : '');
    source = new EventSource(url);

    source.onopen = () => {
      show('stream-state', 'connected');
    };

    source.addEventListener('tick', (event) => {
      const tick = JSON.parse(event.data);
      if (tick.n <= lastSeq) {
        return; // already shown
      }

      lastSeq = tick.n;
      show('last-event', String(tick.n));
      show('resumed-from', String(tick.resumed_from));
    });

    source.onerror = () => {
      reconnectCount += 1;
      show('reconnect-count', String(reconnectCount));

      // EventSource retries by itself, except after a non-200 answer, such as
      // a 502 while the service restarts: that closes it for good, so reopen
      // it from the last event seen.
      if (source.readyState === EventSource.CLOSED) {
        show('stream-state', 'reopening');
        setTimeout(connect, 1000);
        return;
      }

      show('stream-state', 'reconnecting');
    };
  }

  async function refreshHealth() {
    try {
      const response = await fetch('/api/health', { cache: 'no-store' });
      const health = await response.json();

      show('service-version', health.version);
      show('service-health', health.status);
    } catch (err) {
      show('service-health', 'unreachable');
    }
  }

  connect();
  refreshHealth();
  setInterval(refreshHealth, 5000);
})();
