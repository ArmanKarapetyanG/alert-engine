/**
 * @fileoverview The status page: the service version and health, and a check
 * of the event stream. The check proves what alert delivery will rely on:
 * events pass the proxy one by one, and after any reconnect the stream resumes
 * from the last event this page has seen.
 */
'use strict';

(() => {
  const STREAM_URL = '/api/stream-test';
  const HEALTH_URL = '/api/health';
  const REOPEN_DELAY_MS = 1000;
  const HEALTH_REFRESH_MS = 5000;

  /** @type {?EventSource} */
  let source = null;
  /** The number of the last tick shown: a reopened stream resumes after it. */
  let lastSeq = 0;
  let reconnectCount = 0;

  connect();
  refreshHealth();
  setInterval(refreshHealth, HEALTH_REFRESH_MS);

  /** Opens the event stream after the last tick shown. */
  function connect() {
    source = new EventSource(streamUrl());
    source.onopen = () => {
      show('stream-state', 'connected');
    };
    source.addEventListener('tick', showTick);
    source.onerror = recover;
  }

  /** @return {string} The stream URL, resuming after the last tick shown. */
  function streamUrl() {
    if (lastSeq > 0) {
      return `${STREAM_URL}?after=${lastSeq}`;
    }
    return STREAM_URL;
  }

  /**
   * Shows a tick and remembers its number.
   * @param {!MessageEvent<string>} event
   */
  function showTick(event) {
    const tick = JSON.parse(event.data);
    if (tick.n <= lastSeq) {
      return; // Already shown.
    }
    lastSeq = tick.n;
    show('last-event', String(tick.n));
    show('resumed-from', String(tick.resumed_from));
  }

  /**
   * Counts a lost connection and brings the stream back. EventSource retries
   * by itself, except after a non-200 answer, such as a 502 while the service
   * restarts: that closes it for good, so it is reopened from the last tick
   * shown.
   */
  function recover() {
    reconnectCount += 1;
    show('reconnect-count', String(reconnectCount));
    if (source.readyState !== EventSource.CLOSED) {
      show('stream-state', 'reconnecting');
      return;
    }
    show('stream-state', 'reopening');
    setTimeout(connect, REOPEN_DELAY_MS);
  }

  /** Shows the service version and health. */
  async function refreshHealth() {
    try {
      const response = await fetch(HEALTH_URL, {cache: 'no-store'});
      const health = await response.json();
      show('service-version', health.version);
      show('service-health', health.status);
    } catch (err) {
      show('service-health', 'unreachable');
    }
  }

  /**
   * Shows text in an element. Server data enters the page only here, and only
   * as text.
   * @param {string} id
   * @param {string} text
   */
  function show(id, text) {
    document.getElementById(id).textContent = text;
  }
})();
