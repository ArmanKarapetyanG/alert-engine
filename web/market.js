// The price feed in the header: polls GET /api/feed, keeps "last tick 3 s ago"
// fresh and tells the page which symbols Twelve Data rejected.
import { api } from './api.js';
import { ago } from './describe.js';

const POLL_MS = 5000;

export function createMarket({ box, text, onChange }) {
  let status = null;
  let rejected = new Set();
  let failed = '';

  function paint(now) {
    if (failed) {
      box.dataset.state = 'down';
      text.textContent = 'feed status unavailable';
      box.title = failed;
      return;
    }
    if (!status) return;

    const last = status.last_tick_at ? Date.parse(status.last_tick_at) : 0;
    const tick = last ? `last tick ${ago(last, now)}` : 'no tick yet';
    const subscribed = `${status.subscribed} symbol${status.subscribed === 1 ? '' : 's'}`;
    if (status.connected) {
      box.dataset.state = 'ok';
      text.textContent = `Feed live · ${subscribed} · ${tick}`;
    } else if (last) {
      box.dataset.state = 'wait';
      text.textContent = `Feed reconnecting · ${tick}`;
    } else {
      box.dataset.state = 'off';
      text.textContent = 'Feed off';
    }
    box.title = rejected.size
      ? `Twelve Data rejected: ${[...rejected].join(', ')}. Stream rules on these symbols cannot fire.`
      : 'Twelve Data WebSocket price feed: stream rules evaluate every tick it delivers';
  }

  async function poll() {
    try {
      status = await api.feed();
      failed = '';
    } catch (err) {
      failed = err.message;
    }

    const next = failed ? rejected : new Set(status.rejected || []);
    const same = next.size === rejected.size && [...next].every((s) => rejected.has(s));
    rejected = next;
    paint(Date.now());
    if (!same) onChange();
  }

  return {
    start() {
      poll();
      setInterval(poll, POLL_MS);
    },
    tick: paint,
    rejected: (symbol) => rejected.has(symbol),
  };
}
