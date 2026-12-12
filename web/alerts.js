// The live alerts feed: polls GET /alerts with since = the newest detected_at
// seen, dedupes by alert_id and shows the newest first.
import { api } from './api.js';
import { ago, formatValues, localTime } from './describe.js';
import { el } from './dom.js';

const POLL_MS = 2000;
const MAX_SHOWN = 300;
const MAX_SEEN = 5000;

export function createFeed({ list, empty, count, status, statusText, ruleName, onAlert, onUnseen }) {
  let user = '';
  let since = '';
  let sinceMs = 0;
  let loaded = false;
  let timer = 0;
  let generation = 0;
  let total = 0;
  let seen = new Set();
  let rows = [];

  function setStatus(state, text) {
    status.dataset.state = state;
    statusText.textContent = text;
  }

  function row(alert, fresh) {
    const triggered = new Date(alert.triggered_at);
    const detected = new Date(alert.detected_at);
    const lagMs = detected - triggered;
    const agoEl = el('span', { className: 'ago num', text: ago(triggered, Date.now()) });
    const name = ruleName(alert.rule_id) || `rule #${alert.rule_id}`;

    const node = el('article', { className: `alert${fresh ? ' fresh' : ''}` }, [
      el('div', { className: 'alert-head' }, [
        el('span', { className: 'chip strong', text: alert.symbol }),
        el('span', { className: 'alert-rule', text: name, title: name }),
        el('span', { className: 'spacer' }),
        el('time', { className: 'num', dateTime: alert.triggered_at, text: localTime(triggered), title: alert.triggered_at }),
      ]),
      el('div', { className: 'alert-body' }, [
        el('span', { className: 'values num', text: formatValues(alert.values) }),
        el('span', { className: 'spacer' }),
        agoEl,
      ]),
      Number.isFinite(lagMs) && lagMs >= 0 && lagMs < 3600000
        ? el('div', { className: 'lag muted small num', text: `detected ${(lagMs / 1000).toFixed(2)} s after the tick` })
        : null,
    ]);
    return { node, agoEl, triggered };
  }

  async function poll(gen) {
    let data;
    try {
      data = await api.alerts(user, since);
    } catch (err) {
      if (gen !== generation) return;
      setStatus('down', `retrying: ${err.message}`);
      timer = setTimeout(() => poll(gen), POLL_MS * 2);
      return;
    }
    if (gen !== generation) return;
    setStatus('ok', 'live');

    const initial = !loaded;
    loaded = true;
    const fresh = [];
    for (const alert of data.alerts || []) {
      const detectedMs = Date.parse(alert.detected_at);
      if (detectedMs > sinceMs) {
        sinceMs = detectedMs;
        since = alert.detected_at;
      }
      if (seen.has(alert.alert_id)) continue;
      if (seen.size >= MAX_SEEN) seen = new Set([...seen].slice(MAX_SEEN / 2));
      seen.add(alert.alert_id);
      fresh.push(alert);
    }

    for (const alert of fresh) {
      const r = row(alert, !initial);
      rows.unshift(r);
      list.prepend(r.node);
      onAlert(alert, r.triggered);
    }
    while (rows.length > MAX_SHOWN) rows.pop().node.remove();
    total += fresh.length;
    count.textContent = total ? String(total) : '';
    empty.hidden = total > 0;
    if (!initial && fresh.length) onUnseen(fresh.length);

    timer = setTimeout(() => poll(gen), POLL_MS);
  }

  return {
    start(id) {
      clearTimeout(timer);
      generation += 1;
      user = id;
      since = '';
      sinceMs = 0;
      loaded = false;
      total = 0;
      seen = new Set();
      rows = [];
      list.replaceChildren();
      count.textContent = '';
      empty.hidden = false;
      setStatus('wait', 'connecting…');
      poll(generation);
    },
    tick(now) {
      for (const r of rows) r.agoEl.textContent = ago(r.triggered, now);
    },
  };
}
