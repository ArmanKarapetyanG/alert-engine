// The live alerts feed: polls GET /alerts with since = the newest detected_at
// seen, dedupes by alert_id and shows the newest first. Clear and the rule
// filter change only this view, never the stored alerts.
import { api } from './api.js';
import { ago, candleDate, formatValues, isDaily, localTime } from './describe.js';
import { el } from './dom.js';

const POLL_MS = 2000;
const MAX_SHOWN = 300;
const MAX_SEEN = 5000;

const DAY_MS = 86400000;

export function createFeed({ list, empty, cleared, count, status, statusText, filterBar, filterText, ruleOf, onAlert, onFresh }) {
  let user = '';
  let since = '';
  let sinceMs = 0;
  let loaded = false;
  let timer = 0;
  let generation = 0;
  let total = 0;
  let seen = new Set();
  let rows = [];
  let only = 0;

  function paintCount() {
    const shown = only ? rows.filter((r) => r.ruleID === only).length : rows.length;
    count.textContent = only ? `${shown} of ${rows.length}` : rows.length ? String(rows.length) : '';
    empty.hidden = total > 0;
    cleared.hidden = total === 0 || rows.length > 0;
  }

  function setStatus(state, text) {
    status.dataset.state = state;
    statusText.textContent = text;
  }

  // row tells a daily candle (triggered_at at midnight UTC of a daily rule) from a tick.
  function row(alert, fresh) {
    const triggered = new Date(alert.triggered_at);
    const detected = new Date(alert.detected_at);
    const rule = ruleOf(alert.rule_id);
    const name = (rule && rule.name) || `rule #${alert.rule_id}`;
    const candle = triggered.getTime() % DAY_MS === 0 && (!rule || isDaily(rule.condition));
    const since = candle ? detected : triggered;
    const lagMs = detected - triggered;
    const agoEl = el('span', { className: 'ago num', text: ago(since, Date.now()) });

    const when = candle
      ? el('time', { className: 'num', dateTime: alert.triggered_at, text: `daily candle of ${candleDate(triggered)}`, title: `Closed daily candle, ${alert.triggered_at}` })
      : el('time', { className: 'num', dateTime: alert.triggered_at, text: localTime(triggered), title: `Tick time ${alert.triggered_at}` });
    const lag = !candle && Number.isFinite(lagMs) && lagMs >= 0 && lagMs < 3600000 ? `detected ${(lagMs / 1000).toFixed(2)} s after the tick` : `detected ${localTime(detected)}`;
    const node = el('article', { className: `alert${fresh ? ' fresh' : ''}${candle ? ' daily' : ''}`, dataset: { rule: String(alert.rule_id) } }, [
      el('div', { className: 'alert-head' }, [
        el('span', { className: 'chip strong', text: alert.symbol }),
        el('span', { className: 'alert-rule', text: name, title: name }),
        el('span', { className: 'spacer' }),
        when,
      ]),
      el('div', { className: 'alert-body' }, [
        el('span', { className: 'values num', text: formatValues(alert.values) }),
        el('span', { className: 'spacer' }),
        agoEl,
      ]),
      el('div', { className: 'lag muted small num', text: lag }),
    ]);
    node.hidden = only !== 0 && only !== alert.rule_id;
    return { node, agoEl, since, ruleID: alert.rule_id };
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
    setStatus('ok', 'auto-updating');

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
      onAlert(alert, new Date(alert.triggered_at));
    }
    while (rows.length > MAX_SHOWN) rows.pop().node.remove();
    total += fresh.length;
    paintCount();
    if (!initial && fresh.length) onFresh(fresh, (id) => (ruleOf(id) || {}).name || `rule #${id}`);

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
      this.filter(0);
      setStatus('wait', 'connecting…');
      poll(generation);
    },
    clear() {
      rows = [];
      list.replaceChildren();
      paintCount();
    },
    // filter shows only the alerts of one rule; 0 shows all.
    filter(ruleID, label = '') {
      only = ruleID;
      for (const r of rows) r.node.hidden = only !== 0 && r.ruleID !== only;
      filterBar.hidden = only === 0;
      filterText.textContent = label;
      paintCount();
    },
    tick(now) {
      for (const r of rows) r.agoEl.textContent = ago(r.since, now);
    },
  };
}
