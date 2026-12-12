// The rules list: what is active, how often it fired in this view, backtests
// and a two-step delete. Cards are kept across reloads so an open backtest
// stays on screen.
import { api } from './api.js';
import { ago, describe, formatValues, isDaily } from './describe.js';
import { el, field } from './dom.js';

const ARM_MS = 3000;

export function createRules({ list, empty, count, error, onUse }) {
  let user = '';
  let cards = new Map();
  const stats = new Map();

  function badge(cond) {
    const daily = isDaily(cond);
    return el('span', {
      className: `badge ${daily ? 'daily' : 'stream'}`,
      text: daily ? 'daily' : 'stream',
      title: daily ? 'Evaluated on daily candles' : 'Evaluated on every live tick',
    });
  }

  function chips(symbols) {
    return el('span', { className: 'chips' }, symbols.map((s) => el('span', { className: 'chip', text: s })));
  }

  async function backtest(rule, card) {
    const days = card.days.value || '30';
    card.results.replaceChildren(el('p', { className: 'muted small', text: `Running ${days}-day backtest…` }));

    let data;
    try {
      data = await api.backtest(user, rule.rule_id, days);
    } catch (err) {
      card.results.replaceChildren(el('p', { className: 'message error', text: `Backtest failed: ${err.message}` }));
      return;
    }

    const alerts = data.alerts || [];
    const out = [el('p', { className: 'small', text: `${alerts.length} alert${alerts.length === 1 ? '' : 's'} in the last ${days} days` })];
    for (const w of data.warnings || []) out.push(el('p', { className: 'message warn', text: String(w) }));
    if (alerts.length) {
      const rows = alerts.map((a) =>
        el('tr', {}, [
          el('td', { className: 'num', text: a.triggered_at }),
          el('td', {}, el('span', { className: 'chip', text: a.symbol })),
          el('td', { className: 'num values', text: formatValues(a.values) }),
        ]),
      );
      out.push(
        el('table', { className: 'bt' }, [
          el('thead', {}, el('tr', {}, ['Date', 'Symbol', 'Values'].map((h) => el('th', { scope: 'col', text: h })))),
          el('tbody', {}, rows),
        ]),
      );
    }
    card.results.replaceChildren(...out);
  }

  async function remove(rule, card) {
    if (!card.del.classList.contains('armed')) {
      card.del.classList.add('armed');
      card.del.textContent = 'Confirm delete';
      setTimeout(() => {
        card.del.classList.remove('armed');
        card.del.textContent = 'Delete';
      }, ARM_MS);
      return;
    }

    card.del.disabled = true;
    try {
      await api.deleteRule(user, rule.rule_id);
      await load();
    } catch (err) {
      card.del.disabled = false;
      card.results.replaceChildren(el('p', { className: 'message error', text: `Delete failed: ${err.message}` }));
    }
  }

  function createCard(rule) {
    const card = {};
    card.meta = el('span', { className: 'meta num' });
    card.days = el('input', { type: 'number', min: '1', max: '365', value: '30', className: 'num w-days' });
    card.results = el('div', { className: 'results' });
    card.del = el('button', { type: 'button', className: 'danger small', text: 'Delete', onclick: () => remove(rule, card) });
    card.root = el('article', { className: 'rule' }, [
      el('div', { className: 'rule-head' }, [
        el('span', { className: 'rule-name', text: rule.name || `rule ${rule.rule_id}` }),
        badge(rule.condition),
        el('span', { className: 'spacer' }),
        el('span', { className: 'muted small num', text: `#${rule.rule_id}` }),
      ]),
      el('div', { className: 'rule-body' }, [chips(rule.symbols || []), el('span', { className: 'cond', text: describe(rule.condition) })]),
      el('div', { className: 'rule-foot' }, [
        card.meta,
        el('span', { className: 'spacer' }),
        field('Backtest days', card.days, true),
        el('button', { type: 'button', className: 'ghost small', text: 'Backtest', onclick: () => backtest(rule, card) }),
        el('button', { type: 'button', className: 'ghost small', text: 'Copy to builder', onclick: () => onUse(rule) }),
        card.del,
      ]),
      card.results,
    ]);
    return card;
  }

  function paintMeta(id, now) {
    const card = cards.get(id);
    if (!card) return;
    const s = stats.get(id);
    card.meta.textContent = s ? `${s.count} alert${s.count === 1 ? '' : 's'} · last ${ago(s.last, now)}` : 'no alerts yet';
    card.root.classList.toggle('fired', Boolean(s));
  }

  async function load() {
    const forUser = user;
    let data;
    try {
      data = await api.rules(forUser);
    } catch (err) {
      error.textContent = `Could not load rules: ${err.message}`;
      return;
    }
    if (forUser !== user) return;
    error.textContent = '';

    const next = new Map();
    const rules = data.rules || [];
    for (const rule of rules) next.set(rule.rule_id, cards.get(rule.rule_id) || createCard(rule));
    cards = next;
    list.replaceChildren(...[...next.values()].reverse().map((c) => c.root));
    count.textContent = rules.length ? String(rules.length) : '';
    empty.hidden = rules.length > 0;
    rules.forEach((r) => {
      cards.get(r.rule_id).rule = r;
      paintMeta(r.rule_id, Date.now());
    });
  }

  return {
    load,
    switchUser(id) {
      user = id;
      cards = new Map();
      stats.clear();
      list.replaceChildren();
      return load();
    },
    name(id) {
      const card = cards.get(id);
      return card && card.rule ? card.rule.name : '';
    },
    noteAlert(alert, at) {
      const s = stats.get(alert.rule_id) || { count: 0, last: at };
      s.count += 1;
      if (at > s.last) s.last = at;
      stats.set(alert.rule_id, s);
      paintMeta(alert.rule_id, Date.now());
    },
    tick(now) {
      for (const id of cards.keys()) paintMeta(id, now);
    },
  };
}
