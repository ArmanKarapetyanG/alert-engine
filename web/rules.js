// The rules list: what is active, how often it fired in this view, backtests
// and a two-step delete. Cards are kept across reloads so an open backtest
// stays on screen. Clicking a card selects it to filter the alerts.
import { api } from './api.js';
import { ago, describe, formatValues, intradayIndicator, isDaily, onFeed } from './describe.js';
import { el, field } from './dom.js';

const ARM_MS = 3000;
const FILTER_FROM = 7;

export function createRules({ list, empty, count, error, search, rejected, onUse, onSelect }) {
  let user = '';
  let cards = new Map();
  let selected = 0;
  const stats = new Map();

  function badge(cond) {
    const daily = isDaily(cond);
    return el('span', {
      className: `badge ${daily ? 'daily' : 'stream'}`,
      text: daily ? 'daily' : 'stream',
      title: daily ? 'Evaluated on daily candles' : 'Evaluated on every live tick',
    });
  }

  // paintFeed marks the symbols of a stream rule that the price feed rejected: such a rule can never fire there.
  function paintFeed(card) {
    const stream = !isDaily(card.rule.condition);
    const dead = [];
    for (const chip of card.chips.children) {
      const bad = stream && onFeed(chip.textContent) && rejected(chip.textContent);
      chip.classList.toggle('warn', bad);
      chip.title = bad ? 'Twelve Data rejected this symbol on the price feed' : '';
      if (bad) dead.push(chip.textContent);
    }
    card.warn.textContent = dead.length
      ? `${dead.join(', ')}: not available on the live price feed, so this rule cannot fire for ${dead.length === 1 ? 'it' : 'them'}.`
      : '';
  }

  function applySearch() {
    const terms = search.value.trim().toUpperCase();
    let shown = 0;
    for (const card of cards.values()) {
      const text = `${card.rule.name} ${(card.rule.symbols || []).join(' ')}`.toUpperCase();
      card.root.hidden = terms !== '' && !text.includes(terms);
      if (!card.root.hidden) shown += 1;
    }
    count.textContent = terms ? `${shown} of ${cards.size}` : cards.size ? String(cards.size) : '';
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
    const card = { rule };
    const intraday = intradayIndicator(rule.condition);
    card.chips = el('span', { className: 'chips' }, (rule.symbols || []).map((s) => el('span', { className: 'chip', text: s })));
    card.warn = el('p', { className: 'message warn' });
    card.meta = el('span', { className: 'meta num' });
    card.days = el('input', { type: 'number', min: '1', max: '365', value: '30', className: 'num w-days' });
    card.results = el('div', { className: 'results' });
    card.del = el('button', { type: 'button', className: 'danger small', text: 'Delete', onclick: () => remove(rule, card) });
    card.root = el('article', {
      className: 'rule',
      title: 'Click to show only the alerts of this rule',
      onclick: (e) => {
        if (!e.target.closest('button, input, label, table')) onSelect(selected === rule.rule_id ? null : rule);
      },
    }, [
      el('div', { className: 'rule-head' }, [
        el('span', { className: 'rule-name', text: rule.name || `rule ${rule.rule_id}` }),
        badge(rule.condition),
        el('span', { className: 'spacer' }),
        el('span', { className: 'muted small num', text: `#${rule.rule_id}` }),
      ]),
      el('div', { className: 'rule-body' }, [card.chips, el('span', { className: 'cond', text: describe(rule.condition) })]),
      card.warn,
      el('div', { className: 'rule-foot' }, [
        card.meta,
        el('span', { className: 'spacer' }),
        field('Backtest days', card.days, true),
        el('button', {
          type: 'button',
          className: 'ghost small',
          text: 'Backtest',
          disabled: Boolean(intraday),
          title: intraday
            ? `Cannot be backtested: ${intraday} runs on the live stream, and only 1day indicators run on daily candles`
            : 'Replay this rule on past daily candles',
          onclick: () => backtest(rule, card),
        }),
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
    card.meta.textContent = s ? `${s.count} alert${s.count === 1 ? '' : 's'} · last ${ago(s.last, now)}` : 'no alerts in this session';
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
    empty.hidden = rules.length > 0;
    search.hidden = rules.length < FILTER_FROM;
    if (search.hidden) search.value = '';
    for (const r of rules) {
      const card = cards.get(r.rule_id);
      card.rule = r;
      card.root.classList.toggle('selected', r.rule_id === selected);
      paintFeed(card);
      paintMeta(r.rule_id, Date.now());
    }
    applySearch();
    if (selected && !cards.has(selected)) onSelect(null);
  }

  search.addEventListener('input', applySearch);

  return {
    load,
    switchUser(id) {
      user = id;
      selected = 0;
      cards = new Map();
      stats.clear();
      list.replaceChildren();
      return load();
    },
    rule(id) {
      const card = cards.get(id);
      return card ? card.rule : null;
    },
    select(id) {
      selected = id;
      for (const [cid, card] of cards) card.root.classList.toggle('selected', cid === id);
    },
    repaintFeed() {
      for (const card of cards.values()) paintFeed(card);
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
