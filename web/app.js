// The trader page: identity and health, the rule form, and the wiring between
// the builder, the rules list and the alerts feed.
import { api, health } from './api.js';
import { createFeed } from './alerts.js';
import { createBuilder } from './builder.js';
import { describe, isDaily, onFeed } from './describe.js';
import { el } from './dom.js';
import { createMarket } from './market.js';
import { createNotifier } from './notify.js';
import { createRules } from './rules.js';
import { TEMPLATES } from './templates.js';

const USER_KEY = 'alert-engine.user';
const QUICK = ['EUR/USD', 'BTC/USD', 'ETH/USD', 'GBP/USD', 'XAU/USD', 'AAPL', 'MSFT', 'SPY'];
const MAX_NAME = 120;

const $ = (id) => document.getElementById(id);
const form = $('rule-form');
const nameInput = $('rule-name');
const symbolInput = $('symbol-input');
const message = $('form-message');
let symbols = [];
let user = '';
let unseen = 0;

function request() {
  const condition = builder.condition();
  const name = nameInput.value.trim() || `${symbols.join(', ')}: ${describe(condition)}`.slice(0, MAX_NAME);
  return { name, symbols: [...symbols], condition };
}

function refresh() {
  const body = request();
  const daily = isDaily(body.condition);
  $('summary-badge').textContent = daily ? 'daily' : 'stream';
  $('summary-badge').className = `badge ${daily ? 'daily' : 'stream'}`;
  $('summary-text').textContent = `${symbols.length ? symbols.join(', ') : 'No symbol yet'}: ${describe(body.condition)}`;
  nameInput.placeholder = `${symbols.join(', ')}: ${describe(body.condition)}`.slice(0, MAX_NAME);
  $('preview').textContent = `${api.rulePath(user)}\n${JSON.stringify(body, null, 2)}`;
  for (const button of $('quick-symbols').children) button.setAttribute('aria-pressed', String(symbols.includes(button.dataset.symbol)));
}

function showMessage(text, kind) {
  message.textContent = text;
  message.className = `message ${kind}`;
}

// renderChips warns on a symbol the price feed rejected, unless the rule is daily and needs no ticks.
function renderChips() {
  const stream = !isDaily(builder.condition());
  $('symbol-chips').replaceChildren(
    ...symbols.map((s) =>
      el('span', {
        className: `chip removable${stream && onFeed(s) && market.rejected(s) ? ' warn' : ''}`,
        title: stream && onFeed(s) && market.rejected(s) ? `${s} is not on the live price feed, so a stream rule cannot fire for it` : undefined,
      }, [
        s,
        el('button', { type: 'button', className: 'chip-x', 'aria-label': `Remove ${s}`, text: '×', onclick: () => setSymbols(symbols.filter((x) => x !== s)) }),
      ]),
    ),
  );
  refresh();
}

// showError shows an error and marks the input its "path: reason" points at.
function showError(text) {
  showMessage(text, 'error');
  const path = text.split(':')[0];
  if (path.startsWith('condition')) builder.highlight(path);
  else if (path.startsWith('symbols')) {
    $('symbols-box').classList.add('invalid');
    symbolInput.focus();
  } else if (path.startsWith('name')) nameInput.classList.add('invalid');
}

function setSymbols(next) {
  symbols = [...new Set(next.map((s) => s.trim().toUpperCase()).filter(Boolean))];
  $('symbols-box').classList.remove('invalid');
  renderChips();
}

const builder = createBuilder($('builder'), () => {
  if (message.classList.contains('error')) showMessage('', '');
  renderChips();
});

const market = createMarket({
  box: $('market'),
  text: $('market-text'),
  onChange() {
    renderChips();
    rules.repaintFeed();
  },
});

const notifier = createNotifier($('notify'));

function selectRule(rule) {
  rules.select(rule ? rule.rule_id : 0);
  feed.filter(rule ? rule.rule_id : 0, rule ? rule.name : '');
}

const rules = createRules({
  list: $('rules'),
  empty: $('rules-empty'),
  count: $('rules-count'),
  error: $('rules-error'),
  search: $('rules-search'),
  rejected: (symbol) => market.rejected(symbol),
  onSelect: selectRule,
  onUse(rule) {
    nameInput.value = `${rule.name} (copy)`;
    setSymbols(rule.symbols || []);
    builder.load(rule.condition);
    form.scrollIntoView({ behavior: 'smooth', block: 'start' });
    nameInput.focus();
  },
});

const feed = createFeed({
  list: $('alerts'),
  empty: $('alerts-empty'),
  cleared: $('alerts-cleared'),
  count: $('alerts-count'),
  status: $('feed-status'),
  statusText: $('feed-text'),
  filterBar: $('alerts-filter'),
  filterText: $('alerts-filter-text'),
  ruleOf: (id) => rules.rule(id),
  onAlert: (alert, at) => rules.noteAlert(alert, at),
  onFresh(alerts, ruleName) {
    notifier.show(alerts, ruleName);
    if (!document.hidden) return;
    unseen += alerts.length;
    document.title = `(${unseen}) Alert Engine`;
  },
});

async function switchUser(id) {
  user = id;
  localStorage.setItem(USER_KEY, id);
  refresh();
  await rules.switchUser(id);
  feed.start(id);
}

async function submit(event) {
  event.preventDefault();
  if (symbolInput.value.trim()) setSymbols([...symbols, ...symbolInput.value.split(/[\s,]+/)]);
  symbolInput.value = '';
  const body = request();

  // The obvious mistakes are caught here and shown exactly like the engine's 400s.
  const mistake = symbols.length === 0 ? ['symbols', 'add at least one symbol, e.g. EUR/USD or AAPL'] : builder.check();
  if (mistake) {
    showError(`${mistake[0]}: ${mistake[1]}`);
    return;
  }

  const button = $('submit');
  button.disabled = true;
  showMessage('Creating…', 'muted');

  let created;
  try {
    created = await api.createRule(user, body);
  } catch (err) {
    showError(err.message);
    return;
  } finally {
    button.disabled = false;
  }

  showMessage(`Rule #${created.rule_id} is live: "${body.name}".`, 'ok');
  nameInput.value = '';
  await rules.load();
}

function init() {
  const stored = localStorage.getItem(USER_KEY);
  const id = stored || `trader-${Math.random().toString(16).slice(2, 6)}`;
  const userInput = $('user');
  userInput.value = id;
  userInput.addEventListener('change', () => {
    const next = userInput.value.trim();
    if (next && next !== user) switchUser(next);
    else userInput.value = user;
  });

  for (const t of TEMPLATES) {
    $('templates').append(
      el('button', {
        type: 'button',
        className: 'ghost small',
        text: t.label,
        onclick: () => {
          nameInput.value = t.name;
          setSymbols(t.symbols);
          builder.load(t.condition);
          showMessage('', '');
        },
      }),
    );
  }
  for (const s of QUICK) {
    $('quick-symbols').append(
      el('button', {
        type: 'button',
        className: 'quick-chip',
        dataset: { symbol: s },
        text: s,
        onclick: () => setSymbols(symbols.includes(s) ? symbols.filter((x) => x !== s) : [...symbols, s]),
      }),
    );
  }

  symbolInput.addEventListener('keydown', (e) => {
    const text = symbolInput.value.trim();
    if ((e.key === 'Enter' || e.key === ',') && text) {
      e.preventDefault();
      setSymbols([...symbols, ...text.split(/[\s,]+/)]);
      symbolInput.value = '';
    } else if (e.key === 'Backspace' && !symbolInput.value && symbols.length) {
      setSymbols(symbols.slice(0, -1));
    }
  });
  nameInput.addEventListener('input', () => {
    nameInput.classList.remove('invalid');
    refresh();
  });
  form.addEventListener('submit', submit);
  $('rules-refresh').addEventListener('click', () => rules.load());
  $('alerts-clear').addEventListener('click', () => feed.clear());
  $('alerts-all').addEventListener('click', () => selectRule(null));
  document.addEventListener('keydown', (e) => {
    if (e.key === 'Escape' && !$('alerts-filter').hidden) selectRule(null);
  });
  document.addEventListener('visibilitychange', () => {
    if (document.hidden) return;
    unseen = 0;
    document.title = 'Alert Engine';
  });

  setSymbols(['EUR/USD']);
  switchUser(id);
  pollHealth();
  setInterval(pollHealth, 10000);
  market.start();
  setInterval(() => {
    const now = Date.now();
    feed.tick(now);
    rules.tick(now);
    market.tick(now);
  }, 1000);
}

async function pollHealth() {
  const box = $('health');
  try {
    const h = await health();
    box.dataset.state = h.status === 'ok' ? 'ok' : 'down';
    $('health-text').textContent = `${h.status} · ${h.version}`;
  } catch {
    box.dataset.state = 'down';
    $('health-text').textContent = 'engine unreachable';
  }
}

init();
