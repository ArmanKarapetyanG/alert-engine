// The trader page: identity and health, the rule form, and the wiring between
// the builder, the rules list and the alerts feed.
import { api, health } from './api.js';
import { createFeed } from './alerts.js';
import { createBuilder } from './builder.js';
import { describe, isDaily } from './describe.js';
import { el } from './dom.js';
import { createRules } from './rules.js';

const USER_KEY = 'alert-engine.user';
const QUICK = ['EUR/USD', 'BTC/USD', 'ETH/USD', 'GBP/USD', 'XAU/USD', 'AAPL', 'MSFT', 'SPY'];
const MAX_NAME = 120;

const TEMPLATES = [
  {
    label: 'Price crosses a level',
    name: 'EUR/USD breaks 1.085',
    symbols: ['EUR/USD'],
    condition: { all: [{ left: { price: {} }, op: 'crosses_above', right: { value: 1.085 } }] },
  },
  {
    label: 'RSI oversold (5min)',
    name: 'BTC/USD oversold',
    symbols: ['BTC/USD'],
    condition: { all: [{ left: { indicator: { name: 'rsi', interval: '5min', time_period: 14 } }, op: 'lt', right: { value: 30 } }] },
  },
  {
    label: 'Price above SMA 20 (daily)',
    name: 'AAPL above its 20-day average',
    symbols: ['AAPL'],
    condition: { all: [{ left: { price: {} }, op: 'crosses_above', right: { indicator: { name: 'sma', interval: '1day', time_period: 20 } } }] },
  },
  {
    label: 'Earnings beat, RSI < 45',
    name: 'Earnings beat on a pullback',
    symbols: ['AAPL', 'MSFT'],
    condition: {
      all: [
        { left: { field: 'earnings.earnings.0.surprise_prc' }, op: 'gt', right: { value: 0 } },
        { left: { indicator: { name: 'rsi', interval: '1day', time_period: 14 } }, op: 'lt', right: { value: 45 } },
      ],
    },
  },
];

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

function renderChips() {
  $('symbol-chips').replaceChildren(
    ...symbols.map((s) =>
      el('span', { className: 'chip removable' }, [
        s,
        el('button', { type: 'button', className: 'chip-x', 'aria-label': `Remove ${s}`, text: '×', onclick: () => setSymbols(symbols.filter((x) => x !== s)) }),
      ]),
    ),
  );
  refresh();
}

function setSymbols(next) {
  symbols = [...new Set(next.map((s) => s.trim().toUpperCase()).filter(Boolean))];
  $('symbols-box').classList.remove('invalid');
  renderChips();
}

const builder = createBuilder($('builder'), () => {
  if (message.classList.contains('error')) showMessage('', '');
  refresh();
});

const rules = createRules({
  list: $('rules'),
  empty: $('rules-empty'),
  count: $('rules-count'),
  error: $('rules-error'),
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
  count: $('alerts-count'),
  status: $('feed-status'),
  statusText: $('feed-text'),
  ruleName: (id) => rules.name(id),
  onAlert: (alert, at) => rules.noteAlert(alert, at),
  onUnseen(n) {
    if (!document.hidden) return;
    unseen += n;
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
  const button = $('submit');
  button.disabled = true;
  showMessage('Creating…', 'muted');

  let created;
  try {
    created = await api.createRule(user, body);
  } catch (err) {
    showMessage(err.message, 'error');
    const path = err.message.split(':')[0];
    if (path.startsWith('condition')) builder.highlight(path);
    else if (path.startsWith('symbols')) $('symbols-box').classList.add('invalid');
    else if (path.startsWith('name')) nameInput.classList.add('invalid');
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
  document.addEventListener('visibilitychange', () => {
    if (document.hidden) return;
    unseen = 0;
    document.title = 'Alert Engine';
  });

  setSymbols(['EUR/USD']);
  switchUser(id);
  pollHealth();
  setInterval(pollHealth, 10000);
  setInterval(() => {
    const now = Date.now();
    feed.tick(now);
    rules.tick(now);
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
