// Plain-English text for conditions, values and times. Works on the JSON of
// the rule language, so the builder and the rules list read the same way.

export const OPERATORS = [
  ['gt', 'is above'],
  ['gte', 'is at or above'],
  ['lt', 'is below'],
  ['lte', 'is at or below'],
  ['crosses_above', 'crosses above'],
  ['crosses_below', 'crosses below'],
];

const words = Object.fromEntries(OPERATORS);

export function describeOperand(o) {
  if (!o || typeof o !== 'object') return '?';
  if ('value' in o) return String(o.value) === '' ? '…' : String(o.value);
  if ('price' in o) return 'price';
  if ('field' in o) {
    const parts = String(o.field).split('.').filter((p) => p && !/^\d+$/.test(p));
    return parts.length ? parts[parts.length - 1] : '?';
  }
  if ('news' in o) return 'news';
  if ('indicator' in o) {
    const { name, interval, output, ...rest } = o.indicator || {};
    const params = Object.values(rest).map(String);
    const line = output && output !== name ? ` ${String(output).replace(/_/g, ' ')}` : '';
    return `${String(name || '?').toUpperCase()}${line}(${[...params, interval].filter(Boolean).join(', ')})`;
  }
  return '?';
}

// isFreshNews spots the canonical news rule: news > 0 (or >= 1) reads "fresh news".
function isFreshNews(c) {
  if (!c.left || !('news' in c.left) || !c.right || !('value' in c.right)) return false;
  return (c.op === 'gt' && Number(c.right.value) === 0) || (c.op === 'gte' && Number(c.right.value) === 1);
}

export function describe(cond, nested = false) {
  if (!cond || typeof cond !== 'object') return '?';
  const mode = Array.isArray(cond.all) ? 'all' : Array.isArray(cond.any) ? 'any' : '';
  if (mode) {
    const parts = cond[mode].map((c) => describe(c, true));
    if (parts.length === 0) return mode === 'all' ? '(empty ALL group)' : '(empty ANY group)';
    const text = parts.join(mode === 'all' ? ' AND ' : ' OR ');
    return nested && parts.length > 1 ? `(${text})` : text;
  }
  if (isFreshNews(cond)) return 'fresh news';
  return `${describeOperand(cond.left)} ${words[cond.op] || cond.op || '?'} ${describeOperand(cond.right)}`;
}

// operands lists every operand of a condition tree.
export function operands(cond) {
  if (!cond || typeof cond !== 'object') return [];
  for (const mode of ['all', 'any']) {
    if (Array.isArray(cond[mode])) return cond[mode].flatMap(operands);
  }
  return [cond.left, cond.right].filter((o) => o && typeof o === 'object');
}

// isDaily mirrors the engine: a 1day indicator, a field or news makes a daily rule.
export function isDaily(cond) {
  return operands(cond).some((o) => 'field' in o || 'news' in o || (o.indicator && o.indicator.interval === '1day'));
}

// intradayIndicator names the first indicator a daily backtest cannot run, or ''.
export function intradayIndicator(cond) {
  const o = operands(cond).find((x) => x.indicator && x.indicator.interval && x.indicator.interval !== '1day');
  return o ? `${String(o.indicator.name).toUpperCase()} on ${o.indicator.interval}` : '';
}

// onFeed tells whether a symbol depends on the WebSocket feed: EVAL: symbols get ticks only from /eval/ticks.
export const onFeed = (symbol) => !String(symbol).startsWith('EVAL:');

export function formatNumber(v) {
  if (typeof v !== 'number') return JSON.stringify(v);
  if (Number.isInteger(v)) return v.toLocaleString('en-US');
  return String(Number(v.toPrecision(8)));
}

export function formatValues(values) {
  if (!values || typeof values !== 'object') return '';
  return Object.entries(values)
    .map(([k, v]) => `${k} ${formatNumber(v)}`)
    .join('  ·  ');
}

export function ago(date, now) {
  const s = Math.max(0, Math.round((now - date) / 1000));
  if (s < 60) return `${s} s ago`;
  const m = Math.floor(s / 60);
  if (m < 60) return `${m} min ago`;
  const h = Math.floor(m / 60);
  if (h < 48) return `${h} h ago`;
  return `${Math.floor(h / 24)} d ago`;
}

// candleDate formats the UTC date of a daily candle: "11 Nov 2026".
export function candleDate(date) {
  return date.toLocaleDateString('en-GB', { day: 'numeric', month: 'short', year: 'numeric', timeZone: 'UTC' });
}

export function localTime(date) {
  const today = new Date();
  const time = date.toLocaleTimeString([], { hour: '2-digit', minute: '2-digit', second: '2-digit', hour12: false });
  if (date.toDateString() === today.toDateString()) return time;
  return `${date.toLocaleDateString([], { day: '2-digit', month: 'short' })} ${time}`;
}
