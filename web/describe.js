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
  if ('indicator' in o) {
    const spec = o.indicator || {};
    const params = Object.entries(spec)
      .filter(([k]) => k !== 'name' && k !== 'interval')
      .map(([, v]) => String(v));
    return `${String(spec.name || '?').toUpperCase()}(${[...params, spec.interval].filter(Boolean).join(', ')})`;
  }
  return '?';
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
  return `${describeOperand(cond.left)} ${words[cond.op] || cond.op || '?'} ${describeOperand(cond.right)}`;
}

// isDaily mirrors the engine: a 1day indicator or a field makes a daily rule.
export function isDaily(cond) {
  if (!cond || typeof cond !== 'object') return false;
  for (const mode of ['all', 'any']) {
    if (Array.isArray(cond[mode])) return cond[mode].some(isDaily);
  }
  return [cond.left, cond.right].some(
    (o) => o && typeof o === 'object' && ('field' in o || (o.indicator && o.indicator.interval === '1day')),
  );
}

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

export function localTime(date) {
  const today = new Date();
  const time = date.toLocaleTimeString([], { hour: '2-digit', minute: '2-digit', second: '2-digit', hour12: false });
  if (date.toDateString() === today.toDateString()) return time;
  return `${date.toLocaleDateString([], { day: '2-digit', month: 'short' })} ${time}`;
}
