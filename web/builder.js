// The visual condition builder: a tree of ALL/ANY groups and comparison rows
// that produces exactly the JSON of the rule language, and maps an API error
// path such as condition.all[1].left back to the node that caused it.
import { OPERATORS } from './describe.js';
import { el, field, select } from './dom.js';

const KINDS = [
  ['price', 'Price'],
  ['value', 'Value'],
  ['indicator', 'Indicator'],
  ['field', 'Fundamental'],
];
const INTERVALS = ['1min', '5min', '15min', '30min', '1h', '2h', '4h', '1day'].map((i) => [i, i === '1day' ? '1day (daily)' : i]);

function operand(kind = 'price', from = {}) {
  return { kind, value: '', name: 'rsi', interval: '5min', period: '14', extra: {}, path: '', ...from };
}

function comparison() {
  return { kind: 'cmp', left: operand('price'), op: 'crosses_above', right: operand('value') };
}

function group(mode = 'all', children = []) {
  return { kind: 'group', mode, children };
}

function operandFromJSON(o) {
  if (!o || typeof o !== 'object') return operand('value');
  if ('value' in o) return operand('value', { value: String(o.value) });
  if ('field' in o) return operand('field', { path: String(o.field) });
  if ('indicator' in o) {
    const { name = '', interval = '5min', time_period: period, ...extra } = o.indicator || {};
    return operand('indicator', { name, interval, period: period === undefined ? '' : String(period), extra });
  }
  return operand('price');
}

function nodeFromJSON(c) {
  for (const mode of ['all', 'any']) {
    if (c && Array.isArray(c[mode])) return group(mode, c[mode].map(nodeFromJSON));
  }
  return { kind: 'cmp', left: operandFromJSON(c && c.left), op: (c && c.op) || 'gt', right: operandFromJSON(c && c.right) };
}

// A number the user typed travels as a number; anything else travels as typed,
// so the engine names the path and says what to fix.
function numeric(text) {
  const n = Number(text);
  return text.trim() !== '' && Number.isFinite(n) ? n : text;
}

function operandJSON(o) {
  switch (o.kind) {
    case 'value':
      return { value: numeric(o.value) };
    case 'indicator': {
      const spec = { name: o.name.trim(), interval: o.interval };
      if (o.period.trim() !== '') spec.time_period = numeric(o.period);
      return { indicator: { ...spec, ...o.extra } };
    }
    case 'field':
      return { field: o.path.trim() };
    default:
      return { price: {} };
  }
}

export function createBuilder(container, onChange) {
  let root = group('all', [comparison()]);
  let elements = new Map();

  function toJSON(node) {
    if (node.kind === 'group') {
      return { [node.mode]: node.children.map(toJSON) };
    }
    return { left: operandJSON(node.left), op: node.op, right: operandJSON(node.right) };
  }

  function changed() {
    container.querySelectorAll('.invalid').forEach((n) => n.classList.remove('invalid'));
    onChange();
  }

  function rerender() {
    elements = new Map();
    container.replaceChildren(renderGroup(root, null, 'condition'));
    changed();
  }

  function renderOperand(o, path, side) {
    const box = el('div', { className: `operand kind-${o.kind}` });
    const kind = select(KINDS, o.kind, {
      'aria-label': `${side} operand type`,
      onchange: (e) => {
        o.kind = e.target.value;
        rerender();
      },
    });
    const input = (key, props) =>
      el('input', {
        value: o[key],
        oninput: (e) => {
          o[key] = e.target.value;
          changed();
        },
        ...props,
      });

    const parts = [field(`${side} operand type`, kind, true)];
    if (o.kind === 'value') {
      parts.push(field('number', input('value', { inputMode: 'decimal', placeholder: '1.085', className: 'num w-num' }), true));
    } else if (o.kind === 'indicator') {
      parts.push(
        field('name', input('name', { list: 'indicator-names', placeholder: 'rsi', className: 'w-name', spellcheck: 'false' })),
        field('interval', select(INTERVALS, o.interval, { onchange: (e) => { o.interval = e.target.value; changed(); } })),
        field('period', input('period', { inputMode: 'numeric', placeholder: '14', className: 'num w-period' })),
      );
    } else if (o.kind === 'field') {
      parts.push(field('path', input('path', { list: 'field-paths', placeholder: 'statistics.valuations_metrics.trailing_pe', className: 'w-path', spellcheck: 'false' })));
    }
    box.append(...parts);
    elements.set(path, box);
    return box;
  }

  function renderComparison(node, parent, path) {
    const row = el('div', { className: 'cmp' }, [
      renderOperand(node.left, `${path}.left`, 'Left'),
      field('operator', select(OPERATORS, node.op, { className: 'op', onchange: (e) => { node.op = e.target.value; changed(); } }), true),
      renderOperand(node.right, `${path}.right`, 'Right'),
      el('button', {
        type: 'button',
        className: 'icon ghost',
        title: 'Remove this condition',
        'aria-label': 'Remove this condition',
        text: '×',
        onclick: () => {
          parent.children.splice(parent.children.indexOf(node), 1);
          rerender();
        },
      }),
    ]);
    elements.set(path, row);
    return row;
  }

  function renderGroup(node, parent, path) {
    const head = el('div', { className: 'group-head' }, [
      field('match', select([['all', 'ALL of'], ['any', 'ANY of']], node.mode, {
        className: 'mode',
        onchange: (e) => {
          node.mode = e.target.value;
          rerender();
        },
      }), true),
      el('span', { className: 'muted', text: node.mode === 'all' ? 'every condition must hold' : 'one condition is enough' }),
      el('span', { className: 'spacer' }),
      el('button', { type: 'button', className: 'ghost small', text: '+ Condition', onclick: () => { node.children.push(comparison()); rerender(); } }),
      el('button', { type: 'button', className: 'ghost small', text: '+ Group', onclick: () => { node.children.push(group(node.mode === 'all' ? 'any' : 'all', [comparison()])); rerender(); } }),
      parent && el('button', {
        type: 'button',
        className: 'icon ghost',
        title: 'Remove this group',
        'aria-label': 'Remove this group',
        text: '×',
        onclick: () => {
          parent.children.splice(parent.children.indexOf(node), 1);
          rerender();
        },
      }),
    ]);
    const body = el('div', { className: 'group-body' });
    node.children.forEach((child, i) => {
      const childPath = `${path}.${node.mode}[${i}]`;
      body.append(child.kind === 'group' ? renderGroup(child, node, childPath) : renderComparison(child, node, childPath));
    });
    if (node.children.length === 0) body.append(el('p', { className: 'muted small', text: 'Empty group: add a condition.' }));

    const box = el('div', { className: `group mode-${node.mode}` }, [head, body]);
    elements.set(path, box);
    return box;
  }

  // The first render does not notify: the caller is still being constructed.
  container.replaceChildren(renderGroup(root, null, 'condition'));

  return {
    condition: () => toJSON(root),
    load(json) {
      const node = nodeFromJSON(json);
      root = node.kind === 'group' ? node : group('all', [node]);
      rerender();
    },
    // highlight marks the deepest node whose path prefixes the error path.
    highlight(errorPath) {
      let best = '';
      for (const path of elements.keys()) {
        const prefix = errorPath === path || errorPath.startsWith(`${path}.`) || errorPath.startsWith(`${path}[`);
        if (prefix && path.length > best.length) best = path;
      }
      if (!best) return false;
      const node = elements.get(best);
      node.classList.add('invalid');
      node.scrollIntoView({ block: 'nearest', behavior: 'smooth' });
      return true;
    },
  };
}
