// el builds an element. Text enters only through textContent: server and user
// strings never reach innerHTML.
export function el(tag, props = {}, children = []) {
  const node = document.createElement(tag);
  for (const [key, value] of Object.entries(props)) {
    if (value === undefined || value === null || value === false) continue;
    if (key === 'text') node.textContent = value;
    else if (key === 'className') node.className = value;
    else if (key === 'dataset') Object.assign(node.dataset, value);
    else if (key.startsWith('on')) node.addEventListener(key.slice(2), value);
    else if (key in node && typeof value !== 'string') node[key] = value;
    else node.setAttribute(key, value === true ? '' : value);
  }
  for (const child of [].concat(children)) {
    if (child === null || child === undefined || child === false) continue;
    node.append(typeof child === 'string' ? document.createTextNode(child) : child);
  }
  return node;
}

// field wraps a control in a label; hidden captions stay readable to screen readers.
export function field(caption, control, hidden = false) {
  return el('label', { className: 'field' }, [el('span', { className: hidden ? 'sr-only' : 'caption', text: caption }), control]);
}

export function select(options, value, props = {}) {
  const node = el('select', props);
  for (const [v, label] of options) node.append(el('option', { value: v, text: label }));
  node.value = value;
  return node;
}
