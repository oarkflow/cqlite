'use strict';
// A collapsible JSON tree as HTML (<details> elements, so it needs no script).
const { escapeHtml, parseJson } = require('./values');

function scalar(v) {
  if (v === null) return '<span class="cq-j-null">null</span>';
  switch (typeof v) {
    case 'string': return `<span class="cq-j-str">"${escapeHtml(v.length > 400 ? v.slice(0, 399) + '…' : v)}"</span>`;
    case 'number': return `<span class="cq-j-num">${escapeHtml(String(v))}</span>`;
    case 'boolean': return `<span class="cq-j-bool">${v}</span>`;
    default: return escapeHtml(String(v));
  }
}

function node(key, value, depth, open, budget) {
  const label = key === undefined ? '' : `<span class="cq-j-key">${escapeHtml(String(key))}</span>: `;
  if (--budget.left < 0) return `<div class="cq-j-row">${label}<span class="cq-j-more">… truncated</span></div>`;
  if (value !== null && typeof value === 'object') {
    const isArr = Array.isArray(value);
    const entries = isArr ? value.map((v, i) => [i, v]) : Object.entries(value);
    const summary = isArr ? `[${entries.length}]` : `{${entries.length}}`;
    if (!entries.length) return `<div class="cq-j-row">${label}<span class="cq-j-empty">${isArr ? '[]' : '{}'}</span></div>`;
    const kids = entries.map(([k, v]) => node(k, v, depth + 1, open, budget)).join('');
    return `<details class="cq-j-node"${depth < open ? ' open' : ''}><summary>${label}<span class="cq-j-sum">${summary}</span></summary><div class="cq-j-kids">${kids}</div></details>`;
  }
  return `<div class="cq-j-row">${label}${scalar(value)}</div>`;
}

// renderJson draws value (an object, or JSON text) as a tree. open is how many levels start
// expanded; maxNodes bounds the work for a huge document.
function renderJson(value, options = {}) {
  let v = value;
  if (typeof v === 'string') {
    const parsed = parseJson(v);
    if (parsed !== undefined) v = parsed;
  }
  return `<div class="cq-jsonview">${node(undefined, v, 0, options.open === undefined ? 2 : options.open, { left: options.maxNodes || 5000 })}</div>`;
}

module.exports = { renderJson };
