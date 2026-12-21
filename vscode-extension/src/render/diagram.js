'use strict';
// Relationship diagrams as SVG. renderKinds draws a Sambandha model (kinds, their fields, and the
// links between them, labelled with the lifecycle); renderSchemaDiagram draws SQL tables and
// their foreign keys. Both lay boxes out in a grid ordered so linked boxes sit near each other.
const { escapeHtml } = require('./values');

const ROW = 18, HEAD = 26, PAD = 8, GAPX = 90, GAPY = 40, CHAR = 6.6;
const LIFE = { OWNED: '#e15759', 'OWNED-BY': '#f28e2b', SHARED: '#4e79a7', REFERENCED: '#76b7b2' };
const clip = (s, n) => (String(s).length > n ? String(s).slice(0, n - 1) + '…' : String(s));

// layout positions boxes ({name, rows}) in columns, breadth-first from the most-linked box.
function layout(boxes, edges, maxWidth) {
  const byName = new Map(boxes.map(b => [b.name, b]));
  const degree = new Map(boxes.map(b => [b.name, 0]));
  for (const e of edges) { degree.set(e.from, (degree.get(e.from) || 0) + 1); degree.set(e.to, (degree.get(e.to) || 0) + 1); }
  const order = [], seen = new Set();
  const roots = [...boxes].sort((a, b) => degree.get(b.name) - degree.get(a.name) || a.name.localeCompare(b.name));
  for (const r of roots) {
    if (seen.has(r.name)) continue;
    const queue = [r.name]; seen.add(r.name);
    while (queue.length) {
      const n = queue.shift(); order.push(byName.get(n));
      for (const e of edges) {
        const o = e.from === n ? e.to : e.to === n ? e.from : null;
        if (o && byName.has(o) && !seen.has(o)) { seen.add(o); queue.push(o); }
      }
    }
  }
  for (const b of boxes) {
    b.w = Math.max(120, Math.max(b.name.length + 4, ...b.rows.map(r => clip(r.text, 40).length + (r.tag ? r.tag.length + 2 : 0) + 3)) * CHAR);
    b.h = HEAD + b.rows.length * ROW + PAD;
  }
  let x = 20, y = 20, rowH = 0, width = 0;
  for (const b of order) {
    if (x + b.w > maxWidth && x > 20) { x = 20; y += rowH + GAPY; rowH = 0; }
    b.x = x; b.y = y; x += b.w + GAPX; rowH = Math.max(rowH, b.h); width = Math.max(width, x - GAPX + 20);
  }
  return { width: Math.max(width, 200), height: y + rowH + 20 };
}

function anchor(a, b) {
  // connect from the side of a that faces b
  const ac = [a.x + a.w / 2, a.y + a.h / 2], bc = [b.x + b.w / 2, b.y + b.h / 2];
  if (a === b) return [a.x + a.w, a.y + HEAD / 2];
  if (Math.abs(bc[0] - ac[0]) * a.h > Math.abs(bc[1] - ac[1]) * a.w) return [bc[0] > ac[0] ? a.x + a.w : a.x, Math.min(Math.max(bc[1], a.y + 4), a.y + a.h - 4)];
  return [Math.min(Math.max(bc[0], a.x + 4), a.x + a.w - 4), bc[1] > ac[1] ? a.y + a.h : a.y];
}

function draw(boxes, edges, size, label) {
  const byName = new Map(boxes.map(b => [b.name, b]));
  let out = `<defs><marker id="cq-arrow" viewBox="0 0 10 10" refX="9" refY="5" markerWidth="7" markerHeight="7" orient="auto-start-reverse"><path d="M0,0 L10,5 L0,10 z" fill="context-stroke"/></marker></defs>`;
  edges.forEach(e => {
    const a = byName.get(e.from), b = byName.get(e.to);
    if (!a || !b) return;
    const color = e.color || 'var(--vscode-descriptionForeground,#999)';
    if (a === b) {
      const [x, y] = anchor(a, a);
      out += `<path d="M${x},${y} h26 v34 h-26" fill="none" stroke="${color}" stroke-width="1.5" marker-end="url(#cq-arrow)"/><text x="${x + 30}" y="${y + 20}" fill="${color}" font-size="10">${escapeHtml(e.label || '')}</text>`;
      return;
    }
    const [x1, y1] = anchor(a, b), [x2, y2] = anchor(b, a);
    out += `<line x1="${x1.toFixed(1)}" y1="${y1.toFixed(1)}" x2="${x2.toFixed(1)}" y2="${y2.toFixed(1)}" stroke="${color}" stroke-width="1.5" ${e.dashed ? 'stroke-dasharray="5 3"' : ''} marker-end="url(#cq-arrow)"><title>${escapeHtml(e.title || e.label || '')}</title></line>`;
    if (e.label) out += `<text x="${((x1 + x2) / 2).toFixed(1)}" y="${((y1 + y2) / 2 - 4).toFixed(1)}" text-anchor="middle" fill="${color}" font-size="10" paint-order="stroke" stroke="var(--vscode-editor-background,#1e1e1e)" stroke-width="3">${escapeHtml(e.label)}</text>`;
  });
  for (const b of boxes) {
    out += `<g><rect x="${b.x}" y="${b.y}" width="${b.w.toFixed(1)}" height="${b.h}" rx="5" fill="var(--vscode-editorWidget-background,#252526)" stroke="${b.accent || 'var(--vscode-panel-border,#555)'}" stroke-width="1.5"/>`;
    out += `<path d="M${b.x},${b.y + HEAD} v-${HEAD - 5} a5,5 0 0 1 5,-5 h${(b.w - 10).toFixed(1)} a5,5 0 0 1 5,5 v${HEAD - 5} z" fill="${b.accent || 'var(--vscode-panel-border,#555)'}" fill-opacity=".35"/>`;
    out += `<text x="${b.x + 8}" y="${b.y + 17}" font-weight="600" fill="var(--vscode-foreground,#ccc)">${escapeHtml(b.title || b.name)}${b.badge ? `<tspan font-weight="400" font-size="10" fill="var(--vscode-descriptionForeground,#999)"> ${escapeHtml(b.badge)}</tspan>` : ''}</text>`;
    b.rows.forEach((r, i) => {
      const ty = b.y + HEAD + i * ROW + 13;
      out += `<text x="${b.x + 8}" y="${ty}" fill="${r.link ? 'var(--vscode-textLink-foreground,#3794ff)' : 'var(--vscode-foreground,#ccc)'}" ${r.bold ? 'font-weight="600"' : ''}>${escapeHtml(clip(r.text, 40))}</text>`;
      if (r.tag) out += `<text x="${(b.x + b.w - 8).toFixed(1)}" y="${ty}" text-anchor="end" font-size="10" fill="var(--vscode-descriptionForeground,#999)">${escapeHtml(r.tag)}</text>`;
    });
    out += '</g>';
  }
  return `<svg class="cq-diagram" xmlns="http://www.w3.org/2000/svg" viewBox="0 0 ${size.width.toFixed(0)} ${size.height.toFixed(0)}" width="100%" style="max-width:${size.width.toFixed(0)}px" font-family="var(--vscode-editor-font-family, monospace)" font-size="12" role="img" aria-label="${escapeHtml(label)}">${out}</svg>`;
}

const empty = m => `<div class="cq-empty">${escapeHtml(m)}</div>`;

// renderKinds draws the model that the bridge's sambandhaKinds returns: {kinds, adopted}.
function renderKinds(model, options = {}) {
  const kinds = (model && model.kinds) || [];
  if (!kinds.length) return empty('No things or relations are declared yet.');
  const adopted = new Set((model.adopted || []).map(String));
  const edges = [];
  const boxes = kinds.map(k => ({
    name: k.name, badge: k.relation ? 'relation' : 'thing', accent: k.relation ? '#f28e2b' : '#4e79a7',
    rows: (k.fields || []).map(f => {
      if (f.link) edges.push({ from: k.name, to: f.type, label: f.name + (f.array ? '[]' : ''), color: LIFE[f.lifecycle] || undefined, dashed: f.lifecycle === 'REFERENCED', title: `${k.name}.${f.name} → ${f.type} ${f.lifecycle || ''}`.trim() });
      return { text: `${f.naturalKey ? '🔑 ' : ''}${f.name}: ${f.type}${f.array ? '[]' : ''}`, tag: f.lifecycle || '', link: !!f.link, bold: !!f.naturalKey };
    }),
  }));
  if (adopted.size) boxes.forEach(b => { if (adopted.has(b.name.toLowerCase()) || adopted.has(b.name)) b.badge += ' · adopted'; });
  const size = layout(boxes, edges, options.width || 900);
  const legend = Object.entries(LIFE).map(([k, c]) => `<span class="cq-key"><i style="background:${c}"></i>${k}</span>`).join('');
  return `<div class="cq-legend">${legend}</div>` + draw(boxes, edges, size, `model with ${kinds.length} kinds`);
}

// renderSchemaDiagram draws the bridge's schema response: objects with columns and foreignKeys.
function renderSchemaDiagram(schema, options = {}) {
  const objects = ((schema && schema.objects) || []).filter(o => o.type === 'table' || o.type === 'view');
  if (!objects.length) return empty('No tables to draw.');
  const names = new Set(objects.map(o => o.name));
  const edges = [];
  const boxes = objects.map(o => {
    const fkCols = new Set();
    for (const fk of o.foreignKeys || []) {
      (fk.from || fk.columns || []).forEach(c => fkCols.add(c));
      if (names.has(fk.table)) edges.push({ from: o.name, to: fk.table, label: (fk.from || fk.columns || []).join(', '), title: `${o.name}(${(fk.from || fk.columns || []).join(', ')}) → ${fk.table}(${(fk.to || []).join(', ')})` });
    }
    return {
      name: o.name, badge: o.type, accent: o.type === 'view' ? '#b07aa1' : undefined,
      rows: (o.columns || []).map(c => ({ text: `${c.primaryKey ? '🔑 ' : ''}${c.name}`, tag: c.type || '', link: fkCols.has(c.name), bold: !!c.primaryKey })),
    };
  });
  return draw(boxes, edges, layout(boxes, edges, options.width || 900), `schema with ${objects.length} tables`);
}

module.exports = { renderKinds, renderSchemaDiagram, layout };
