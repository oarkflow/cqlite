'use strict';
// The relationship atlas: one record in the middle, what it links to on the right, what links
// to it on the left, every edge drawn by its lifecycle. renderAtlas turns the bridge's
// sambandhaAtlas answer into SVG whose nodes carry data-kind and data-id, so a page can make
// them walkable. With blast=true it marks what removing the record would remove or block.
const { escapeHtml } = require('./values');

const LIFE = { OWNED: '#e15759', 'OWNED-BY': '#f28e2b', SHARED: '#4e79a7', REFERENCED: '#76b7b2' };
const KIND_COLORS = ['#4e79a7', '#f28e2b', '#59a14f', '#b07aa1', '#76b7b2', '#edc948', '#9c755f', '#e15759'];
const NODE_H = 26, GAP = 8, GROUP_GAP = 26, SIDE_W = 190, CARD_W = 300, MID = 110;
const clip = (s, n) => (String(s).length > n ? String(s).slice(0, n - 1) + '…' : String(s));

function kindColor(kind, order) {
  const i = order.indexOf(kind);
  return KIND_COLORS[(i < 0 ? order.push(kind) - 1 : i) % KIND_COLORS.length];
}

// What removing the focus does to each edge. An owned child goes with it; a record that is
// owned by it goes with it; a plain reference to it blocks the delete (the engine confirms).
function fate(edge, side) {
  if (side === 'out' && edge.lifecycle === 'OWNED') return 'removed';
  if (side === 'in' && edge.lifecycle === 'OWNED-BY') return 'removed';
  if (side === 'in' && edge.lifecycle === 'REFERENCED') return 'blocks';
  return 'kept';
}

function show(v) {
  if (v === null || v === undefined) return '∅';
  return typeof v === 'object' ? JSON.stringify(v) : String(v);
}

function renderAtlas(a, options = {}) {
  if (!a || !a.kind) return '<div class="cq-empty">Pick a thing or relation to start from.</div>';
  const colors = [];
  if (!a.exists) {
    const when = a.asOf ? `at transaction ${a.asOf}` : 'yet';
    return `<div class="cq-empty">${a.id ? `${escapeHtml(a.kind)} #${a.id} did not exist ${escapeHtml(when)}.` : `There are no ${escapeHtml(a.kind)} records ${escapeHtml(a.asOf ? 'at transaction ' + a.asOf : 'yet')}.`}</div>`;
  }
  const blast = !!options.blast && !a.asOf;
  const scalars = (a.fields || []).filter(f => !f.link);
  // the focus card: its field values, with what changed since then marked when travelling in time
  const rows = scalars.map(f => {
    const now = a.values[f.name];
    const live = a.live ? a.live[f.name] : undefined;
    const changed = a.live && show(live) !== show(now);
    return { name: f.name, value: show(now), live: changed ? show(live) : '', key: f.naturalKey };
  });
  const cardH = 44 + rows.length * 19 + 8;
  const groups = side => (side === 'out' ? a.out : a.in).filter(e => e.count > 0 || e.nodes.length);
  const heightOf = list => list.reduce((h, e) => h + 22 + e.nodes.length * (NODE_H + GAP) + (e.count > e.nodes.length ? 18 : 0) + GROUP_GAP, 0);
  const left = groups('in'), right = groups('out');
  const height = Math.max(cardH + 60, heightOf(left), heightOf(right)) + 20;
  const cx = SIDE_W + MID, cy = Math.max(20, (height - cardH) / 2);
  const width = SIDE_W * 2 + MID * 2 + CARD_W;
  let edges = '', nodes = '';
  const focusY = cy + cardH / 2;

  function column(list, side) {
    let y = 14;
    for (const e of list) {
      const x = side === 'in' ? 0 : width - SIDE_W;
      const color = LIFE[e.lifecycle] || 'var(--vscode-descriptionForeground,#999)';
      const f = blast ? fate(e, side) : 'kept';
      const tag = f === 'removed' ? ' · removed with it' : f === 'blocks' ? ' · blocks removal' : '';
      nodes += `<text x="${x}" y="${y + 12}" font-size="11" fill="${color}" font-weight="600">${escapeHtml(side === 'in' ? `${e.kind}.${e.field}` : `${e.field}${e.array ? '[]' : ''}`)}<tspan fill="var(--vscode-descriptionForeground,#999)" font-weight="400"> ${escapeHtml(e.lifecycle || '')} · ${e.count}${escapeHtml(tag)}</tspan></text>`;
      y += 22;
      for (const n of e.nodes) {
        const fill = kindColor(n.kind, colors);
        const stroke = f === 'removed' ? '#e15759' : f === 'blocks' ? '#edc948' : fill;
        const ex = side === 'in' ? x + SIDE_W : x, tx = side === 'in' ? cx : cx + CARD_W;
        edges += `<path d="M${ex},${y + NODE_H / 2} C${(ex + tx) / 2},${y + NODE_H / 2} ${(ex + tx) / 2},${focusY} ${tx},${focusY}" fill="none" stroke="${color}" stroke-width="1.5" ${e.lifecycle === 'REFERENCED' ? 'stroke-dasharray="5 3"' : ''} ${f === 'kept' && blast ? 'opacity=".35"' : ''} marker-end="url(#cq-aa)"/>`;
        nodes += `<g class="cq-anode" data-kind="${escapeHtml(n.kind)}" data-id="${n.id}" tabindex="0" role="button"><rect x="${x}" y="${y}" width="${SIDE_W}" height="${NODE_H}" rx="13" fill="${fill}" fill-opacity=".18" stroke="${stroke}" stroke-width="${f === 'kept' ? 1.2 : 2.4}"/><circle cx="${x + 13}" cy="${y + NODE_H / 2}" r="4.5" fill="${fill}"/><text x="${x + 24}" y="${y + 17}" font-size="12" fill="var(--vscode-foreground,#ccc)">${escapeHtml(clip(n.label, 22))}</text><title>${escapeHtml(`${n.kind} #${n.id} — ${n.label}\nclick to walk here`)}</title></g>`;
        y += NODE_H + GAP;
      }
      if (e.count > e.nodes.length) { nodes += `<text x="${x + 6}" y="${y + 8}" font-size="11" fill="var(--vscode-descriptionForeground,#999)">+ ${e.count - e.nodes.length} more</text>`; y += 18; }
      y += GROUP_GAP - 8;
    }
  }
  column(left, 'in');
  column(right, 'out');

  const accent = kindColor(a.kind, colors);
  const card = `<g class="cq-focus"><rect x="${cx}" y="${cy}" width="${CARD_W}" height="${cardH}" rx="8" fill="var(--vscode-editorWidget-background,#252526)" stroke="${accent}" stroke-width="2.5"/>
<path d="M${cx},${cy + 34} v-26 a8,8 0 0 1 8,-8 h${CARD_W - 16} a8,8 0 0 1 8,8 v26 z" fill="${accent}" fill-opacity=".35"/>
<text x="${cx + 12}" y="${cy + 22}" font-size="14" font-weight="700" fill="var(--vscode-foreground,#ccc)">${escapeHtml(clip(a.label, 28))}</text>
<text x="${cx + CARD_W - 12}" y="${cy + 22}" text-anchor="end" font-size="11" fill="var(--vscode-descriptionForeground,#999)">${escapeHtml(a.kind)} · ${a.relation ? 'relation' : 'thing'} #${a.id}${a.asOf ? ` · tx ${a.asOf}` : ''}</text>` +
    rows.map((r, i) => {
      const y = cy + 54 + i * 19;
      return `<text x="${cx + 12}" y="${y}" font-size="12" fill="var(--vscode-descriptionForeground,#999)">${r.key ? '🔑 ' : ''}${escapeHtml(r.name)}</text>` +
        `<text x="${cx + 120}" y="${y}" font-size="12" fill="${r.live ? '#f28e2b' : 'var(--vscode-foreground,#ccc)'}">${escapeHtml(clip(r.value, 26))}${r.live ? `<tspan fill="var(--vscode-descriptionForeground,#999)" font-size="11"> → now: ${escapeHtml(clip(r.live, 18))}</tspan>` : ''}</text>`;
    }).join('') + '</g>';

  const defs = `<defs><marker id="cq-aa" viewBox="0 0 10 10" refX="9" refY="5" markerWidth="6" markerHeight="6" orient="auto"><path d="M0,0 L10,5 L0,10 z" fill="context-stroke"/></marker></defs>`;
  return `<svg class="cq-atlas" xmlns="http://www.w3.org/2000/svg" viewBox="0 0 ${width} ${height}" width="100%" style="max-width:${width}px" font-family="var(--vscode-font-family,sans-serif)" role="img" aria-label="${escapeHtml(a.label)} and its relationships">${defs}${edges}${card}${nodes}</svg>`;
}

// renderImpact explains, in words, what the engine says removing the record does.
function renderImpact(a) {
  if (!a || !a.exists || !a.impact) return '';
  const item = (verb, label, hint) => {
    const r = a.impact[verb];
    if (!r) return '';
    const lines = String(r.text || '').split('\n').filter(l => l && !/^plan for:/i.test(l));
    return `<div class="cq-impact ${r.ok ? 'ok' : 'no'}"><b>${r.ok ? '✓' : '⛔'} ${escapeHtml(label)}</b> <span class="cq-hint">${escapeHtml(hint)}</span><div>${escapeHtml(lines.join(' · ') || (r.ok ? 'allowed' : 'refused'))}</div></div>`;
  };
  return item('delete', 'DELETE', 'keeps history') + item('purge', 'PURGE', 'erases history too');
}

module.exports = { renderAtlas, renderImpact, fate };
