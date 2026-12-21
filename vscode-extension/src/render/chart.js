'use strict';
// Charts as SVG strings: bar, line, pie and scatter, from the columns and rows of a result.
const { escapeHtml, inferColumnTypes, isNumericType } = require('./values');

const PALETTE = ['#4e79a7', '#f28e2b', '#e15759', '#76b7b2', '#59a14f', '#edc948', '#b07aa1', '#ff9da7', '#9c755f', '#bab0ab'];
const FG = 'var(--vscode-foreground, #cccccc)';
const GRID = 'var(--vscode-panel-border, rgba(128,128,128,.35))';
const MUTED = 'var(--vscode-descriptionForeground, #999999)';

// num turns a cell into a number, or NaN (decimals arrive as strings: "15", "10.50").
function num(v) {
  if (typeof v === 'number') return v;
  if (typeof v === 'string' && /^\s*-?\d+(\.\d+)?([eE][+-]?\d+)?\s*$/.test(v)) return Number(v);
  return NaN;
}

// niceTicks returns about `count` round tick values spanning [min, max].
function niceTicks(min, max, count = 5) {
  if (!Number.isFinite(min) || !Number.isFinite(max)) return [0, 1];
  if (min === max) { max = min + 1; if (min === 0) min = 0; }
  const rawStep = (max - min) / Math.max(1, count);
  const mag = Math.pow(10, Math.floor(Math.log10(rawStep)));
  const norm = rawStep / mag;
  const step = (norm < 1.5 ? 1 : norm < 3 ? 2 : norm < 7 ? 5 : 10) * mag;
  const start = Math.floor(min / step) * step;
  const ticks = [];
  for (let t = start; t <= max + step * 0.5 && ticks.length < 50; t += step) ticks.push(Number(t.toPrecision(12)));
  return ticks;
}

function fmt(n) {
  const a = Math.abs(n);
  if (a >= 1e9) return (n / 1e9).toFixed(1).replace(/\.0$/, '') + 'B';
  if (a >= 1e6) return (n / 1e6).toFixed(1).replace(/\.0$/, '') + 'M';
  if (a >= 1e4) return (n / 1e3).toFixed(1).replace(/\.0$/, '') + 'k';
  return Number.isInteger(n) ? String(n) : String(Number(n.toFixed(2)));
}

const clip = (s, n) => (String(s).length > n ? String(s).slice(0, n - 1) + '…' : String(s));

// suggestChart picks a chart for a result: {kind, x, ys}, or null when nothing numeric can be drawn.
function suggestChart(columns, rows, types) {
  types = types || inferColumnTypes(columns, rows);
  const numeric = types.map((t, i) => (isNumericType(t) ? i : -1)).filter(i => i >= 0);
  if (!numeric.length) return null;
  const labels = types.map((t, i) => (!isNumericType(t) ? i : -1)).filter(i => i >= 0);
  if (!labels.length) {
    if (numeric.length >= 2) return { kind: 'scatter', x: numeric[0], ys: [numeric[1]] };
    return { kind: 'bar', x: -1, ys: [numeric[0]] };
  }
  const x = labels.find(i => types[i] === 'date' || types[i] === 'datetime') ?? labels[0];
  const ys = numeric.filter(i => i !== x).slice(0, 6);
  const temporal = types[x] === 'date' || types[x] === 'datetime';
  return { kind: temporal ? 'line' : 'bar', x, ys };
}

function frame(width, height, body, label) {
  return `<svg class="cq-chart" xmlns="http://www.w3.org/2000/svg" viewBox="0 0 ${width} ${height}" width="100%" role="img" aria-label="${escapeHtml(label)}" font-family="var(--vscode-font-family, sans-serif)" font-size="11">${body}</svg>`;
}

function empty(message) { return `<div class="cq-empty">${escapeHtml(message)}</div>`; }

function legend(names, width, y) {
  let x = 8, out = '';
  names.forEach((n, i) => {
    const w = 18 + Math.min(String(n).length, 24) * 6.2;
    if (x + w > width) return;
    out += `<rect x="${x}" y="${y - 8}" width="10" height="10" rx="2" fill="${PALETTE[i % PALETTE.length]}"/><text x="${x + 14}" y="${y + 1}" fill="${FG}">${escapeHtml(clip(n, 24))}</text>`;
    x += w;
  });
  return out;
}

// renderChart draws spec ({kind, x, ys}) for the result. width and height size the viewBox.
function renderChart(spec, columns, rows, options = {}) {
  const width = options.width || 720, height = options.height || 360;
  if (!spec || !rows.length) return empty('Nothing to chart.');
  const label = `${spec.kind} chart of ${spec.ys.map(i => columns[i]).join(', ')}`;
  if (spec.kind === 'pie') return pie(spec, columns, rows, width, height, label);
  if (spec.kind === 'scatter') return scatter(spec, columns, rows, width, height, label);
  return cartesian(spec, columns, rows, width, height, label);
}

function cartesian(spec, columns, rows, width, height, label) {
  const MAX = 40;
  const data = rows.slice(0, MAX);
  const names = spec.ys.map(i => columns[i]);
  const series = spec.ys.map(i => data.map(r => num(r[i])));
  const cats = data.map((r, i) => (spec.x >= 0 ? (r[spec.x] === null || r[spec.x] === undefined ? 'NULL' : String(r[spec.x])) : String(i + 1)));
  const all = series.flat().filter(Number.isFinite);
  if (!all.length) return empty('The selected columns have no numeric values.');
  const ticks = niceTicks(Math.min(0, ...all), Math.max(0, ...all));
  const lo = ticks[0], hi = ticks[ticks.length - 1];
  const longest = Math.max(...cats.map(c => Math.min(c.length, 14)));
  const rotate = cats.length * longest * 6.5 > width - 80;
  const m = { l: 52, r: 16, t: names.length > 1 ? 30 : 14, b: rotate ? 24 + longest * 4.6 : 30 };
  const pw = width - m.l - m.r, ph = height - m.t - m.b;
  const y = v => m.t + ph - ((v - lo) / (hi - lo || 1)) * ph;
  let out = '';
  for (const t of ticks) {
    out += `<line x1="${m.l}" x2="${m.l + pw}" y1="${y(t).toFixed(1)}" y2="${y(t).toFixed(1)}" stroke="${GRID}" stroke-dasharray="${t === 0 ? '' : '2 3'}"/>`;
    out += `<text x="${m.l - 6}" y="${(y(t) + 3.5).toFixed(1)}" text-anchor="end" fill="${MUTED}">${escapeHtml(fmt(t))}</text>`;
  }
  const band = pw / cats.length;
  const xAt = i => m.l + band * (i + 0.5);
  if (spec.kind === 'bar') {
    const bw = Math.max(1, Math.min(48, (band * 0.8) / series.length));
    series.forEach((s, si) => s.forEach((v, i) => {
      if (!Number.isFinite(v)) return;
      const x0 = xAt(i) - (bw * series.length) / 2 + si * bw;
      const top = y(Math.max(v, 0)), bot = y(Math.min(v, 0));
      out += `<rect x="${x0.toFixed(1)}" y="${top.toFixed(1)}" width="${(bw - 1).toFixed(1)}" height="${Math.max(0.5, bot - top).toFixed(1)}" fill="${PALETTE[si % PALETTE.length]}" rx="1"><title>${escapeHtml(`${cats[i]} · ${names[si]}: ${v}`)}</title></rect>`;
    }));
  } else {
    series.forEach((s, si) => {
      const pts = s.map((v, i) => (Number.isFinite(v) ? [xAt(i), y(v), v, i] : null)).filter(Boolean);
      if (!pts.length) return;
      out += `<polyline fill="none" stroke="${PALETTE[si % PALETTE.length]}" stroke-width="2" points="${pts.map(p => p[0].toFixed(1) + ',' + p[1].toFixed(1)).join(' ')}"/>`;
      for (const p of pts) out += `<circle cx="${p[0].toFixed(1)}" cy="${p[1].toFixed(1)}" r="3" fill="${PALETTE[si % PALETTE.length]}"><title>${escapeHtml(`${cats[p[3]]} · ${names[si]}: ${p[2]}`)}</title></circle>`;
    });
  }
  const every = Math.ceil(cats.length / Math.max(1, Math.floor(pw / (rotate ? 14 : longest * 6.5 + 8))));
  cats.forEach((c, i) => {
    if (i % every) return;
    const x = xAt(i).toFixed(1), yy = (m.t + ph + 14).toFixed(1);
    out += rotate
      ? `<text transform="translate(${x},${yy}) rotate(-40)" text-anchor="end" fill="${MUTED}">${escapeHtml(clip(c, 16))}</text>`
      : `<text x="${x}" y="${yy}" text-anchor="middle" fill="${MUTED}">${escapeHtml(clip(c, 14))}</text>`;
  });
  out += `<line x1="${m.l}" x2="${m.l}" y1="${m.t}" y2="${m.t + ph}" stroke="${GRID}"/>`;
  if (names.length > 1) out += legend(names, width, 14);
  if (rows.length > MAX) out += `<text x="${width - 8}" y="${height - 4}" text-anchor="end" fill="${MUTED}">first ${MAX} of ${rows.length} rows</text>`;
  return frame(width, height, out, label);
}

function scatter(spec, columns, rows, width, height, label) {
  const pts = rows.map(r => [num(r[spec.x]), num(r[spec.ys[0]]), r]).filter(p => Number.isFinite(p[0]) && Number.isFinite(p[1])).slice(0, 2000);
  if (!pts.length) return empty('The selected columns have no numeric pairs.');
  const xt = niceTicks(Math.min(...pts.map(p => p[0])), Math.max(...pts.map(p => p[0])));
  const yt = niceTicks(Math.min(...pts.map(p => p[1])), Math.max(...pts.map(p => p[1])));
  const m = { l: 52, r: 16, t: 14, b: 34 };
  const pw = width - m.l - m.r, ph = height - m.t - m.b;
  const X = v => m.l + ((v - xt[0]) / (xt[xt.length - 1] - xt[0] || 1)) * pw;
  const Y = v => m.t + ph - ((v - yt[0]) / (yt[yt.length - 1] - yt[0] || 1)) * ph;
  let out = '';
  for (const t of yt) out += `<line x1="${m.l}" x2="${m.l + pw}" y1="${Y(t).toFixed(1)}" y2="${Y(t).toFixed(1)}" stroke="${GRID}" stroke-dasharray="2 3"/><text x="${m.l - 6}" y="${(Y(t) + 3.5).toFixed(1)}" text-anchor="end" fill="${MUTED}">${escapeHtml(fmt(t))}</text>`;
  for (const t of xt) out += `<text x="${X(t).toFixed(1)}" y="${m.t + ph + 14}" text-anchor="middle" fill="${MUTED}">${escapeHtml(fmt(t))}</text>`;
  for (const p of pts) out += `<circle cx="${X(p[0]).toFixed(1)}" cy="${Y(p[1]).toFixed(1)}" r="3.5" fill="${PALETTE[0]}" fill-opacity=".75"><title>${escapeHtml(`${columns[spec.x]}: ${p[0]}, ${columns[spec.ys[0]]}: ${p[1]}`)}</title></circle>`;
  out += `<text x="${m.l + pw / 2}" y="${height - 4}" text-anchor="middle" fill="${FG}">${escapeHtml(columns[spec.x])}</text>`;
  out += `<text transform="translate(12,${m.t + ph / 2}) rotate(-90)" text-anchor="middle" fill="${FG}">${escapeHtml(columns[spec.ys[0]])}</text>`;
  return frame(width, height, out, label);
}

function pie(spec, columns, rows, width, height, label) {
  const MAX = 12;
  let items = rows.map((r, i) => ({ name: spec.x >= 0 ? String(r[spec.x]) : String(i + 1), v: num(r[spec.ys[0]]) })).filter(d => Number.isFinite(d.v) && d.v > 0);
  if (!items.length) return empty('A pie chart needs positive values.');
  items.sort((a, b) => b.v - a.v);
  if (items.length > MAX) {
    const rest = items.slice(MAX - 1).reduce((s, d) => s + d.v, 0);
    items = items.slice(0, MAX - 1).concat([{ name: 'other', v: rest }]);
  }
  const total = items.reduce((s, d) => s + d.v, 0);
  const cx = Math.min(width * 0.32, height / 2), cy = height / 2, r = Math.min(cy - 12, cx - 12);
  let out = '', a0 = -Math.PI / 2;
  items.forEach((d, i) => {
    const a1 = a0 + (d.v / total) * Math.PI * 2;
    const large = a1 - a0 > Math.PI ? 1 : 0;
    const p = (a, rr) => `${(cx + Math.cos(a) * rr).toFixed(2)},${(cy + Math.sin(a) * rr).toFixed(2)}`;
    const path = items.length === 1
      ? `M ${cx - r},${cy} a ${r},${r} 0 1,0 ${2 * r},0 a ${r},${r} 0 1,0 ${-2 * r},0`
      : `M ${cx},${cy} L ${p(a0, r)} A ${r},${r} 0 ${large} 1 ${p(a1, r)} Z`;
    out += `<path d="${path}" fill="${PALETTE[i % PALETTE.length]}" stroke="var(--vscode-editor-background, #1e1e1e)" stroke-width="1"><title>${escapeHtml(`${d.name}: ${d.v} (${((d.v / total) * 100).toFixed(1)}%)`)}</title></path>`;
    const ly = 22 + i * 18;
    out += `<rect x="${cx * 2 + 16}" y="${ly - 9}" width="11" height="11" rx="2" fill="${PALETTE[i % PALETTE.length]}"/><text x="${cx * 2 + 32}" y="${ly}" fill="${FG}">${escapeHtml(clip(d.name, 28))} · ${((d.v / total) * 100).toFixed(1)}%</text>`;
    a0 = a1;
  });
  return frame(width, height, out, label);
}

module.exports = { suggestChart, renderChart, niceTicks, num, PALETTE };
