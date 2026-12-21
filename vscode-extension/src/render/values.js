'use strict';
// Typed rendering of result values. Everything here returns strings (HTML or text) and has no
// dependency on VS Code or the DOM, so the same code runs in the extension host, in a webview,
// and in the tests. Every value is escaped: result data is untrusted.

const ESC = { '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' };
function escapeHtml(value) { return String(value).replace(/[&<>"']/g, c => ESC[c]); }

const RE = {
  uuid: /^[0-9a-f]{8}-[0-9a-f]{4}-[1-8][0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/i,
  date: /^\d{4}-\d{2}-\d{2}$/,
  datetime: /^\d{4}-\d{2}-\d{2}[T ]\d{2}:\d{2}(:\d{2}(\.\d+)?)?(Z|[+-]\d{2}:?\d{2})?$/,
  url: /^https?:\/\/[^\s<>"']+$/i,
  email: /^[^\s@<>"']+@[^\s@<>"']+\.[^\s@<>"']+$/,
  color: /^#(?:[0-9a-f]{3}|[0-9a-f]{6})$/i,
  int: /^-?\d+$/,
  decimal: /^-?\d+\.\d+$/,
  image: /^data:image\/(?:png|jpeg|gif|webp);base64,[A-Za-z0-9+/=]+$/,
  hexBlob: /^(?:X'|0x|\\x)[0-9a-f]+'?$/i,
};

function parseJson(text) {
  const t = text.trim();
  if (!(t.startsWith('{') && t.endsWith('}')) && !(t.startsWith('[') && t.endsWith(']'))) return undefined;
  try { return JSON.parse(t); } catch (_) { return undefined; }
}

function isGeoJson(v) {
  return !!v && typeof v === 'object' && !Array.isArray(v) && typeof v.type === 'string' &&
    (Array.isArray(v.coordinates) || Array.isArray(v.features) || (v.geometry && typeof v.geometry === 'object') || Array.isArray(v.geometries));
}

function isVector(v) {
  return Array.isArray(v) && v.length >= 3 && v.every(n => typeof n === 'number' && Number.isFinite(n));
}

// detectType names what a single value is: null, bool, int, float, decimal, date, datetime, uuid,
// url, email, color, image, blob, vector, geojson, json or text.
function detectType(value) {
  if (value === null || value === undefined) return 'null';
  switch (typeof value) {
    case 'boolean': return 'bool';
    case 'number': return Number.isInteger(value) ? 'int' : 'float';
    case 'bigint': return 'int';
    case 'object':
      if (isVector(value)) return 'vector';
      return isGeoJson(value) ? 'geojson' : 'json';
    case 'string': break;
    default: return 'text';
  }
  const s = value;
  if (s === '') return 'text';
  if (RE.image.test(s)) return 'image';
  if (RE.hexBlob.test(s) && s.length >= 6) return 'blob';
  if (RE.uuid.test(s)) return 'uuid';
  if (RE.datetime.test(s)) return 'datetime';
  if (RE.date.test(s)) return 'date';
  if (RE.url.test(s)) return 'url';
  if (RE.email.test(s)) return 'email';
  if (RE.color.test(s)) return 'color';
  const parsed = parseJson(s);
  if (parsed !== undefined) return isVector(parsed) ? 'vector' : isGeoJson(parsed) ? 'geojson' : 'json';
  if (RE.int.test(s) && s.length < 19) return 'int';
  if (RE.decimal.test(s)) return 'decimal';
  return 'text';
}

const NUMERIC = new Set(['int', 'float', 'decimal']);
function isNumericType(type) { return NUMERIC.has(type); }

// inferColumnTypes picks, for each column, the most common type among its non-null values
// (int and decimal together count as numeric), so a grid can align and style a whole column.
function inferColumnTypes(columns, rows) {
  return columns.map((_, c) => {
    const counts = {};
    let seen = 0;
    for (const row of rows) {
      const t = detectType(row[c]);
      if (t === 'null') continue;
      counts[t] = (counts[t] || 0) + 1;
      if (++seen >= 500) break;
    }
    const numeric = (counts.int || 0) + (counts.float || 0) + (counts.decimal || 0);
    let best = 'text', bestCount = 0;
    for (const [t, n] of Object.entries(counts)) if (!isNumericType(t) && n > bestCount) { best = t; bestCount = n; }
    if (numeric > bestCount) return counts.float || counts.decimal ? 'decimal' : 'int';
    return seen === 0 ? 'text' : best;
  });
}

function plain(value) {
  if (value === null || value === undefined) return 'NULL';
  if (typeof value === 'object') return JSON.stringify(value);
  return String(value);
}

function sparkline(values, w = 72, h = 16) {
  const min = Math.min(...values), max = Math.max(...values), span = max - min || 1;
  const pts = values.map((v, i) => `${(i / (values.length - 1) * (w - 2) + 1).toFixed(1)},${(h - 1 - ((v - min) / span) * (h - 2)).toFixed(1)}`).join(' ');
  return `<svg class="cq-spark" width="${w}" height="${h}" viewBox="0 0 ${w} ${h}" aria-hidden="true"><polyline fill="none" stroke="currentColor" stroke-width="1" points="${pts}"/></svg>`;
}

// formatCell renders one value as {html, text, type, align}. text is what a copy or export gets.
function formatCell(value, options = {}) {
  const max = options.maxLength || 160;
  const type = options.type && options.type !== 'text' ? detectTypeFor(value, options.type) : detectType(value);
  const clip = s => (s.length > max ? s.slice(0, max - 1) + '…' : s);
  const out = (html, text, align, extra) => ({ html, text, type, align: align || 'left', ...extra });
  switch (type) {
    case 'null': return out('<span class="cq-null">NULL</span>', 'NULL');
    case 'bool': return out(`<span class="cq-bool cq-${value ? 'true' : 'false'}">${value === true || value === 'true' ? '✓ true' : '✗ false'}</span>`, String(value));
    case 'int': case 'float': case 'decimal': return out(`<span class="cq-num">${escapeHtml(String(value))}</span>`, String(value), 'right');
    case 'date': case 'datetime': return out(`<span class="cq-date">${escapeHtml(String(value))}</span>`, String(value));
    case 'uuid': return out(`<span class="cq-uuid" title="${escapeHtml(value)}">${escapeHtml(String(value).slice(0, 8))}…</span>`, String(value));
    case 'url': return out(`<a class="cq-url" href="${escapeHtml(value)}" title="${escapeHtml(value)}">${escapeHtml(clip(value))}</a>`, String(value));
    case 'email': return out(`<a class="cq-email" href="mailto:${escapeHtml(value)}">${escapeHtml(value)}</a>`, String(value));
    case 'color': return out(`<span class="cq-swatch" style="background:${escapeHtml(value)}"></span><code>${escapeHtml(value)}</code>`, String(value));
    case 'image': return out(`<img class="cq-thumb" alt="image" src="${escapeHtml(value)}"/>`, String(value).slice(0, 40) + '…');
    case 'blob': {
      const bytes = Math.floor(String(value).replace(/^(?:X'|0x|\\x)/i, '').replace(/'$/, '').length / 2);
      return out(`<span class="cq-blob" title="${escapeHtml(clip(String(value)))}">blob · ${bytes} B</span>`, String(value));
    }
    case 'vector': {
      const v = Array.isArray(value) ? value : JSON.parse(value);
      return out(`${sparkline(v)}<span class="cq-vec"> ${v.length}d</span>`, JSON.stringify(v), 'left', { vector: v });
    }
    case 'geojson': case 'json': {
      const text = typeof value === 'string' ? value : JSON.stringify(value);
      return out(`<code class="cq-json" title="${escapeHtml(clip(text))}">${escapeHtml(clip(text))}</code>`, text);
    }
    default: {
      const text = String(value);
      return out(escapeHtml(clip(text)), text, 'left', text.length > max ? { clipped: true } : {});
    }
  }
}

// detectTypeFor honours a column's inferred type for values that only look like it
// (a bare "7" in a numeric column), and falls back to the value's own type otherwise.
function detectTypeFor(value, columnType) {
  const own = detectType(value);
  if (own === 'null') return 'null';
  if (isNumericType(columnType) && isNumericType(own)) return own;
  return own;
}

module.exports = { escapeHtml, detectType, inferColumnTypes, formatCell, isNumericType, isGeoJson, isVector, parseJson, plain, sparkline };
