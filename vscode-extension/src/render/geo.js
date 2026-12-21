'use strict';
// Maps as SVG: GeoJSON values, WKT, or latitude/longitude column pairs, drawn on an
// equirectangular projection fitted to the data. No tiles and no network: it shows shape and
// position, which is what a query result needs.
const { escapeHtml, detectType, parseJson, inferColumnTypes } = require('./values');

const LAT = /^(lat|latitude|y)$/i;
const LON = /^(lon|lng|long|longitude|x)$/i;

function parseWkt(text) {
  const m = /^\s*(POINT|LINESTRING|POLYGON|MULTIPOINT)\s*\((.*)\)\s*$/is.exec(text);
  if (!m) return null;
  const pair = s => s.trim().split(/\s+/).slice(0, 2).map(Number);
  const ring = s => s.split(',').map(pair);
  try {
    switch (m[1].toUpperCase()) {
      case 'POINT': return { type: 'Point', coordinates: pair(m[2]) };
      case 'MULTIPOINT': return { type: 'MultiPoint', coordinates: ring(m[2].replace(/[()]/g, '')) };
      case 'LINESTRING': return { type: 'LineString', coordinates: ring(m[2]) };
      case 'POLYGON': return { type: 'Polygon', coordinates: m[2].split(/\)\s*,\s*\(/).map(r => ring(r.replace(/[()]/g, ''))) };
    }
  } catch (_) { /* fall through */ }
  return null;
}

function geometriesOf(value) {
  let v = value;
  if (typeof v === 'string') { const p = parseJson(v); v = p !== undefined ? p : parseWkt(v); }
  if (!v || typeof v !== 'object') return [];
  switch (v.type) {
    case 'FeatureCollection': return (v.features || []).flatMap(f => geometriesOf(f).map(g => ({ ...g, props: f.properties || {} })));
    case 'Feature': return v.geometry ? geometriesOf(v.geometry).map(g => ({ ...g, props: v.properties || {} })) : [];
    case 'GeometryCollection': return (v.geometries || []).flatMap(geometriesOf);
    case 'Point': case 'MultiPoint': case 'LineString': case 'MultiLineString': case 'Polygon': case 'MultiPolygon':
      return Array.isArray(v.coordinates) ? [{ geometry: v }] : [];
    default: return [];
  }
}

function validPoint(c) { return Array.isArray(c) && c.length >= 2 && Math.abs(c[0]) <= 180 && Math.abs(c[1]) <= 90 && Number.isFinite(c[0]) && Number.isFinite(c[1]); }

// extractFeatures finds what a result can draw: GeoJSON/WKT columns, else a lat/lon column pair.
// Each feature is {geometry, label, props} with props the row's other columns.
function extractFeatures(columns, rows, types) {
  types = types || inferColumnTypes(columns, rows);
  const geoCols = columns.map((c, i) => i).filter(i => types[i] === 'geojson' || (types[i] === 'text' && rows.some(r => typeof r[i] === 'string' && parseWkt(r[i]))));
  const features = [];
  const labelCol = columns.findIndex((c, i) => types[i] === 'text' && !geoCols.includes(i));
  const propsOf = (r, skip) => Object.fromEntries(columns.map((c, i) => [c, r[i]]).filter(([, v], i) => !skip.includes(i) && v !== null && v !== undefined && typeof v !== 'object'));
  const labelOf = (r, i) => (labelCol >= 0 && r[labelCol] != null ? String(r[labelCol]) : `row ${i + 1}`);
  if (geoCols.length) {
    rows.forEach((r, ri) => {
      for (const gi of geoCols) {
        for (const g of geometriesOf(r[gi])) features.push({ geometry: g.geometry, label: labelOf(r, ri), props: { ...propsOf(r, geoCols), ...(g.props || {}) } });
      }
    });
    return features;
  }
  const lat = columns.findIndex(c => LAT.test(c) && !/^y$/i.test(c)), lon = columns.findIndex(c => LON.test(c) && !/^x$/i.test(c));
  const lat2 = lat >= 0 ? lat : columns.findIndex(c => /^y$/i.test(c)), lon2 = lon >= 0 ? lon : columns.findIndex(c => /^x$/i.test(c));
  if (lat2 >= 0 && lon2 >= 0) {
    rows.forEach((r, ri) => {
      const p = [Number(r[lon2]), Number(r[lat2])];
      if (validPoint(p)) features.push({ geometry: { type: 'Point', coordinates: p }, label: labelOf(r, ri), props: propsOf(r, [lat2, lon2]) });
    });
  }
  return features;
}

function coordsOf(g) {
  switch (g.type) {
    case 'Point': return [g.coordinates];
    case 'MultiPoint': case 'LineString': return g.coordinates;
    case 'MultiLineString': case 'Polygon': return g.coordinates.flat();
    case 'MultiPolygon': return g.coordinates.flat(2);
    default: return [];
  }
}

function nice(step) { const mag = Math.pow(10, Math.floor(Math.log10(step))); const n = step / mag; return (n >= 5 ? 5 : n >= 2 ? 2 : 1) * mag; }

// renderMap draws features. Each shape carries a <title> with its label and properties.
function renderMap(features, options = {}) {
  const width = options.width || 720, height = options.height || 420;
  const all = features.flatMap(f => coordsOf(f.geometry)).filter(validPoint);
  if (!all.length) return '<div class="cq-empty">No geometry to draw. A map needs a GeoJSON or WKT column, or latitude and longitude columns.</div>';
  let [minX, maxX] = [Math.min(...all.map(c => c[0])), Math.max(...all.map(c => c[0]))];
  let [minY, maxY] = [Math.min(...all.map(c => c[1])), Math.max(...all.map(c => c[1]))];
  if (maxX - minX < 1e-6) { minX -= 0.01; maxX += 0.01; }
  if (maxY - minY < 1e-6) { minY -= 0.01; maxY += 0.01; }
  const pad = 36;
  const kx = Math.cos(((minY + maxY) / 2) * Math.PI / 180) || 1; // keep shapes undistorted at this latitude
  const scale = Math.min((width - pad * 2) / ((maxX - minX) * kx), (height - pad * 2) / (maxY - minY));
  const ox = (width - (maxX - minX) * kx * scale) / 2, oy = (height - (maxY - minY) * scale) / 2;
  const X = lon => ox + (lon - minX) * kx * scale;
  const Y = lat => height - oy - (lat - minY) * scale;
  const P = c => `${X(c[0]).toFixed(1)},${Y(c[1]).toFixed(1)}`;
  let out = '';
  const step = nice(Math.max(maxX - minX, maxY - minY) / 5);
  for (let lon = Math.ceil(minX / step) * step; lon <= maxX; lon += step) out += `<line x1="${X(lon).toFixed(1)}" x2="${X(lon).toFixed(1)}" y1="${Y(maxY).toFixed(1)}" y2="${Y(minY).toFixed(1)}" stroke="var(--vscode-panel-border, rgba(128,128,128,.3))" stroke-dasharray="2 4"/><text x="${X(lon).toFixed(1)}" y="${height - 6}" text-anchor="middle" fill="var(--vscode-descriptionForeground,#999)" font-size="10">${escapeHtml(Number(lon.toFixed(4)))}°</text>`;
  for (let lat = Math.ceil(minY / step) * step; lat <= maxY; lat += step) out += `<line x1="${X(minX).toFixed(1)}" x2="${X(maxX).toFixed(1)}" y1="${Y(lat).toFixed(1)}" y2="${Y(lat).toFixed(1)}" stroke="var(--vscode-panel-border, rgba(128,128,128,.3))" stroke-dasharray="2 4"/><text x="4" y="${(Y(lat) - 3).toFixed(1)}" fill="var(--vscode-descriptionForeground,#999)" font-size="10">${escapeHtml(Number(lat.toFixed(4)))}°</text>`;
  const colors = ['#4e79a7', '#f28e2b', '#59a14f', '#e15759', '#b07aa1', '#76b7b2'];
  features.slice(0, options.maxFeatures || 5000).forEach((f, i) => {
    const color = colors[i % colors.length];
    const g = f.geometry;
    const tip = `<title>${escapeHtml([f.label, ...Object.entries(f.props || {}).slice(0, 8).map(([k, v]) => `${k}: ${v}`)].join('\n'))}</title>`;
    const line = pts => `<polyline fill="none" stroke="${color}" stroke-width="2" points="${pts.filter(validPoint).map(P).join(' ')}">${tip}</polyline>`;
    const poly = rings => `<path fill="${color}" fill-opacity=".28" stroke="${color}" stroke-width="1.5" fill-rule="evenodd" d="${rings.map(r => 'M' + r.filter(validPoint).map(P).join(' L') + ' Z').join(' ')}">${tip}</path>`;
    const dot = c => (validPoint(c) ? `<circle cx="${X(c[0]).toFixed(1)}" cy="${Y(c[1]).toFixed(1)}" r="4.5" fill="${color}" stroke="var(--vscode-editor-background,#1e1e1e)">${tip}</circle>` : '');
    switch (g.type) {
      case 'Point': out += dot(g.coordinates); break;
      case 'MultiPoint': out += g.coordinates.map(dot).join(''); break;
      case 'LineString': out += line(g.coordinates); break;
      case 'MultiLineString': out += g.coordinates.map(line).join(''); break;
      case 'Polygon': out += poly(g.coordinates); break;
      case 'MultiPolygon': out += g.coordinates.map(poly).join(''); break;
    }
  });
  return `<svg class="cq-map" xmlns="http://www.w3.org/2000/svg" viewBox="0 0 ${width} ${height}" width="100%" role="img" aria-label="map of ${features.length} features" font-family="var(--vscode-font-family, sans-serif)">${out}</svg>`;
}

module.exports = { extractFeatures, renderMap, geometriesOf, parseWkt };
