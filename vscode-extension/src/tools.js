// Database Tools: a visual panel (and matching commands) for the engine's
// operational features — stats, health, maintenance, backup/restore, SQL
// dump/import, SQLite import, vector search and geo search. Everything runs
// through the cqlite bridge; this module owns only the UI and file dialogs.
const vscode = require('vscode');
const path = require('path');

const panels = new Map(); // normalized db path -> webview panel

function esc(value) {
  return String(value === null || value === undefined ? '' : value)
    .replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;').replace(/"/g, '&quot;');
}

function formatBytes(n) {
  if (!Number.isFinite(n)) return '—';
  const units = ['B', 'KiB', 'MiB', 'GiB'];
  let i = 0;
  while (n >= 1024 && i < units.length - 1) { n /= 1024; i += 1; }
  return `${i === 0 ? n : n.toFixed(1)} ${units[i]}`;
}

function stamp() {
  return new Date().toISOString().replace(/[:T]/g, '-').slice(0, 19);
}

// Each action: { title, mutates, run(ctx) -> result }. ctx has bridge/db/payload.
// File dialogs live here so command-palette and panel buttons behave alike.
function createActions(deps) {
  const { bridge, vscode } = deps;
  const call = (db, cmd, payload) => bridge(['-payload', JSON.stringify(payload || {}), cmd], { db });
  const baseName = db => path.basename(db).replace(/\.[^.]+$/, '') || 'database';

  return {
    info: { run: db => call(db, 'info') },
    integrity: { run: db => call(db, 'integrity') },
    analyze: { mutates: true, run: db => call(db, 'maintenance', { action: 'analyze' }) },
    vacuum: { mutates: true, run: db => call(db, 'maintenance', { action: 'vacuum' }) },
    checkpoint: { mutates: true, run: db => call(db, 'maintenance', { action: 'checkpoint' }) },

    async backup(db) {
      const target = await vscode.window.showSaveDialog({
        defaultUri: vscode.Uri.file(path.join(path.dirname(db), `${baseName(db)}-${stamp()}.cqb`)),
        filters: { 'cQlite backup': ['cqb'] },
        saveLabel: 'Create backup'
      });
      if (!target) return null;
      return call(db, 'backup', { path: target.fsPath });
    },

    async restore(db) {
      const picked = await vscode.window.showOpenDialog({
        canSelectMany: false, filters: { 'cQlite backup': ['cqb'], 'All files': ['*'] }, openLabel: 'Choose backup'
      });
      if (!picked || !picked.length) return null;
      const info = await call(db, 'backupInfo', { path: picked[0].fsPath });
      const m = info.data || {};
      const dest = await vscode.window.showSaveDialog({
        defaultUri: vscode.Uri.file(path.join(path.dirname(db), `${baseName(db)}-restored`)),
        saveLabel: `Restore ${(m.files || []).length} files (tx ${m.applied_txid}) here`,
        title: 'Restore into a new location (must not exist)'
      });
      if (!dest) return null;
      const res = await call(dest.fsPath, 'restore', { backup: picked[0].fsPath });
      res.restoredTo = dest.fsPath;
      return res;
    },

    async exportSQL(db) {
      const target = await vscode.window.showSaveDialog({
        defaultUri: vscode.Uri.file(path.join(path.dirname(db), `${baseName(db)}.sql`)),
        filters: { SQL: ['sql'] }
      });
      if (!target) return null;
      return call(db, 'exportSQL', { path: target.fsPath });
    },

    async importSQL(db) {
      const picked = await vscode.window.showOpenDialog({ canSelectMany: false, filters: { SQL: ['sql'], 'All files': ['*'] } });
      if (!picked || !picked.length) return null;
      if (!(await confirmWrite(`Run ${path.basename(picked[0].fsPath)} against ${path.basename(db)}?`))) return null;
      const res = await call(db, 'importSQL', { path: picked[0].fsPath });
      res.mutated = true;
      return res;
    },

    async importSQLite(db) {
      const picked = await vscode.window.showOpenDialog({
        canSelectMany: false, filters: { 'SQLite database': ['db', 'sqlite', 'sqlite3'], 'All files': ['*'] }
      });
      if (!picked || !picked.length) return null;
      if (!(await confirmWrite(`Import tables from ${path.basename(picked[0].fsPath)} into ${path.basename(db)}? The SQLite file must be checkpointed (no pending -wal).`))) return null;
      const res = await call(db, 'importSQLite', { path: picked[0].fsPath });
      res.mutated = true;
      return res;
    },

    vectorSearch: { run: (db, p) => call(db, 'vectorSearch', p) },
    geoSearch: { run: (db, p) => call(db, 'geoSearch', p) }
  };

  async function confirmWrite(message) {
    const choice = await vscode.window.showWarningMessage(message, { modal: true }, 'Continue');
    return choice === 'Continue';
  }
}

const MUTATING = new Set(['analyze', 'vacuum', 'checkpoint', 'importSQL', 'importSQLite']);

function register(context, deps) {
  const actions = createActions(deps);

  async function perform(db, name, payload) {
    const action = actions[name];
    if (!action) throw new Error(`unknown tool action: ${name}`);
    const res = await (typeof action === 'function' ? action(db, payload) : action.run(db, payload));
    if (res && (MUTATING.has(name) || res.mutated)) await deps.refresh(db);
    if (res && res.restoredTo) {
      const open = await vscode.window.showInformationMessage(res.message || 'Backup restored.', 'Open restored database');
      if (open) await deps.open(res.restoredTo);
    }
    return res;
  }

  // Command-palette entries share the panel's actions.
  const palette = [
    ['cQlite.backupDatabase', 'backup'],
    ['cQlite.restoreBackup', 'restore'],
    ['cQlite.checkIntegrity', 'integrity'],
    ['cQlite.exportSqlDump', 'exportSQL'],
    ['cQlite.importSqlDump', 'importSQL'],
    ['cQlite.importSqliteFile', 'importSQLite']
  ];
  for (const [command, name] of palette) {
    context.subscriptions.push(vscode.commands.registerCommand(command, async () => {
      const db = await deps.ensureDatabase();
      if (!db) return;
      try {
        const res = await perform(db, name);
        if (res && res.message && !res.restoredTo) {
          const problems = res.data && res.data.problems;
          if (problems && problems.length) vscode.window.showWarningMessage(`${res.message}: ${problems.slice(0, 3).join('; ')}`);
          else vscode.window.showInformationMessage(res.message);
        }
      } catch (err) {
        vscode.window.showErrorMessage(`cQlite: ${err.message}`);
      }
    }));
  }

  context.subscriptions.push(vscode.commands.registerCommand('cQlite.openTools', async () => {
    const db = await deps.ensureDatabase();
    if (!db) return;
    await openToolsPanel(db);
  }));

  async function openToolsPanel(db) {
    const key = deps.normalize(db);
    const existing = panels.get(key);
    if (existing) { existing.reveal(); return; }
    const panel = vscode.window.createWebviewPanel('cQlite.tools', `cQlite Tools: ${path.basename(db)}`, vscode.ViewColumn.Active, {
      enableScripts: true, retainContextWhenHidden: true
    });
    panels.set(key, panel);
    panel.onDidDispose(() => panels.delete(key));

    let schema = { objects: [] };
    try { schema = await deps.schema(db); } catch (_) { /* panel still useful without schema */ }
    panel.webview.html = toolsHtml(db, schema);

    panel.webview.onDidReceiveMessage(async message => {
      if (!message || message.type !== 'run') return;
      try {
        const res = await perform(db, message.action, message.payload);
        panel.webview.postMessage({ type: 'result', id: message.id, action: message.action, result: res });
        if (message.action === 'importSQL' || message.action === 'importSQLite') {
          schema = await deps.schema(db).catch(() => schema);
          panel.webview.postMessage({ type: 'schema', objects: schemaForWebview(schema) });
        }
      } catch (err) {
        panel.webview.postMessage({ type: 'error', id: message.id, action: message.action, error: err.message });
      }
    });
  }
}

function schemaForWebview(schema) {
  return ((schema && (schema.objects || schema.tables)) || []).map(o => ({
    name: o.name, type: o.type || 'table', columns: (o.columns || []).map(c => ({ name: c.name, type: c.type || '' }))
  }));
}

function toolsHtml(db, schema) {
  const data = JSON.stringify({ db, name: path.basename(db), objects: schemaForWebview(schema) }).replace(/</g, '\\u003c');
  return `<!doctype html><html><head><meta charset="utf-8"><meta name="viewport" content="width=device-width, initial-scale=1">
<title>cQlite Tools</title><style>
:root { --gap: 14px; --radius: 8px; --ok: var(--vscode-testing-iconPassed, #4caf79); --bad: var(--vscode-errorForeground, #e05b5b); --muted: var(--vscode-descriptionForeground); --line: var(--vscode-panel-border, #8883); --card: var(--vscode-editorWidget-background, var(--vscode-sideBar-background)); --accent: var(--vscode-button-background); }
* { box-sizing: border-box; }
[hidden] { display: none !important; }
body { margin: 0; padding: 0 0 40px; color: var(--vscode-foreground); background: var(--vscode-editor-background); font: 13px var(--vscode-font-family); }
header { position: sticky; top: 0; z-index: 2; display: flex; align-items: center; gap: 12px; padding: 12px 20px; border-bottom: 1px solid var(--line); background: var(--vscode-sideBar-background, var(--vscode-editor-background)); }
header h1 { font-size: 15px; margin: 0; font-weight: 600; } header small { color: var(--muted); overflow: hidden; text-overflow: ellipsis; white-space: nowrap; }
.badge { margin-left: auto; padding: 2px 9px; border-radius: 999px; font-size: 11px; border: 1px solid var(--line); color: var(--muted); }
.badge.ok { color: var(--ok); border-color: var(--ok); } .badge.bad { color: var(--bad); border-color: var(--bad); }
main { padding: 18px 20px; display: grid; gap: var(--gap); max-width: 1100px; }
section { border: 1px solid var(--line); border-radius: var(--radius); background: var(--card); padding: 14px 16px; }
section h2 { margin: 0 0 4px; font-size: 13px; font-weight: 600; } section > p { margin: 0 0 12px; color: var(--muted); }
.tiles { display: grid; grid-template-columns: repeat(auto-fill, minmax(150px, 1fr)); gap: 10px; }
.tile { padding: 10px 12px; border: 1px solid var(--line); border-radius: 6px; background: var(--vscode-editor-background); }
.tile b { display: block; font-size: 18px; font-weight: 600; margin-top: 2px; } .tile span { color: var(--muted); font-size: 11px; text-transform: uppercase; letter-spacing: .06em; }
.bars { margin-top: 14px; display: grid; gap: 6px; } .bar { display: grid; grid-template-columns: 170px 1fr 80px; gap: 10px; align-items: center; }
.bar .track { height: 8px; border-radius: 4px; background: var(--line); overflow: hidden; } .bar .fill { height: 100%; background: var(--accent); }
.bar .n { text-align: right; color: var(--muted); font-variant-numeric: tabular-nums; } .bar .label { overflow: hidden; text-overflow: ellipsis; white-space: nowrap; }
.row { display: flex; flex-wrap: wrap; gap: 8px; align-items: center; }
button { cursor: pointer; padding: 5px 12px; border-radius: 4px; border: 1px solid var(--line); color: var(--vscode-button-secondaryForeground, var(--vscode-foreground)); background: var(--vscode-button-secondaryBackground, transparent); font: inherit; }
button.primary { color: var(--vscode-button-foreground); background: var(--accent); border-color: transparent; } button:hover:not(:disabled) { filter: brightness(1.12); } button:disabled { opacity: .5; cursor: progress; }
label { display: grid; gap: 3px; font-size: 11px; color: var(--muted); } select, input { padding: 4px 6px; border-radius: 4px; border: 1px solid var(--line); color: var(--vscode-input-foreground); background: var(--vscode-input-background); font: inherit; min-width: 130px; }
.form { display: flex; flex-wrap: wrap; gap: 10px; align-items: end; margin-bottom: 10px; }
.msg { margin-top: 10px; padding: 8px 10px; border-radius: 6px; border-left: 3px solid var(--ok); background: var(--vscode-editor-background); white-space: pre-wrap; } .msg.bad { border-left-color: var(--bad); } .msg:empty { display: none; }
.grid { margin-top: 10px; overflow: auto; max-height: 320px; border: 1px solid var(--line); border-radius: 6px; } .grid:empty { display: none; }
table { border-collapse: collapse; width: 100%; } th, td { text-align: left; padding: 4px 10px; border-bottom: 1px solid var(--line); white-space: nowrap; } th { position: sticky; top: 0; background: var(--card); }
.hint { color: var(--muted); font-size: 11px; margin-top: 6px; }
</style></head><body>
<header><h1>Database Tools</h1><small id="dbpath"></small><span id="health" class="badge">health: unchecked</span></header>
<main>
 <section id="overview"><h2>Overview</h2><p>Live statistics for the open database.</p><div class="tiles" id="tiles"></div><div class="bars" id="bars"></div><div class="row" style="margin-top:12px"><button data-run="info">Refresh</button></div></section>

 <section><h2>Health &amp; maintenance</h2><p>Verify structure, refresh planner statistics, reclaim space, and truncate the WAL.</p>
  <div class="row"><button class="primary" data-run="integrity">Integrity check</button><button data-run="analyze">Analyze</button><button data-run="vacuum">Vacuum</button><button data-run="checkpoint">Checkpoint</button></div>
  <div class="msg" id="msg-maint"></div></section>

 <section><h2>Backup &amp; restore</h2><p>Consistent online backups with a SHA-256 manifest. Restore always writes to a new location, so the live database is never overwritten.</p>
  <div class="row"><button class="primary" data-run="backup">Create backup…</button><button data-run="restore">Restore backup…</button></div>
  <div class="msg" id="msg-backup"></div></section>

 <section><h2>Import &amp; export</h2><p>Portable SQL dumps, or migrate a real SQLite 3 file into this database.</p>
  <div class="row"><button data-run="exportSQL">Export SQL dump…</button><button data-run="importSQL">Import SQL file…</button><button data-run="importSQLite">Import SQLite file…</button></div>
  <div class="msg" id="msg-io"></div></section>

 <section><h2>Vector search</h2><p>Nearest neighbours over a column holding JSON arrays such as <code>[0.1, 0.9]</code> (HNSW index built on demand).</p>
  <div class="form">
   <label>Table<select id="v-table"></select></label><label>Vector column<select id="v-col"></select></label>
   <label>Metric<select id="v-metric"><option>cosine</option><option>l2</option><option>dot</option></select></label>
   <label>Query vector<input id="v-query" value="[1, 0, 0]" size="22"></label><label>K<input id="v-k" type="number" value="5" min="1" max="100" style="min-width:60px;width:70px"></label>
   <button class="primary" id="v-go">Search</button></div>
  <div class="msg" id="msg-vector"></div><div class="grid" id="grid-vector"></div></section>

 <section><h2>Geo search</h2><p>Find places near a point. A place can be a single lat/lon point, or any GeoJSON shape &mdash; a polygon district, a park, a route &mdash; where the distance is 0 when the point is inside.</p>
  <div class="form">
   <label>Places are<select id="g-kind"><option value="points">Points (lat/lon columns)</option><option value="shapes">Shapes (GeoJSON column)</option></select></label>
   <label>Table<select id="g-table"></select></label>
   <label class="g-points">Latitude column<select id="g-lat"></select></label><label class="g-points">Longitude column<select id="g-lon"></select></label>
   <label class="g-shapes" hidden>Geometry column<select id="g-geom"></select></label>
   <label class="g-shapes" hidden>Search<select id="g-mode"><option value="nearest">Nearest places</option><option value="within">Within a radius</option><option value="containing">Containing the point</option></select></label>
   <label class="g-radius" hidden>Radius (km)<input id="g-radius" type="number" step="any" min="0" value="20" style="min-width:70px;width:80px"></label>
   <label>Point latitude<input id="g-qlat" type="number" step="any" value="27.7172"></label><label>Point longitude<input id="g-qlon" type="number" step="any" value="85.3240"></label>
   <label>Max results<input id="g-k" type="number" value="5" min="1" max="100" style="min-width:60px;width:70px"></label><button class="primary" id="g-go">Search</button></div>
  <div class="msg" id="msg-geo"></div><div class="grid" id="grid-geo"></div></section>
</main>
<script>
const vscode = acquireVsCodeApi();
let state = ${data};
const $ = id => document.getElementById(id);
let seq = 0; const pending = new Map();
$('dbpath').textContent = state.db;

function run(action, payload, target) {
  const id = ++seq; pending.set(id, { action, target });
  document.querySelectorAll('button').forEach(b => b.disabled = true);
  vscode.postMessage({ type: 'run', id, action, payload });
}
function done() { if (!pending.size) document.querySelectorAll('button').forEach(b => b.disabled = false); }
function show(target, text, bad) { const el = $(target); el.textContent = text || ''; el.classList.toggle('bad', !!bad); }
const targetFor = { integrity: 'msg-maint', analyze: 'msg-maint', vacuum: 'msg-maint', checkpoint: 'msg-maint', backup: 'msg-backup', restore: 'msg-backup', exportSQL: 'msg-io', importSQL: 'msg-io', importSQLite: 'msg-io', vectorSearch: 'msg-vector', geoSearch: 'msg-geo' };

document.querySelectorAll('[data-run]').forEach(b => b.addEventListener('click', () => run(b.dataset.run, null, targetFor[b.dataset.run])));

window.addEventListener('message', ev => {
  const m = ev.data; const p = pending.get(m.id);
  if (m.type === 'schema') { state.objects = m.objects; fillSelects(); return; }
  if (!p) return; pending.delete(m.id); done();
  if (m.type === 'error') { show(p.target, m.error, true); if (p.action === 'integrity') setHealth('bad', 'health: error'); return; }
  const r = m.result;
  if (r === null) { show(p.target, ''); return; }   // user cancelled a dialog
  if (p.action === 'info') renderInfo(r.data);
  else if (p.action === 'integrity') { const bad = r.data.problems.length; setHealth(bad ? 'bad' : 'ok', bad ? 'health: ' + bad + ' problem(s)' : 'health: ok'); show(p.target, r.message + (bad ? '\\n' + r.data.problems.join('\\n') : ''), !!bad); }
  else if (p.action === 'backup') { const f = (r.data.files || []).length; show(p.target, r.message + '\\n' + f + ' files, transaction ' + r.data.applied_txid); }
  else if (p.action === 'vectorSearch' || p.action === 'geoSearch') { show(p.target, r.message); renderGrid(p.action === 'vectorSearch' ? 'grid-vector' : 'grid-geo', r); }
  else show(p.target, r.message || 'Done');
  if (['analyze', 'vacuum', 'checkpoint', 'importSQL', 'importSQLite'].includes(p.action)) run('info');
});

function setHealth(kind, text) { const h = $('health'); h.className = 'badge ' + kind; h.textContent = text; }
function bytes(n) { const u = ['B','KiB','MiB','GiB']; let i = 0; while (n >= 1024 && i < 3) { n /= 1024; i++; } return (i ? n.toFixed(1) : n) + ' ' + u[i]; }
function tile(label, value) { return '<div class="tile"><span>' + label + '</span><b>' + value + '</b></div>'; }
function esc(s) { return String(s).replace(/[&<>"]/g, c => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;' }[c])); }
function renderInfo(d) {
  $('tiles').innerHTML = tile('Version', esc(d.version)) + tile('Size', bytes(d.sizeBytes)) + tile('Tables', d.tables) + tile('Total rows', d.totalRows) +
    tile('Transactions', d.transactions) + tile('WAL', bytes(d.walBytes)) + tile('Page size', d.pageSize) +
    tile('Encryption', d.encrypted ? '🔒 AES-256' : 'off') + tile('Mode', d.readOnly ? 'read-only' : 'read-write');
  const max = Math.max(1, ...d.objects.map(o => o.rows));
  $('bars').innerHTML = d.objects.map(o => '<div class="bar"><span class="label">' + esc(o.name) + (o.type === 'view' ? ' <i>(view)</i>' : '') + '</span><span class="track"><span class="fill" style="display:block;width:' + Math.max(0, o.rows) / max * 100 + '%"></span></span><span class="n">' + (o.rows < 0 ? '—' : o.rows.toLocaleString()) + ' rows</span></div>').join('');
}
function renderGrid(id, r) {
  if (!r.rows || !r.rows.length) { $(id).innerHTML = ''; return; }
  $(id).innerHTML = '<table><thead><tr>' + r.columns.map(c => '<th>' + esc(c) + '</th>').join('') + '</tr></thead><tbody>' +
    r.rows.map(row => '<tr>' + row.map((v, i) => '<td>' + (v === null ? '<i>NULL</i>' : esc(typeof v === 'number' && i === 0 ? v.toFixed(4) : v)) + '</td>').join('') + '</tr>').join('') + '</tbody></table>';
}

function tables() { return state.objects.filter(o => o.type === 'table'); }
function opts(list) { return list.map(n => '<option>' + esc(n) + '</option>').join(''); }
function cols(table) { const t = state.objects.find(o => o.name === table); return t ? t.columns.map(c => c.name) : []; }
function isGeomCol(c) { return /geom|shape|boundary|polygon|geojson|region|area/i.test(c.name) || /geometry|geography|json/i.test(c.type || ''); }
function typedCols(table) { const t = state.objects.find(o => o.name === table); return t ? t.columns : []; }
function fillSelects(force) {
  const names = tables().map(t => t.name);
  const pick = (id, test) => {
    const el = $(id), keep = el.value; el.innerHTML = opts(names);
    const best = names.includes(keep) && !(force && id === 'g-table') ? keep : (names.find(n => test(n)) || keep);
    if (best) el.value = best;
  };
  pick('v-table', n => cols(n).some(c => /(emb|vec)/i.test(c)));
  pick('g-table', n => $('g-kind').value === 'shapes' ? typedCols(n).some(isGeomCol) : cols(n).some(c => /^lat/i.test(c)));
  fillCols();
}
function fillCols() {
  $('v-col').innerHTML = opts(cols($('v-table').value));
  const gt = $('g-table').value, gc = cols(gt);
  $('g-lat').innerHTML = opts(gc); $('g-lon').innerHTML = opts(gc);
  const lat = gc.find(c => /^lat/i.test(c)), lon = gc.find(c => /^(lon|lng)/i.test(c)); if (lat) $('g-lat').value = lat; if (lon) $('g-lon').value = lon;
  const geoms = typedCols(gt).filter(isGeomCol).map(c => c.name);
  $('g-geom').innerHTML = opts(geoms.length ? geoms : gc);
  const vec = cols($('v-table').value).find(c => /(emb|vec)/i.test(c)); if (vec) $('v-col').value = vec;
}
function syncGeoMode() {
  const shapes = $('g-kind').value === 'shapes', within = shapes && $('g-mode').value === 'within';
  document.querySelectorAll('.g-points').forEach(e => e.hidden = shapes);
  document.querySelectorAll('.g-shapes').forEach(e => e.hidden = !shapes);
  document.querySelectorAll('.g-radius').forEach(e => e.hidden = !within);
  $('g-k').parentElement.hidden = shapes && $('g-mode').value === 'containing';
}
$('g-kind').addEventListener('change', () => { fillSelects(true); syncGeoMode(); });
$('g-mode').addEventListener('change', syncGeoMode);
$('v-table').addEventListener('change', fillCols); $('g-table').addEventListener('change', fillCols);
$('v-go').addEventListener('click', () => {
  let q; try { q = JSON.parse($('v-query').value); if (!Array.isArray(q) || !q.every(Number.isFinite)) throw 0; } catch (_) { show('msg-vector', 'Query vector must be a JSON array of numbers, e.g. [1, 0, 0]', true); return; }
  run('vectorSearch', { table: $('v-table').value, column: $('v-col').value, metric: $('v-metric').value, query: q, k: +$('v-k').value }, 'msg-vector');
});
$('g-go').addEventListener('click', () => {
  const base = { table: $('g-table').value, queryLat: +$('g-qlat').value, queryLon: +$('g-qlon').value, k: +$('g-k').value };
  if ($('g-kind').value === 'shapes') {
    run('geoSearch', Object.assign(base, { geomColumn: $('g-geom').value, mode: $('g-mode').value, radiusKm: +$('g-radius').value }), 'msg-geo');
  } else {
    run('geoSearch', Object.assign(base, { latColumn: $('g-lat').value, lonColumn: $('g-lon').value }), 'msg-geo');
  }
});
fillSelects(); syncGeoMode(); run('info');
</script></body></html>`;
}

module.exports = { register, createActions, toolsHtml, formatBytes, esc };
