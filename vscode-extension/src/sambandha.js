'use strict';
// Sambandha support: run statements in the model, show results as grid/chart/map/JSON,
// draw the model, verify the log, and connect to a remote cqlited.
const render = require('./render');

const REMOTE = /^(tcps?|https?):\/\//i;
const isRemote = db => REMOTE.test(String(db || ''));

// splitStatements separates Sambandha statements. Unlike SQL they need no semicolon, so a
// blank line between statements also separates them; semicolons outside strings do too.
function splitStatements(text) {
  const out = [];
  let cur = '', quote = '', depth = 0;
  for (let i = 0; i < text.length; i += 1) {
    const ch = text[i];
    if (quote) { cur += ch; if (ch === quote) quote = ''; continue; }
    if (ch === "'" || ch === '"') { quote = ch; cur += ch; continue; }
    if (ch === '-' && text[i + 1] === '-') { while (i < text.length && text[i] !== '\n') i += 1; cur += '\n'; continue; }
    if ('({['.includes(ch)) depth += 1;
    if (')}]'.includes(ch)) depth = Math.max(0, depth - 1);
    if (ch === ';' && depth === 0) { if (cur.trim()) out.push(cur.trim()); cur = ''; continue; }
    if (ch === '\n' && text[i + 1] === '\n' && depth === 0 && cur.trim()) { out.push(cur.trim()); cur = ''; continue; }
    cur += ch;
  }
  if (cur.trim()) out.push(cur.trim());
  return out;
}

// localModelPath is where the bridge keeps a local database's Sambandha model.
function localModelPath(db) {
  const fs = require('fs'), path = require('path');
  try { if (fs.statSync(db).isDirectory()) return path.join(db, 'model.sbd'); } catch (_) { /* not yet created */ }
  return db + '.sbd';
}

// selectList names every field of a kind: the query language has no `SELECT *`.
function selectList(kind) {
  return ['id', ...(kind.fields || []).map(f => f.name)].join(', ');
}

function payload(statement, params) {
  return JSON.stringify({ statement, params: params || undefined });
}

// resultHtml builds the tabbed view of a result: grid, chart, map and JSON, as available.
function resultHtml(result) {
  const columns = result.columns || [], rows = result.rows || [];
  if (!columns.length) {
    return `<div class="cq-empty">${render.escapeHtml(result.message || '')}${result.rowsAffected ? ` ${result.rowsAffected} row(s) affected.` : ''}</div>`;
  }
  const types = render.inferColumnTypes(columns, rows);
  const tabs = [['grid', 'Grid', render.renderGrid(columns, rows, { types })]];
  const spec = render.suggestChart(columns, rows, types);
  if (spec) tabs.push(['chart', 'Chart', render.renderChart(spec, columns, rows)]);
  const features = render.extractFeatures(columns, rows, types);
  if (features.length) tabs.push(['map', 'Map', render.renderMap(features)]);
  tabs.push(['json', 'JSON', render.renderJson(render.toObjects(columns, rows), { open: 1 })]);
  const bar = tabs.map(([id, label], i) => `<button class="cq-tab${i ? '' : ' on'}" data-tab="${id}">${label}</button>`).join('');
  const panes = tabs.map(([id, , html], i) => `<div class="cq-pane" id="pane-${id}"${i ? ' hidden' : ''}>${html}</div>`).join('');
  return `<div class="cq-tabs">${bar}</div>${panes}`;
}

const TAB_SCRIPT = `
const vscode = acquireVsCodeApi();
document.querySelectorAll('.cq-tab').forEach(b => b.addEventListener('click', () => {
  document.querySelectorAll('.cq-tab').forEach(x => x.classList.toggle('on', x === b));
  document.querySelectorAll('.cq-pane').forEach(p => { p.hidden = p.id !== 'pane-' + b.dataset.tab; });
}));
document.querySelectorAll('[data-export]').forEach(b => b.addEventListener('click', () => vscode.postMessage({ type: 'export', format: b.dataset.export })));
`;

const EXTRA_STYLES = `
body{font-family:var(--vscode-font-family);color:var(--vscode-foreground);background:var(--vscode-editor-background);padding:12px}
.cq-tabs{display:flex;gap:4px;margin:8px 0}.cq-tab{background:none;border:1px solid var(--vscode-panel-border);color:var(--vscode-foreground);padding:3px 10px;border-radius:3px;cursor:pointer}
.cq-tab.on{background:var(--vscode-button-background);color:var(--vscode-button-foreground)}
pre.cq-sql{background:var(--vscode-textCodeBlock-background);padding:8px;border-radius:4px;white-space:pre-wrap}
.cq-scroll{overflow:auto;max-height:70vh}
`;

function pageHtml(title, result, nonce) {
  const exports = result.columns && result.columns.length
    ? Object.entries(render.FORMATS).map(([k, f]) => `<button class="cq-tab" data-export="${k}">⬇ ${f.label}</button>`).join('') : '';
  return `<!doctype html><html><head><meta charset="utf-8"><meta name="viewport" content="width=device-width, initial-scale=1"><meta http-equiv="Content-Security-Policy" content="default-src 'none'; img-src data:; style-src 'unsafe-inline'; script-src 'nonce-${nonce}'"><style>${render.STYLES}${EXTRA_STYLES}${require('./ui').base}</style></head><body>
<h3>${render.escapeHtml(title)}</h3><div>${render.escapeHtml(result.durationMs != null ? `${result.durationMs} ms` : '')} ${(result.rows || []).length ? `· ${result.rows.length} row(s)` : ''}</div>
<pre class="cq-sql">${render.escapeHtml(result.sql || '')}</pre>${exports ? `<div class="cq-tabs">${exports}</div>` : ''}
<div class="cq-scroll">${resultHtml(result)}</div><script nonce="${nonce}">${TAB_SCRIPT}</script></body></html>`;
}

function modelHtml(model, nonce) {
  return `<!doctype html><html><head><meta charset="utf-8"><meta name="viewport" content="width=device-width, initial-scale=1"><meta http-equiv="Content-Security-Policy" content="default-src 'none'; style-src 'unsafe-inline'"><style>${render.STYLES}${EXTRA_STYLES}${require('./ui').base}</style></head><body><h3>Sambandha model</h3>${render.renderKinds(model)}${model.adopted && model.adopted.length ? `<p>Adopted tables: ${model.adopted.map(render.escapeHtml).join(', ')}</p>` : ''}</body></html>`;
}

function register(vscode, ctx, deps) {
  const { bridge, ensureDatabase } = deps;
  const nonce = () => Math.random().toString(36).slice(2) + Date.now().toString(36);
  const show = (title, result) => {
    const panel = vscode.window.createWebviewPanel('cQliteSambandha', title, vscode.ViewColumn.Beside, { enableScripts: true });
    panel.webview.html = pageHtml(title, result, nonce());
    panel.webview.onDidReceiveMessage(async msg => {
      const f = msg && render.FORMATS[msg.format];
      if (!f) return;
      const uri = await vscode.window.showSaveDialog({ defaultUri: vscode.Uri.file(`results.${f.ext}`) });
      if (uri) await vscode.workspace.fs.writeFile(uri, Buffer.from(f.build(result.columns, result.rows, 'results')));
    });
    return panel;
  };

  async function run() {
    const editor = vscode.window.activeTextEditor;
    if (!editor) { vscode.window.showInformationMessage('Open a Sambandha file first.'); return; }
    const text = editor.selection && !editor.selection.isEmpty ? editor.document.getText(editor.selection) : editor.document.getText();
    const db = await ensureDatabase();
    if (!db) return;
    const stmts = splitStatements(text);
    if (!stmts.length) { vscode.window.showInformationMessage('No Sambandha statements to run.'); return; }
    let last;
    for (const s of stmts) {
      try { last = await bridge(['sambandha', '-payload', payload(s)], { db }); }
      catch (err) { vscode.window.showErrorMessage(`Sambandha: ${err.message}`); return; }
    }
    show('Sambandha result', last);
  }

  async function model() {
    const db = await ensureDatabase();
    if (!db) return;
    try {
      const res = await bridge(['sambandhaKinds'], { db });
      const panel = vscode.window.createWebviewPanel('cQliteModel', 'Sambandha model', vscode.ViewColumn.Beside, { enableScripts: false });
      panel.webview.html = modelHtml(res.data || { kinds: [] }, nonce());
    } catch (err) { vscode.window.showErrorMessage(`Sambandha: ${err.message}`); }
  }

  async function verify() {
    const db = await ensureDatabase();
    if (!db) return;
    try {
      const res = await bridge(['sambandhaVerify'], { db });
      vscode.window.showInformationMessage(`Sambandha verify: ${res.message || 'ok'}`);
    } catch (err) { vscode.window.showErrorMessage(`Sambandha verify failed: ${err.message}`); }
  }

  async function connect() {
    const target = await vscode.window.showInputBox({ prompt: 'cqlited address', placeHolder: 'tcp://127.0.0.1:7000 or https://host:8080', validateInput: v => (isRemote(v) ? undefined : 'Use tcp://, tcps://, http:// or https://') });
    if (!target) return;
    const token = await vscode.window.showInputBox({ prompt: 'Token (leave empty for none)', password: true, ignoreFocusOut: true });
    if (token && ctx.secrets) await ctx.secrets.store(`cQlite.token:${target}`, token);
    await vscode.workspace.getConfiguration('cQlite').update('database', target, vscode.ConfigurationTarget.Workspace);
    vscode.window.showInformationMessage(`cQlite is now connected to ${target}`);
    await vscode.commands.executeCommand('cQlite.refresh');
  }

  return [
    vscode.commands.registerCommand('cQlite.openSambandha', async () => {
      const db = await ensureDatabase();
      if (db) require('./sambandhaPanel').open(vscode, ctx, { bridge, db });
    }),
    vscode.commands.registerCommand('cQlite.openAtlas', async (kind, id) => {
      const db = await ensureDatabase();
      if (db) require('./atlasPanel').open(vscode, ctx, { bridge, db, kind: typeof kind === 'string' ? kind : '', id });
    }),
    vscode.commands.registerCommand('cQlite.queryKind', async (kind, id) => {
      const db = await ensureDatabase();
      if (!db) return;
      let initial = `SELECT id FROM ${kind}`;
      try {
        const res = await bridge(['sambandhaKinds'], { db });
        const k = ((res.data && res.data.kinds) || []).find(x => x.name === kind);
        if (k) initial = `SELECT ${selectList(k)} FROM ${kind}${Number(id) ? ` WHERE id = ${Number(id)}` : ''}`;
      } catch (_) { /* fall back to ids only */ }
      require('./sambandhaPanel').open(vscode, ctx, { bridge, db, initial, autorun: true });
    }),
    vscode.commands.registerCommand('cQlite.runSambandha', run),
    vscode.commands.registerCommand('cQlite.showModel', model),
    vscode.commands.registerCommand('cQlite.verifySambandha', verify),
    vscode.commands.registerCommand('cQlite.connectRemote', connect),
  ];
}

module.exports = { selectList, localModelPath, register, splitStatements, resultHtml, pageHtml, modelHtml, isRemote, REMOTE };
