'use strict';
// The Sambandha panel: an interactive workspace in one webview. An editor for statements with
// named parameters and an atomic switch, the model (things, relations, adopted tables) beside
// it, a history that survives restarts, and results as Grid / Chart / Map / JSON with export.
// The controller holds no VS Code objects, so tests drive it with a stub bridge.
const render = require('./render');
const editorUi = require('./ui/editor');
const { splitStatements, resultHtml } = require('./sambandha');

const HISTORY_KEY = 'cQlite.sambandhaHistory';
const HISTORY_MAX = 50;

// createController returns {handle(message) -> reply, lastResult()}.
//   deps.bridge(args, {db})  runs a bridge command
//   deps.db()                the connection the panel talks to
//   deps.store               {get(key, default), update(key, value)} for the history
function createController(deps) {
  let last = null;

  const history = () => (deps.store.get(HISTORY_KEY, []) || []).filter(h => h && h.text);
  async function remember(text, ok, ms) {
    const next = [{ text, ok, ms, at: new Date().toISOString() }, ...history().filter(h => h.text !== text)].slice(0, HISTORY_MAX);
    await deps.store.update(HISTORY_KEY, next);
  }

  function parseParams(raw) {
    if (!raw || !raw.trim()) return undefined;
    let v;
    try { v = JSON.parse(raw); } catch (e) { throw new Error(`Parameters must be a JSON object: ${e.message}`); }
    if (!v || typeof v !== 'object' || Array.isArray(v)) throw new Error('Parameters must be a JSON object, like {"email": "ada@x.com"}');
    return v;
  }

  async function call(command, request) {
    return deps.bridge([command, ...(request ? ['-payload', JSON.stringify(request)] : [])], { db: deps.db() });
  }

  async function run(msg, explain) {
    const text = String(msg.text || '').trim();
    if (!text) throw new Error('Write a statement first.');
    const params = parseParams(msg.params);
    const started = Date.now();
    let result;
    try {
      if (msg.atomic) {
        // all statements as one transaction, in a single request
        result = await call('sambandha', { statement: explain ? `EXPLAIN ${text}` : text, params, atomic: true });
      } else {
        const statements = splitStatements(text);
        for (const s of statements) result = await call('sambandha', { statement: explain && !/^\s*EXPLAIN\b/i.test(s) ? `EXPLAIN ${s}` : s, params });
      }
    } catch (err) {
      await remember(text, false, Date.now() - started);
      throw err;
    }
    await remember(text, true, Date.now() - started);
    last = result;
    return { type: 'result', html: resultHtml(result), rows: (result.rows || []).length, ms: result.durationMs ?? Date.now() - started, affected: result.rowsAffected || 0, plan: result.message || '', canExport: !!(result.columns && result.columns.length), history: history() };
  }

  async function model() {
    const res = await call('sambandhaKinds');
    const data = res.data || { kinds: [], adopted: [] };
    return { type: 'model', diagram: render.renderKinds(data), kinds: data.kinds.map(k => ({ name: k.name, relation: !!k.relation, fields: k.fields.map(f => f.name) })), adopted: data.adopted || [] };
  }

  async function handle(msg) {
    try {
      switch (msg && msg.type) {
        case 'ready': return [await model().catch(e => ({ type: 'model', error: e.message, kinds: [], adopted: [], diagram: '' })), { type: 'history', history: history() }];
        case 'run': return [await run(msg, false), await model().catch(() => null)].filter(Boolean);
        case 'explain': return [await run(msg, true)];
        case 'model': return [await model()];
        case 'verify': { const r = await call('sambandhaVerify'); return [{ type: 'notice', text: `Log verified: ${r.message || 'ok'}` }]; }
        case 'stats': {
          const r = await call('sambandhaStats');
          last = r;
          return [{ type: 'result', html: resultHtml(r), rows: (r.rows || []).length, ms: r.durationMs || 0, affected: 0, plan: '', canExport: true, history: history() }];
        }
        case 'detail': return [{ type: 'detail', html: render.renderJson(String(msg.text || ''), { open: 2 }) }];
        case 'clearHistory': await deps.store.update(HISTORY_KEY, []); return [{ type: 'history', history: [] }];
        default: return [];
      }
    } catch (err) {
      return [{ type: 'error', text: err.message }];
    }
  }

  return { handle, lastResult: () => last };
}

const STYLE = require('./ui').sambandha;

function html(nonce) {
  return `<!doctype html><html><head><meta charset="utf-8"><meta name="viewport" content="width=device-width, initial-scale=1"><meta http-equiv="Content-Security-Policy" content="default-src 'none'; img-src data:; style-src 'unsafe-inline'; script-src 'nonce-${nonce}'"><style>${render.STYLES}${STYLE}</style></head><body class="cq-studio-model">
<aside><div class="panel-brand"><span class="studio-logotype">cq<span>•</span></span><span class="eyebrow">MODEL STUDIO</span><strong>Sambandha</strong></div><h4>Things &amp; relations</h4><div id="kinds"></div><h4>Adopted tables</h4><div id="adopted"></div><h4>History <a href="#" id="clearHist">clear</a></h4><div id="hist"></div></aside>
<main><div id="top"><div class="section-heading"><div><span class="eyebrow">01 / COMPOSE</span><h1>Statement</h1></div><kbd>⌘ / Ctrl + Enter</kbd></div>${editorUi.markup('editor', { label: 'Sambandha statement', placeholder: 'thing Customer { email: text NATURAL KEY }\nINSERT INTO Customer { email: :email }\nSELECT id, email FROM Customer', rows: 7 })}
<label class="field-label" for="params">Parameters <span>Optional · JSON</span></label><textarea id="params" spellcheck="false" placeholder='Parameters as JSON, for :name placeholders: {"email": "ada@x.com"}'></textarea>
<div class="bar"><button class="primary" id="run">Run statement</button><button id="explain">Explain</button>
<label><input type="checkbox" id="atomic"> Atomic transaction</label>
<button id="model">Model</button><button id="verify">Verify log</button><button id="stats">Stats</button><span id="status" role="status"></span></div></div>
<div id="out"><div class="cq-empty welcome-empty"><span class="eyebrow">02 / DISCOVER</span><div class="relation-glyph" aria-hidden="true"><i></i><span>↔</span><i></i><span>↔</span><i></i></div><h2>Connect the dots.</h2><p>Your things, relations, and query results come together here. Select a kind or write your first statement.</p><span>Run with <kbd>⌘ / Ctrl + Enter</kbd></span></div></div><div id="detail" hidden></div></main>
<script nonce="${nonce}">
const cqEditor = ${editorUi.script};
const vscode = acquireVsCodeApi();
const $ = id => document.getElementById(id);
cqEditor.attach($('editor'), $('editorHighlight'), () => 'sambandha');
const send = (type, extra) => vscode.postMessage({ type, ...extra });
const body = () => ({ text: $('editor').value, params: $('params').value, atomic: $('atomic').checked });
const status = (t, err) => { $('status').textContent = t || ''; $('status').className = err ? 'err' : ''; };
$('run').onclick = () => { status('running…'); send('run', body()); };
$('explain').onclick = () => { status('planning…'); send('explain', body()); };
$('model').onclick = () => send('model');
$('verify').onclick = () => send('verify');
$('stats').onclick = () => send('stats');
$('clearHist').onclick = e => { e.preventDefault(); send('clearHistory'); };
$('editor').addEventListener('keydown', e => { if ((e.metaKey || e.ctrlKey) && e.key === 'Enter') { e.preventDefault(); $('run').click(); } });
$('out').addEventListener('click', e => {
  const tab = e.target.closest('.cq-tab[data-tab]');
  if (tab) {
    $('out').querySelectorAll('.cq-tab[data-tab]').forEach(x => x.classList.toggle('on', x === tab));
    $('out').querySelectorAll('.cq-pane').forEach(p => { p.hidden = p.id !== 'pane-' + tab.dataset.tab; });
    return;
  }
  const exp = e.target.closest('[data-export]');
  if (exp) return send('export', { format: exp.dataset.export });
  const cell = e.target.closest('td[data-detail]');
  if (cell) send('detail', { text: cell.dataset.detail });
});
function setHistory(list) {
  const h = $('hist'); h.textContent = '';
  (list || []).forEach(item => {
    const d = document.createElement('button'); d.type = 'button'; d.className = 'hist' + (item.ok ? '' : ' bad');
    d.textContent = item.text.replace(/\\s+/g, ' '); d.title = item.text;
    d.onclick = () => { $('editor').value = item.text; $('editor').focus(); };
    h.appendChild(d);
  });
}
function insert(text) { $('editor').value = text; $('editor').focus(); }
window.addEventListener('message', ({ data: m }) => {
  switch (m.type) {
    case 'result':
      $('out').innerHTML = (m.canExport ? '<div class="cq-tabs">' + ['csv','tsv','json','markdown','sql'].map(f => '<button class="cq-tab" data-export="' + f + '">⬇ ' + f.toUpperCase() + '</button>').join('') + '</div>' : '') + (m.plan ? '<pre class="cq-plan"></pre>' : '') + m.html;
      if (m.plan) $('out').querySelector('.cq-plan').textContent = m.plan;
      status(m.rows + ' row(s)' + (m.affected ? ', ' + m.affected + ' affected' : '') + ' · ' + m.ms + ' ms');
      setHistory(m.history); break;
    case 'model': {
      if (m.error) { $('kinds').textContent = m.error; break; }
      $('kinds').textContent = ''; $('adopted').textContent = m.adopted.join(', ') || 'none';
      m.kinds.forEach(k => { const d = document.createElement('button'); d.type = 'button'; d.className = 'kind'; d.title = k.fields.join(', ');
        d.textContent = k.name + ' '; const s = document.createElement('small'); s.textContent = k.relation ? 'relation' : 'thing'; d.appendChild(s);
        d.onclick = () => insert('SELECT id, ' + k.fields.join(', ') + ' FROM ' + k.name); $('kinds').appendChild(d); });
      if (!m.kinds.length) $('kinds').textContent = 'none declared';
      if (m.fromButton !== false && m.diagram) { window.__diagram = m.diagram; }
      break; }
    case 'prefill': $('editor').value = m.text; if (m.run) $('run').click(); break;
    case 'history': setHistory(m.history); break;
    case 'detail': $('detail').hidden = false; $('detail').innerHTML = m.html; break;
    case 'notice': status(m.text); break;
    case 'error': status(m.text, true); $('out').innerHTML = ''; { const p = document.createElement('pre'); p.className = 'cq-sql'; p.style.color = 'var(--vscode-errorForeground)'; p.textContent = m.text; $('out').appendChild(p); } break;
  }
});
send('ready');
</script></body></html>`;
}

function open(vscode, ctx, deps) {
  const panel = vscode.window.createWebviewPanel('cQliteSambandhaPanel', 'Sambandha', vscode.ViewColumn.Active, { enableScripts: true, retainContextWhenHidden: true });
  const nonce = Math.random().toString(36).slice(2) + Date.now().toString(36);
  panel.webview.html = html(nonce);
  const controller = createController({ bridge: deps.bridge, db: () => deps.db, store: { get: (k, d) => ctx.workspaceState.get(k, d), update: (k, v) => ctx.workspaceState.update(k, v) } });
  panel.webview.onDidReceiveMessage(async msg => {
    if (msg && msg.type === 'export') {
      const res = controller.lastResult(), f = render.FORMATS[msg.format];
      if (!res || !f) return;
      const uri = await vscode.window.showSaveDialog({ defaultUri: vscode.Uri.file(`results.${f.ext}`) });
      if (uri) await vscode.workspace.fs.writeFile(uri, Buffer.from(f.build(res.columns, res.rows, 'results')));
      return;
    }
    if (msg && msg.type === 'model') {
      const [reply] = await controller.handle(msg);
      if (reply && reply.diagram) {
        const p = vscode.window.createWebviewPanel('cQliteModel', 'Sambandha model', vscode.ViewColumn.Beside, {});
        p.webview.html = require('./sambandha').modelHtml({ kinds: [], adopted: [] }, nonce).replace(/<h3>[\s\S]*<\/body>/, `<h3>Sambandha model</h3>${reply.diagram}</body>`);
      }
      return;
    }
    for (const reply of await controller.handle(msg)) panel.webview.postMessage(reply);
    if (msg && msg.type === 'ready' && deps.initial) {
      panel.webview.postMessage({ type: 'prefill', text: deps.initial, run: !!deps.autorun });
    }
  });
  return panel;
}

module.exports = { createController, html, open, HISTORY_KEY };
