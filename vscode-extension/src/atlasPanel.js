'use strict';
// The Sambandha atlas: stand on one record and see everything it is connected to, drawn by
// lifecycle. Click a neighbour to walk there, drag the slider to see the same neighbourhood as
// it was at an earlier transaction (what changed is marked), and switch on the blast radius to
// see what removing the record would remove or block, with the engine's own answer.
// The controller holds no VS Code objects, so tests drive it with a stub bridge.
const render = require('./render');

function createController(deps) {
  let kinds = null;

  async function loadKinds() {
    const res = await deps.bridge(['sambandhaKinds'], { db: deps.db() });
    kinds = (res.data && res.data.kinds) || [];
    return kinds;
  }

  async function focus(msg) {
    if (!kinds) await loadKinds();
    if (!kinds.length) return { type: 'empty', text: 'No things or relations are declared yet. Declare some in a .sambandha file, or open an example.' };
    const kind = kinds.some(k => k.name === msg.kind) ? msg.kind : kinds[0].name;
    const asOf = Number(msg.asOf) > 0 ? Math.floor(Number(msg.asOf)) : 0;
    const res = await deps.bridge(['sambandhaAtlas', '-payload', JSON.stringify({ kind, id: Number(msg.id) || 0, asOf })], { db: deps.db() });
    const a = res.data;
    return {
      type: 'state', kinds: kinds.map(k => ({ name: k.name, relation: !!k.relation })), kind: a.kind, id: a.id, asOf: a.asOf, tx: a.tx, exists: a.exists, label: a.label,
      candidates: a.candidates, svg: render.renderAtlas(a, { blast: !!msg.blast }), impact: render.renderImpact(a),
      summary: a.exists ? `${a.out.reduce((n, e) => n + e.count, 0)} linked from it · ${a.in.reduce((n, e) => n + e.count, 0)} linking to it` : '',
    };
  }

  async function handle(msg) {
    try {
      switch (msg && msg.type) {
        case 'ready': case 'focus': return [await focus(msg)];
        case 'refresh': kinds = null; return [await focus(msg)];
        default: return [];
      }
    } catch (err) {
      return [{ type: 'error', text: err.message }];
    }
  }
  return { handle };
}

const STYLE = `
body{margin:0;font-family:var(--vscode-font-family);color:var(--vscode-foreground);background:var(--vscode-editor-background);height:100vh;display:flex;flex-direction:column}
#bar{display:flex;gap:8px;align-items:center;flex-wrap:wrap;padding:8px 12px;border-bottom:1px solid var(--vscode-panel-border)}
select,button{background:var(--vscode-dropdown-background,var(--vscode-button-secondaryBackground));color:var(--vscode-dropdown-foreground,var(--vscode-foreground));border:1px solid var(--vscode-dropdown-border,var(--vscode-panel-border));border-radius:3px;padding:3px 8px}
button{cursor:pointer}button.on{background:var(--vscode-button-background);color:var(--vscode-button-foreground)}
#trail{padding:4px 12px;font-size:12px;color:var(--vscode-descriptionForeground);white-space:nowrap;overflow:auto}
#trail a{cursor:pointer;color:var(--vscode-textLink-foreground)}
#time{display:flex;gap:8px;align-items:center;padding:6px 12px;border-bottom:1px solid var(--vscode-panel-border)}
#time input{flex:1}#when{min-width:120px;font-size:12px;font-variant-numeric:tabular-nums}
#stage{flex:1;overflow:auto;padding:12px}
#side{border-top:1px solid var(--vscode-panel-border);padding:6px 12px;font-size:12px}
.err{color:var(--vscode-errorForeground);padding:12px;white-space:pre-wrap}
`;

function html(nonce) {
  return `<!doctype html><html><head><meta charset="utf-8"><meta http-equiv="Content-Security-Policy" content="default-src 'none'; style-src 'unsafe-inline'; script-src 'nonce-${nonce}'"><style>${render.STYLES}${STYLE}</style></head><body>
<div id="bar"><select id="kind" title="Kind"></select><select id="rec" title="Record"></select>
<button id="back" title="Back to the previous record">←</button><button id="blast" title="Show what removing this record would remove or block">Blast radius</button>
<button id="query" title="Open this record in the query panel">Query…</button><span id="summary" style="margin-left:auto;font-size:12px"></span></div>
<div id="trail"></div>
<div id="time"><button id="play" title="Replay the history of this neighbourhood">▶</button><span>past</span><input type="range" id="slider" min="1" max="1" value="1"><span>now</span><span id="when">now</span></div>
<div id="stage"><div class="cq-empty">Loading…</div></div><div id="side"></div>
<script nonce="${nonce}">
const vscode = acquireVsCodeApi();
const $ = id => document.getElementById(id);
let st = { kind: '', id: 0, tx: 1, asOf: 0 }, trail = [], blast = false, playing = null, waiting = false;
const send = (type, extra) => { waiting = true; vscode.postMessage({ type, ...extra }); };
const asOfNow = () => (Number($('slider').value) >= st.tx ? 0 : Number($('slider').value));
function focus(kind, id, keepTrail) {
  if (!keepTrail && st.kind) trail.push({ kind: st.kind, id: st.id, label: st.label });
  send('focus', { kind, id, asOf: asOfNow(), blast });
}
$('kind').onchange = () => { trail = []; send('focus', { kind: $('kind').value, id: 0, asOf: asOfNow(), blast }); };
$('rec').onchange = () => send('focus', { kind: st.kind, id: Number($('rec').value), asOf: asOfNow(), blast });
$('back').onclick = () => { const p = trail.pop(); if (p) send('focus', { kind: p.kind, id: p.id, asOf: asOfNow(), blast }); };
$('blast').onclick = () => { blast = !blast; $('blast').classList.toggle('on', blast); send('focus', { kind: st.kind, id: st.id, asOf: asOfNow(), blast }); };
$('query').onclick = () => vscode.postMessage({ type: 'query', kind: st.kind, id: st.id });
$('slider').oninput = () => { $('when').textContent = asOfNow() ? 'tx ' + asOfNow() : 'now'; if (!waiting) send('focus', { kind: st.kind, id: st.id, asOf: asOfNow(), blast }); };
$('slider').onchange = () => send('focus', { kind: st.kind, id: st.id, asOf: asOfNow(), blast });
$('play').onclick = () => {
  if (playing) { clearInterval(playing); playing = null; $('play').textContent = '▶'; return; }
  $('play').textContent = '⏸'; $('slider').value = 1;
  playing = setInterval(() => {
    if (waiting) return;
    const next = Number($('slider').value) + 1;
    if (next > st.tx) { clearInterval(playing); playing = null; $('play').textContent = '▶'; return; }
    $('slider').value = next; $('slider').oninput();
  }, 650);
};
$('stage').addEventListener('click', e => { const n = e.target.closest('.cq-anode'); if (n) focus(n.dataset.kind, Number(n.dataset.id)); });
$('stage').addEventListener('keydown', e => { if (e.key === 'Enter') { const n = e.target.closest('.cq-anode'); if (n) focus(n.dataset.kind, Number(n.dataset.id)); } });
$('trail').addEventListener('click', e => { const a = e.target.closest('a[data-i]'); if (!a) return; const i = Number(a.dataset.i), p = trail[i]; trail = trail.slice(0, i); send('focus', { kind: p.kind, id: p.id, asOf: asOfNow(), blast }); });
function fill(sel, items, value) { sel.textContent = ''; items.forEach(([v, t]) => { const o = document.createElement('option'); o.value = v; o.textContent = t; sel.appendChild(o); }); sel.value = value; }
window.addEventListener('message', ({ data: m }) => {
  waiting = false;
  if (m.type === 'error' || m.type === 'empty') { $('stage').innerHTML = ''; const d = document.createElement('div'); d.className = m.type === 'error' ? 'err' : 'cq-empty'; d.textContent = m.text; $('stage').appendChild(d); return; }
  const wasMax = Number($('slider').value) >= st.tx;
  st = { kind: m.kind, id: m.id, tx: Math.max(1, m.tx), asOf: m.asOf, label: m.label };
  $('slider').max = st.tx; if (wasMax && !m.asOf) $('slider').value = st.tx;
  fill($('kind'), m.kinds.map(k => [k.name, k.name + (k.relation ? ' (relation)' : '')]), m.kind);
  fill($('rec'), m.candidates.length ? m.candidates.map(c => [String(c.id), c.label]) : [['0', 'no records']], String(m.id));
  $('stage').innerHTML = m.svg; $('side').innerHTML = m.impact; $('summary').textContent = m.summary;
  $('when').textContent = m.asOf ? 'tx ' + m.asOf : 'now';
  $('back').disabled = !trail.length;
  const t = $('trail'); t.textContent = '';
  trail.forEach((p, i) => { const a = document.createElement('a'); a.dataset.i = i; a.textContent = p.label || p.kind; t.appendChild(a); t.appendChild(document.createTextNode(' › ')); });
  t.appendChild(document.createTextNode(m.label || ''));
});
send('ready', { kind: "__KIND__", id: "__ID__" });
</script></body></html>`;
}

function open(vscode, ctx, deps) {
  const panel = vscode.window.createWebviewPanel('cQliteAtlas', 'Sambandha atlas', vscode.ViewColumn.Active, { enableScripts: true, retainContextWhenHidden: true });
  const nonce = Math.random().toString(36).slice(2) + Date.now().toString(36);
  panel.webview.html = html(nonce).replace('"__KIND__"', JSON.stringify(deps.kind || '')).replace('"__ID__"', String(Number(deps.id) || 0));
  const controller = createController({ bridge: deps.bridge, db: () => deps.db });
  panel.webview.onDidReceiveMessage(async msg => {
    if (msg && msg.type === 'query') {
      await vscode.commands.executeCommand('cQlite.queryKind', msg.kind, msg.id);
      return;
    }
    for (const reply of await controller.handle(msg)) panel.webview.postMessage(reply);
  });
  return panel;
}

module.exports = { createController, html, open };
