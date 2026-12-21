'use strict';
// The explorer lists a database's Sambandha model beside its tables, and only when it has one.
const assert = require('assert');
const fs = require('fs');
const os = require('os');
const path = require('path');
const Module = require('module');
const cp = require('child_process');

const root = path.join(__dirname, '..', '..');
const bin = path.join(root, 'bin', 'cqlite-vscode-bridge');
const tmp = fs.mkdtempSync(path.join(os.tmpdir(), 'cqlite-explorer-'));
const settings = {}, handlers = new Map();
let provider;
const vscode = {
  EventEmitter: class { constructor() { this.event = () => {}; } fire() {} },
  TreeItem: class { constructor(label, state) { this.label = label; this.collapsibleState = state; } },
  TreeItemCollapsibleState: { None: 0, Collapsed: 1, Expanded: 2 },
  ThemeIcon: class { constructor(id) { this.id = id; } },
  ConfigurationTarget: { Workspace: 1, Global: 2 }, ViewColumn: { Beside: 2, One: 1, Active: -1 }, Uri: { file: fsPath => ({ fsPath }) },
  commands: { registerCommand: (id, h) => { handlers.set(id, h); return { dispose() {} }; }, executeCommand: async () => {} },
  window: { registerTreeDataProvider: (_id, p) => { provider = p; return { dispose() {} }; }, registerCustomEditorProvider: () => ({ dispose() {} }), showErrorMessage: m => { throw new Error(m); }, showInformationMessage() {}, setStatusBarMessage() {} },
  workspace: { workspaceFolders: [{ uri: { fsPath: root } }], onDidCloseTextDocument: () => ({ dispose() {} }),
    getConfiguration: () => ({ get: (k, d) => (k === 'bridgePath' ? bin : settings[k] === undefined ? d : settings[k]), update: async (k, v) => { settings[k] = v; } }) },
};
const load = Module._load;
Module._load = function (request, ...rest) { return request === 'vscode' ? vscode : load.call(this, request, ...rest); };
const ext = require('../src/extension');
const { prepare, EXAMPLES } = require('../src/examples');
const sambandha = require('../src/sambandha');

const bridge = (db, args) => new Promise((res, rej) => cp.execFile(bin, ['-db', db, ...args], (e, out) => { const p = JSON.parse(out); p.ok ? res(p) : rej(new Error(p.error)); }));
const labels = async node => (await provider.getChildren(node)).map(n => n.label);

(async () => {
  const context = { subscriptions: [], extensionPath: path.join(__dirname, '..'), globalState: { get: (_k, d) => d, update: async () => {} }, workspaceState: { get: (_k, d) => d, update: async () => {} } };
  ext.activate(context);
  const [dbNode] = await provider.getChildren();

  // a plain SQL database: no Sambandha node, and no .sbd file is created for it
  const plain = await prepare(EXAMPLES.find(e => e.id === 'legacy'), { root: path.join(__dirname, '..'), dir: tmp, bridge: (a, o) => bridge(o.db, a) });
  settings.database = plain.database;
  await handlers.get('cQlite.refresh')();
  assert.ok(!(await labels(dbNode)).some(l => /Sambandha/.test(l)), 'a SQL-only database has no Sambandha node');
  assert.ok(!fs.existsSync(sambandha.localModelPath(plain.database)), 'opening a SQL database must not create a model file');

  // a database with a model: the node, its actions, its kinds and their fields
  const shop = await prepare(EXAMPLES.find(e => e.id === 'shop'), { root: path.join(__dirname, '..'), dir: tmp, bridge: (a, o) => bridge(o.db, a) });
  for (const s of ['thing Customer { email: text NATURAL KEY, name: text }', 'relation Order { customer: Customer OWNED-BY, total: decimal > 0 }']) {
    await bridge(shop.database, ['-payload', JSON.stringify({ statement: s }), 'sambandha']);
  }
  settings.database = shop.database;
  await handlers.get('cQlite.refresh')();
  const top = await provider.getChildren(dbNode);
  const node = top.find(n => /^Sambandha \(2 kinds\)/.test(n.label));
  assert.ok(node, JSON.stringify(top.map(n => n.label)));
  assert.deepStrictEqual(await labels(node), ['Relationship atlas', 'Open Sambandha panel', 'Model diagram', 'Customer', 'Order']);
  const order = (await provider.getChildren(node)).find(n => n.label === 'Order');
  assert.strictEqual(order.description, 'relation');
  assert.deepStrictEqual(order.command, { command: 'cQlite.openAtlas', title: 'Open in atlas', arguments: ['Order'] });
  assert.ok((await provider.getChildren(order)).some(f => f.label === 'customer' && /OWNED-BY/.test(f.description)));
  for (const id of ['cQlite.openSambandha', 'cQlite.queryKind', 'cQlite.openAtlas', 'cQlite.showModel', 'cQlite.openExamples']) assert.ok(handlers.has(id), id);

  Module._load = load;
  fs.rmSync(tmp, { recursive: true, force: true });
  console.log('explorer sambandha smoke ok');
})().catch(e => { console.error(e); process.exit(1); });
