// Exercises the Database Tools module against the real bridge binary with a
// fake `vscode` host: palette commands, the webview message flow, generated
// webview script validity, and encrypted-database error reporting.
const assert = require('assert');
const childProcess = require('child_process');
const fs = require('fs');
const Module = require('module');
const os = require('os');
const path = require('path');
const vm = require('vm');

const root = path.resolve(__dirname, '../..');
const bridgeBin = path.join(root, 'bin/cqlite-vscode-bridge');
const tmp = fs.mkdtempSync(path.join(os.tmpdir(), 'cqlite-tools-'));
const dbPath = path.join(tmp, 'tools.cq');

const handlers = new Map();
const infos = [];
let nextSave = [];   // queue of paths returned by showSaveDialog
let nextOpen = [];   // queue of paths returned by showOpenDialog
let panel;
const posted = [];
const vscode = {
  Uri: { file: fsPath => ({ fsPath }) },
  ViewColumn: { Active: 1 },
  commands: { registerCommand: (id, fn) => { handlers.set(id, fn); return { dispose() {} }; } },
  window: {
    showSaveDialog: async () => { const p = nextSave.shift(); return p ? { fsPath: p } : undefined; },
    showOpenDialog: async () => { const p = nextOpen.shift(); return p ? [{ fsPath: p }] : undefined; },
    showInformationMessage: async message => { infos.push(message); },
    showWarningMessage: async (message, _opts, choice) => choice,
    showErrorMessage: async message => { throw new Error(message); },
    createWebviewPanel: () => {
      let receive;
      panel = {
        webview: { html: '', onDidReceiveMessage: fn => { receive = fn; }, postMessage: m => { posted.push(m); } },
        reveal() {}, onDidDispose() {}, send: m => receive(m)
      };
      return panel;
    }
  }
};
const originalLoad = Module._load;
Module._load = (request, ...rest) => request === 'vscode' ? vscode : originalLoad(request, ...rest);
const tools = require('../src/tools');

function bridge(args, { db, env }) {
  const flags = [];
  const cmds = [];
  for (let i = 0; i < args.length; i += 1) {
    if (args[i].startsWith('-')) { flags.push(args[i], args[i + 1]); i += 1; } else cmds.push(args[i]);
  }
  return new Promise((resolve, reject) => {
    childProcess.execFile(bridgeBin, ['-db', db, ...flags, ...cmds], { env: { ...process.env, ...env } }, (err, stdout, stderr) => {
      let parsed;
      try { parsed = JSON.parse(stdout); } catch (_) { return reject(new Error(stderr || err.message)); }
      if (!parsed.ok) { const e = new Error(parsed.error); e.code = parsed.code; return reject(e); }
      resolve(parsed);
    });
  });
}
const sql = (db, statement, env) => bridge(['-sql', statement, 'execute'], { db, env });
const waitFor = async (predicate, what) => {
  const end = Date.now() + 8000;
  while (Date.now() < end) { if (predicate()) return; await new Promise(r => setTimeout(r, 10)); }
  throw new Error('timed out waiting for ' + what);
};

async function main() {
  await sql(dbPath, `CREATE TABLE places (id INTEGER PRIMARY KEY, name TEXT, emb TEXT, lat REAL, lon REAL)`);
  await sql(dbPath, `INSERT INTO places VALUES (1,'ktm','[0.9,0.1]',27.70,85.32),(2,'pkr','[0.1,0.9]',28.21,83.98),(3,'bkt','[0.8,0.2]',27.67,85.43)`);
  await sql(dbPath, `CREATE TABLE districts (id INTEGER PRIMARY KEY, name TEXT, geom GEOMETRY)`);
  await sql(dbPath, `INSERT INTO districts VALUES
    (1,'valley','{"type":"Polygon","coordinates":[[[85.2,27.6],[85.5,27.6],[85.5,27.8],[85.2,27.8],[85.2,27.6]]]}'),
    (2,'west','{"type":"Polygon","coordinates":[[[83.8,28.0],[84.2,28.0],[84.2,28.4],[83.8,28.4],[83.8,28.0]]]}')`);

  const refreshed = [];
  const context = { subscriptions: [] };
  tools.register(context, {
    bridge, vscode,
    ensureDatabase: async () => dbPath,
    normalize: p => path.resolve(p),
    schema: db => bridge(['schema'], { db }),
    refresh: async db => { refreshed.push(db); },
    open: async () => {}
  });
  for (const id of ['cQlite.openTools', 'cQlite.backupDatabase', 'cQlite.restoreBackup', 'cQlite.checkIntegrity',
    'cQlite.exportSqlDump', 'cQlite.importSqlDump', 'cQlite.importSqliteFile']) {
    assert(handlers.has(id), `command not registered: ${id}`);
  }

  // Palette: integrity, backup, restore, export, import.
  await handlers.get('cQlite.checkIntegrity')();
  assert(infos.includes('Integrity check passed'), 'integrity message missing');

  const backup = path.join(tmp, 'b.cqb');
  nextSave = [backup];
  await handlers.get('cQlite.backupDatabase')();
  assert(fs.statSync(backup).size > 0, 'backup file not written');

  const restored = path.join(tmp, 'restored');
  nextOpen = [backup]; nextSave = [restored];
  await handlers.get('cQlite.restoreBackup')();
  const count = await sql(restored, 'SELECT count(*) FROM places');
  assert.strictEqual(count.rows[0][0], 3, 'restored database is missing rows');

  const dump = path.join(tmp, 'dump.sql');
  nextSave = [dump];
  await handlers.get('cQlite.exportSqlDump')();
  assert(/CREATE TABLE/i.test(fs.readFileSync(dump, 'utf8')), 'dump lacks DDL');

  const copy = path.join(tmp, 'copy.cq');
  await sql(copy, 'CREATE TABLE seed (x INTEGER)');
  const savedDb = dbPath;
  // Import the dump into a different database via the action table directly.
  const actions = tools.createActions({ bridge, vscode });
  nextOpen = [dump];
  const imp = await actions.importSQL(path.join(tmp, 'copy2.cq'));
  assert(imp.mutated && /Imported SQL/.test(imp.message), 'importSQL failed');
  assert.strictEqual((await sql(path.join(tmp, 'copy2.cq'), 'SELECT count(*) FROM places')).rows[0][0], 3);
  assert.strictEqual(savedDb, dbPath);

  // Cancelled dialogs are a no-op, not an error.
  nextSave = [];
  assert.strictEqual(await actions.backup(dbPath), null, 'cancelled backup should return null');

  // Real SQLite file import (skipped when the sqlite3 CLI is unavailable).
  const sqlite3 = childProcess.spawnSync('sqlite3', ['-version']);
  if (!sqlite3.error) {
    const legacy = path.join(tmp, 'legacy.sqlite');
    childProcess.execFileSync('sqlite3', [legacy, 'PRAGMA journal_mode=DELETE; CREATE TABLE legacy(a INTEGER, b TEXT); INSERT INTO legacy VALUES (1,"x"),(2,"y");']);
    nextOpen = [legacy];
    const res = await actions.importSQLite(path.join(tmp, 'copy3.cq'));
    assert(res.mutated, 'importSQLite did not report mutation');
    assert.strictEqual((await sql(path.join(tmp, 'copy3.cq'), 'SELECT count(*) FROM legacy')).rows[0][0], 2);
  }

  // Webview: generated page parses and the message loop answers.
  await handlers.get('cQlite.openTools')();
  assert(panel, 'tools panel was not created');
  const html = panel.webview.html;
  assert(html.includes('Shapes (GeoJSON column)') && html.includes('id="g-geom"') && html.includes('Containing the point'), 'geo search lacks the polygon-places mode');
  for (const heading of ['Overview', 'Health &amp; maintenance', 'Backup &amp; restore', 'Import &amp; export', 'Vector search', 'Geo search']) {
    assert(html.includes(`<h2>${heading}</h2>`), `missing section: ${heading}`);
  }
  const script = /<script>([\s\S]*)<\/script>/.exec(html)[1];
  new vm.Script(script, { filename: 'tools-webview.js' });
  assert(html.includes('"places"'), 'schema not embedded for the search selectors');

  panel.send({ type: 'run', id: 1, action: 'info' });
  await waitFor(() => posted.some(m => m.id === 1), 'info result');
  const info = posted.find(m => m.id === 1).result.data;
  assert.strictEqual(info.objects.find(o => o.name === 'places').rows, 3);
  assert.strictEqual(info.objects.find(o => o.name === 'districts').rows, 2);
  assert.strictEqual(info.encrypted, false);

  panel.send({ type: 'run', id: 2, action: 'vectorSearch', payload: { table: 'places', column: 'emb', metric: 'cosine', query: [1, 0], k: 2 } });
  await waitFor(() => posted.some(m => m.id === 2), 'vector result');
  const vec = posted.find(m => m.id === 2);
  assert.strictEqual(vec.result.rows[0][2], 'ktm', JSON.stringify(vec));

  panel.send({ type: 'run', id: 3, action: 'geoSearch', payload: { table: 'places', latColumn: 'lat', lonColumn: 'lon', queryLat: 28.2, queryLon: 84, k: 1 } });
  await waitFor(() => posted.some(m => m.id === 3), 'geo result');
  assert.strictEqual(posted.find(m => m.id === 3).result.rows[0][2], 'pkr');

  // Polygon places: a point inside the valley polygon is at distance 0.
  panel.send({ type: 'run', id: 30, action: 'geoSearch', payload: { table: 'districts', geomColumn: 'geom', mode: 'nearest', queryLat: 27.7, queryLon: 85.3, k: 2 } });
  await waitFor(() => posted.some(m => m.id === 30), 'polygon nearest');
  const poly = posted.find(m => m.id === 30).result;
  assert.strictEqual(poly.rows[0][2], 'valley', JSON.stringify(poly));
  assert.strictEqual(poly.rows[0][0], 0, 'inside a polygon the distance is 0');
  assert(poly.rows[1][0] > 100, 'the other district is far away');
  panel.send({ type: 'run', id: 31, action: 'geoSearch', payload: { table: 'districts', geomColumn: 'geom', mode: 'containing', queryLat: 28.2, queryLon: 84.0 } });
  await waitFor(() => posted.some(m => m.id === 31), 'polygon containing');
  assert.strictEqual(posted.find(m => m.id === 31).result.rows[0][2], 'west');
  panel.send({ type: 'run', id: 32, action: 'geoSearch', payload: { table: 'districts', geomColumn: 'geom', mode: 'within', radiusKm: 30, queryLat: 27.9, queryLon: 85.35, k: 5 } });
  await waitFor(() => posted.some(m => m.id === 32), 'polygon within');
  assert.deepStrictEqual(posted.find(m => m.id === 32).result.rows.map(r => r[2]), ['valley']);

  panel.send({ type: 'run', id: 4, action: 'vectorSearch', payload: { table: 'nope', column: 'x', query: [1], k: 1 } });
  await waitFor(() => posted.some(m => m.id === 4), 'error result');
  assert.strictEqual(posted.find(m => m.id === 4).type, 'error');

  panel.send({ type: 'run', id: 5, action: 'vacuum' });
  await waitFor(() => posted.some(m => m.id === 5), 'vacuum result');
  assert(refreshed.length > 0, 'mutating action did not refresh the explorer');

  // Encrypted databases report a machine-readable wrong_key code.
  const enc = path.join(tmp, 'enc.cq');
  await sql(enc, 'CREATE TABLE s (v TEXT)', { CQLITE_PASSPHRASE: 'pw' });
  await assert.rejects(sql(enc, 'SELECT 1'), err => err.code === 'wrong_key');
  await assert.rejects(sql(enc, 'SELECT 1', { CQLITE_PASSPHRASE: 'bad' }), err => err.code === 'wrong_key');
  assert.strictEqual((await sql(enc, 'SELECT count(*) FROM s', { CQLITE_PASSPHRASE: 'pw' })).rows[0][0], 0);
  const encInfo = await bridge(['info'], { db: enc, env: { CQLITE_PASSPHRASE: 'pw' } });
  assert.strictEqual(encInfo.data.encrypted, true);

  console.log('Database tools (actions, panel, search, encryption) passed.');
}

main().catch(e => { console.error(e.stack || e); process.exitCode = 1; }).finally(() => {
  Module._load = originalLoad;
  fs.rmSync(tmp, { recursive: true, force: true });
});
