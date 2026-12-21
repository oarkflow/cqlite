'use strict';
// Runs every bundled example against the real bridge and checks what it produces renders.
const assert = require('assert');
const cp = require('child_process');
const fs = require('fs');
const os = require('os');
const path = require('path');
const { EXAMPLES, prepare } = require('../src/examples');
const { splitStatements } = require('../src/sambandha');
const render = require('../src/render');

const root = path.join(__dirname, '..');
const bin = path.join(root, '..', 'bin', 'cqlite-vscode-bridge');
const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'cqlite-examples-'));

function bridge(args, { db }) {
  // like the extension: flags (with their values) first, then the command
  const flags = [], rest = [];
  for (let i = 0; i < args.length; i += 1) { if (args[i].startsWith('-')) { flags.push(args[i], args[i + 1]); i += 1; } else rest.push(args[i]); }
  return new Promise((resolve, reject) => cp.execFile(bin, ['-db', db, ...flags, ...rest], { maxBuffer: 1 << 24 }, (err, out, errOut) => {
    let parsed; try { parsed = JSON.parse(out); } catch (_) { return reject(new Error(errOut || out || err.message)); }
    parsed.ok ? resolve(parsed) : reject(new Error(parsed.error));
  }));
}
const sb = (db, statement, params) => bridge(['-payload', JSON.stringify({ statement, params }), 'sambandha'], { db });
const byId = Object.fromEntries(EXAMPLES.map(e => [e.id, e]));
const prep = id => prepare(byId[id], { root, dir, bridge });
const run = async (db, text) => { const out = []; for (const s of splitStatements(text)) out.push(await sb(db, s)); return out; };
const sql = (db, q) => bridge(['-sql', q, 'execute'], { db });

(async () => {
  // every catalogued file exists
  for (const e of EXAMPLES) assert.ok(fs.existsSync(path.join(root, 'examples', e.file)), e.file);

  // ---- rendering showcase: each query renders as the comment above it promises
  let { database: db, file } = await prep('render');
  const queries = fs.readFileSync(file, 'utf8').split('\n').filter(l => !l.startsWith('--')).join('\n').split(';').map(q => q.trim()).filter(q => /^SELECT/i.test(q));
  assert.strictEqual(queries.length, 7);
  const res = [];
  for (const q of queries) res.push(await sql(db, q));
  res.forEach(r => assert.ok(r.rows.length > 0));
  const grid = render.renderGrid(res[0].columns, res[0].rows);
  assert.ok(grid.includes('class="cq-url"') && grid.includes('class="cq-email"') && grid.includes('cq-swatch'));
  assert.strictEqual(render.extractFeatures(res[1].columns, res[1].rows).length, 4);
  assert.strictEqual(render.suggestChart(res[2].columns, res[2].rows).kind, 'bar');
  assert.strictEqual(render.suggestChart(res[3].columns, res[3].rows).kind, 'line');
  const docs = render.renderGrid(res[4].columns, res[4].rows);
  assert.ok(docs.includes('data-detail') && docs.includes('cq-null'));
  assert.ok(render.renderJson(res[4].rows[0][1]).includes('vip'));
  const shapes = render.extractFeatures(res[5].columns, res[5].rows);
  assert.deepStrictEqual(shapes.map(f => f.geometry.type), ['Point', 'Polygon', 'LineString']);
  assert.ok(render.renderGrid(res[6].columns, res[6].rows).includes('cq-spark'));

  // ---- shop model
  ({ database: db, file } = await prep('shop'));
  const shop = await run(db, fs.readFileSync(file, 'utf8'));
  const answers = shop.filter(r => r.columns && r.columns.length); // the SELECTs, not the declarations or the UPDATE
  const last = n => answers[answers.length - n];
  assert.deepStrictEqual(last(4).rows.map(r => r[0]), ['ORD-3', 'ORD-1', 'ORD-2']);
  const spent = last(3);
  assert.deepStrictEqual(spent.columns, ['customer', 'spent', 'orders']);
  assert.strictEqual(String(spent.rows[0][0]), 'Binod');
  assert.strictEqual(render.suggestChart(spent.columns, spent.rows).kind, 'bar');
  assert.deepStrictEqual(last(2).rows.map(r => r[0]), ['asha@mail.example', 'binod@mail.example']);
  assert.deepStrictEqual(last(1).rows.map(r => r[0]), ['ORD-3', 'asha@mail.example']);
  const kinds = (await bridge(['sambandhaKinds'], { db })).data;
  assert.deepStrictEqual(kinds.kinds.map(k => k.name), ['Address', 'Customer', 'Order']);
  assert.ok(render.renderKinds(kinds).includes('OWNED'));

  // ---- the atlas over the shop: walk, travel in time, ask what a delete would do
  const { createController } = require('../src/atlasPanel');
  const atlas = createController({ bridge, db: () => db });
  const [home] = await atlas.handle({ type: 'ready', kind: 'Customer' });
  if (home.type === 'error') throw new Error(home.text);
  assert.deepStrictEqual(home.kinds.map(k => k.name), ['Address', 'Customer', 'Order']);
  const asha = home.candidates.find(c => c.label === 'asha@mail.example');
  const [now] = await atlas.handle({ type: 'focus', kind: 'Customer', id: asha.id, blast: true });
  assert.ok(now.svg.includes('data-kind="Order"') && now.svg.includes('data-kind="Address"') && now.svg.includes('removed with it'));
  assert.ok(now.impact.includes('DELETE') && now.impact.includes('PURGE'));
  const [walked] = await atlas.handle({ type: 'focus', kind: 'Order', id: Number(/data-kind="Order" data-id="(\d+)"/.exec(now.svg)[1]) });
  assert.strictEqual(walked.kind, 'Order');
  assert.ok(walked.svg.includes('asha@mail.example'), 'walking to an order shows its customer');
  const [past] = await atlas.handle({ type: 'focus', kind: 'Customer', id: asha.id, asOf: now.tx - 1 });
  assert.ok(past.svg.includes('→ now: ') && past.svg.includes('Asha Gurung'), 'the earlier name is marked against the current one');
  assert.strictEqual((await atlas.handle({ type: 'focus', kind: 'Customer', id: asha.id, asOf: 1 }))[0].exists, false);

  // ---- privacy: preview changes nothing, the purge erases
  ({ database: db, file } = await prep('privacy'));
  const priv = await run(db, fs.readFileSync(file, 'utf8'));
  assert.ok(/plan for/i.test(priv[priv.length - 3].message || ''), JSON.stringify(priv[priv.length - 3]));
  assert.deepStrictEqual(priv[priv.length - 1].rows.map(r => r[0]), ['esha@mail.example']);
  assert.ok((await bridge(['sambandhaVerify'], { db })).ok);

  // ---- legacy: the SQL tables exist first, then the model adopts them
  ({ database: db, file } = await prep('legacy'));
  assert.strictEqual((await sql(db, 'SELECT COUNT(*) FROM orders')).rows[0][0], 3);
  const legacy = await run(db, fs.readFileSync(file, 'utf8'));
  assert.deepStrictEqual(legacy[legacy.length - 1].rows.map(r => [r[0], Number(r[1])]), [['ada@mail.example', 50], ['bob@mail.example', 5]]);

  // every example can be recreated from scratch and run again
  await prep('shop'); await run((await prep('shop')).database, fs.readFileSync(path.join(root, 'examples', byId.shop.file), 'utf8'));

  fs.rmSync(dir, { recursive: true, force: true });
  console.log('examples smoke ok');
})().catch(e => { console.error(e); process.exit(1); });
