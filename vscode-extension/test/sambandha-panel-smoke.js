'use strict';
const assert = require('assert');
const { createController, html } = require('../src/sambandhaPanel');

(async () => {
  const calls = [], mem = {};
  const bridge = async (args) => {
    calls.push(args);
    if (args[0] === 'sambandhaKinds') return { ok: true, data: { adopted: ['customers'], kinds: [{ name: 'Customer', fields: [{ name: 'email', type: 'text' }] }, { name: 'Order', relation: true, fields: [{ name: 'customer', type: 'Customer', link: true, lifecycle: 'OWNED-BY' }] }] } };
    if (args[0] === 'sambandhaVerify') return { ok: true, message: 'ok' };
    const req = JSON.parse(args[2]);
    if (/boom/.test(req.statement)) throw new Error('boom failed');
    return { ok: true, sql: req.statement, columns: ['email', 'total'], rows: [['a@x.com', '15.00'], ['<b>', '3.00']], durationMs: 2 };
  };
  const c = createController({ bridge, db: () => 'tcp://h:1', store: { get: (k, d) => mem[k] ?? d, update: async (k, v) => { mem[k] = v; } } });

  const ready = await c.handle({ type: 'ready' });
  assert.strictEqual(ready[0].kinds.length, 2);
  assert.deepStrictEqual(ready[0].adopted, ['customers']);
  assert.ok(ready[0].diagram.includes('<svg'));

  // two statements run one by one, with the parameters bound on each
  calls.length = 0;
  const run = await c.handle({ type: 'run', text: 'INSERT INTO A { x: :x };\nSELECT * FROM A', params: '{"x": 1}', atomic: false });
  const res = run.find(r => r.type === 'result');
  assert.strictEqual(calls.filter(a => a[0] === 'sambandha').length, 2);
  assert.deepStrictEqual(JSON.parse(calls[0][2]).params, { x: 1 });
  assert.ok(res.html.includes('data-tab="chart"') && res.html.includes('&lt;b&gt;') && !res.html.includes('<b>'));
  assert.strictEqual(res.rows, 2);

  // atomic: one request carrying every statement
  calls.length = 0;
  await c.handle({ type: 'run', text: 'INSERT INTO A { x: 1 }\nINSERT INTO A { x: 2 }', atomic: true });
  const atomic = calls.filter(a => a[0] === 'sambandha');
  assert.strictEqual(atomic.length, 1);
  assert.strictEqual(JSON.parse(atomic[0][2]).atomic, true);

  // explain prefixes, but not twice
  calls.length = 0;
  await c.handle({ type: 'explain', text: 'PURGE FROM Customer WHERE email = :e', params: '{"e":"a"}' });
  assert.ok(JSON.parse(calls[0][2]).statement.startsWith('EXPLAIN PURGE'));

  // errors come back as messages, and are remembered in the history
  const err = await c.handle({ type: 'run', text: 'boom' });
  assert.deepStrictEqual(err, [{ type: 'error', text: 'boom failed' }]);
  assert.strictEqual(mem['cQlite.sambandhaHistory'][0].ok, false);
  assert.strictEqual((await c.handle({ type: 'run', text: 'x', params: '[1]' }))[0].type, 'error');
  assert.ok((await c.handle({ type: 'run', text: '  ' }))[0].text.includes('Write a statement'));
  assert.ok((await c.handle({ type: 'run', text: 'x', params: '{bad' }))[0].text.includes('JSON object'));

  // history: newest first, no duplicates, clearable
  await c.handle({ type: 'run', text: 'SELECT * FROM A' });
  assert.strictEqual(mem['cQlite.sambandhaHistory'].filter(h => h.text === 'SELECT * FROM A').length, 1);
  await c.handle({ type: 'clearHistory' });
  assert.deepStrictEqual(mem['cQlite.sambandhaHistory'], []);

  // JSON detail is escaped; verify reports
  assert.ok((await c.handle({ type: 'detail', text: '{"a":"<x>"}' }))[0].html.includes('&lt;x&gt;'));
  assert.ok((await c.handle({ type: 'verify' }))[0].text.includes('verified'));
  assert.ok(c.lastResult().rows.length);

  const page = html('N');
  assert.ok(page.includes("script-src 'nonce-N'") && page.includes('id="editor"'));
  console.log('sambandha panel smoke ok');
})().catch(e => { console.error(e); process.exit(1); });
