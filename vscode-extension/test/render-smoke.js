'use strict';
const assert = require('assert');
const r = require('../src/render');

// ---- value typing
assert.strictEqual(r.detectType(null), 'null');
assert.strictEqual(r.detectType(7), 'int');
assert.strictEqual(r.detectType(1.5), 'float');
assert.strictEqual(r.detectType('10.50'), 'decimal');
assert.strictEqual(r.detectType('2026-12-21'), 'date');
assert.strictEqual(r.detectType('2026-12-21T10:00:00Z'), 'datetime');
assert.strictEqual(r.detectType('123e4567-e89b-12d3-a456-426614174000'), 'uuid');
assert.strictEqual(r.detectType('https://example.com/a'), 'url');
assert.strictEqual(r.detectType('ada@x.com'), 'email');
assert.strictEqual(r.detectType('#ff8800'), 'color');
assert.strictEqual(r.detectType('{"a":1}'), 'json');
assert.strictEqual(r.detectType('[0.1,0.2,0.3]'), 'vector');
assert.strictEqual(r.detectType('{"type":"Point","coordinates":[85.3,27.7]}'), 'geojson');
assert.strictEqual(r.detectType('hello'), 'text');

// ---- escaping: result data is untrusted
const evil = '<img src=x onerror=alert(1)>';
assert.ok(!r.formatCell(evil).html.includes('<img'), 'text cells must be escaped');
assert.ok(!r.formatCell('https://x.com/"><script>').html.includes('<script>'), 'urls must be escaped');
const grid = r.renderGrid(['name'], [[evil]]);
assert.ok(!grid.includes('<img src=x'), 'the grid must escape cell values');

// ---- column inference and the grid
const cols = ['name', 'total', 'day'];
const rows = [['Ada', '15.00', '2026-01-01'], ['Bob', 7, '2026-01-02'], ['Cy', null, '2026-01-03']];
assert.deepStrictEqual(r.inferColumnTypes(cols, rows), ['text', 'decimal', 'date']);
const html = r.renderGrid(cols, rows);
assert.ok(html.includes('class="cq-null"') && html.includes('text-align:right'));

// ---- JSON tree
const tree = r.renderJson({ a: [1, 2, { b: '<x>' }], c: null });
assert.ok(tree.includes('<details') && tree.includes('&lt;x&gt;') && !tree.includes('<x>'));
assert.ok(r.renderJson('{"k":1}').includes('cq-j-key'));

// ---- charts
const spec = r.suggestChart(['region', 'sales', 'cost'], [['N', 10, 4], ['S', 20, 9]]);
assert.deepStrictEqual(spec, { kind: 'bar', x: 0, ys: [1, 2] });
assert.strictEqual(r.suggestChart(['d', 'v'], [['2026-01-01', 1], ['2026-01-02', 2]]).kind, 'line');
assert.strictEqual(r.suggestChart(['name'], [['a']]), null);
const bar = r.renderChart(spec, ['region', 'sales', 'cost'], [['N', 10, 4], ['S', 20, 9]]);
assert.ok(bar.startsWith('<svg') && (bar.match(/<rect /g) || []).length >= 4);
assert.ok(r.renderChart({ kind: 'pie', x: 0, ys: [1] }, ['k', 'v'], [['a', 1], ['b', 3]]).includes('<path'));
assert.ok(r.renderChart({ kind: 'scatter', x: 0, ys: [1] }, ['x', 'y'], [[1, 2], [2, 4]]).includes('<circle'));
assert.ok(r.renderChart(spec, ['a'], []).includes('Nothing to chart'));
assert.deepStrictEqual(r.niceTicks(0, 97), [0, 20, 40, 60, 80, 100]);

// ---- maps
const pts = r.extractFeatures(['city', 'lat', 'lon'], [['Pokhara', 28.2, 83.98], ['Kathmandu', 27.7, 85.3]]);
assert.strictEqual(pts.length, 2);
const map = r.renderMap(pts);
assert.ok(map.includes('<circle') && map.includes('Pokhara'));
const poly = r.extractFeatures(['name', 'shape'], [['park', '{"type":"Polygon","coordinates":[[[0,0],[1,0],[1,1],[0,0]]]}']]);
assert.ok(r.renderMap(poly).includes('<path fill'));
assert.deepStrictEqual(r.parseWkt('POINT (85.3 27.7)'), { type: 'Point', coordinates: [85.3, 27.7] });
assert.ok(r.renderMap([]).includes('No geometry'));

// ---- diagrams
const model = { adopted: [], kinds: [
  { name: 'Customer', fields: [{ name: 'email', type: 'text', naturalKey: true }, { name: 'orders', type: 'Order', link: true, array: true, lifecycle: 'OWNED' }] },
  { name: 'Order', relation: true, fields: [{ name: 'customer', type: 'Customer', link: true, lifecycle: 'OWNED-BY' }, { name: 'total', type: 'decimal' }] },
] };
const kd = r.renderKinds(model);
assert.ok(kd.includes('Customer') && kd.includes('marker-end') && kd.includes('OWNED'));
assert.ok(r.renderKinds({ kinds: [] }).includes('No things'));
const sd = r.renderSchemaDiagram({ objects: [
  { name: 'customers', type: 'table', columns: [{ name: 'id', primaryKey: true }] },
  { name: 'orders', type: 'table', columns: [{ name: 'id', primaryKey: true }, { name: 'customer_id' }], foreignKeys: [{ from: ['customer_id'], table: 'customers', to: ['id'] }] },
] });
assert.ok(sd.includes('orders') && sd.includes('<line'));

// ---- exports
const c = ['a', 'b'], d = [[1, 'x,y'], [null, 'say "hi"\nnow']];
assert.strictEqual(r.toCSV(c, d), 'a,b\n1,"x,y"\n,"say ""hi""\nnow"\n');
assert.ok(r.toMarkdown(c, [[1, 'a|b']]).includes('a\\|b'));
assert.deepStrictEqual(JSON.parse(r.toJSON(c, d)), [{ a: 1, b: 'x,y' }, { a: null, b: 'say "hi"\nnow' }]);
assert.strictEqual(r.toInsertSQL(c, [[1, "it's"]], 't'), `INSERT INTO "t" ("a", "b") VALUES (1, 'it''s');\n`);
console.log('render smoke ok');

// ---- atlas
{
  const atlas = {
    kind: 'Customer', relation: false, id: 1, asOf: 4, tx: 6, exists: true, label: 'a@x', 
    fields: [{ name: 'email', type: 'text', naturalKey: true }, { name: 'name', type: 'text' }, { name: 'addresses', type: 'Address', link: true, lifecycle: 'OWNED', array: true }],
    values: { id: 1, email: 'a@x', name: 'A' }, live: { id: 1, email: 'a@x', name: '<B>' },
    out: [{ field: 'addresses', kind: 'Address', lifecycle: 'OWNED', array: true, count: 1, nodes: [{ kind: 'Address', id: 2, label: '12 Lakeside' }] }],
    in: [{ field: 'customer', kind: 'Order', lifecycle: 'REFERENCED', count: 30, nodes: [{ kind: 'Order', id: 3, label: 'ORD-1' }] }],
    candidates: [], impact: { delete: { ok: false, text: 'cannot delete Customer#1: referenced by 1 Order as customer' }, purge: { ok: true, text: 'plan for: x\naffected: 3' } },
  };
  const svg = r.renderAtlas(atlas);
  assert.ok(svg.includes('data-kind="Order" data-id="3"') && svg.includes('data-kind="Address" data-id="2"'), 'neighbours are walkable');
  assert.ok(svg.includes('→ now: ') && svg.includes('&lt;B&gt;') && !svg.includes('<B>'), 'time travel marks what changed, escaped');
  assert.ok(svg.includes('+ 29 more'));
  const live = { ...atlas, asOf: 0, live: undefined };
  const plain = r.renderAtlas(live), blast = r.renderAtlas(live, { blast: true });
  assert.ok(!plain.includes('removed with it') && blast.includes('removed with it') && blast.includes('blocks removal'));
  assert.ok(!r.renderAtlas(atlas, { blast: true }).includes('removed with it'), 'no blast radius in the past');
  assert.deepStrictEqual(['out', 'in', 'in', 'out'].map((side, i) => r.fate({ lifecycle: ['OWNED', 'OWNED-BY', 'REFERENCED', 'SHARED'][i] }, side)), ['removed', 'removed', 'blocks', 'kept']);
  const imp = r.renderImpact(atlas);
  assert.ok(imp.includes('⛔') && imp.includes('referenced by 1 Order') && imp.includes('affected: 3') && imp.includes('✓'));
  assert.ok(r.renderAtlas({ kind: 'Customer', id: 9, asOf: 2, exists: false }).includes('did not exist at transaction 2'));
  console.log('atlas render ok');
}
