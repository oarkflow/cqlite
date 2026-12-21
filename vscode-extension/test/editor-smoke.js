'use strict';
// The one editor behind the data viewer, the Manage preview and the Sambandha panel.
const assert = require('assert');
const vm = require('vm');
const editor = require('../src/ui/editor');

const win = { HTMLTextAreaElement: function () {} };
win.HTMLTextAreaElement.prototype = {};
Object.defineProperty(win.HTMLTextAreaElement.prototype, 'value', { get() { return ''; }, set() {}, configurable: true });
win.window = win;
const { highlight, attach } = vm.runInNewContext(editor.script, win);

assert.ok(highlight("SELECT 'a' FROM t -- x", 'sql').includes('<span class="sql-token-keyword">SELECT</span>'));
assert.ok(highlight('SELECT 1', 'sql').includes('sql-token-number'));
const s = highlight('relation Order { customer: Customer OWNED-BY, total: decimal > 0 }\nSELECT x FROM Order WHERE y = :min', 'sambandha');
assert.ok(s.includes('>OWNED-BY</span>') && s.includes('sql-token-type">decimal') && s.includes('sql-token-param">:min'), s);
assert.ok(highlight('SELECT <script>', 'sql').includes('&lt;script&gt;'), 'text is escaped');
assert.ok(!highlight('x', 'sql').includes('sql-token-keyword'));

// attach: typing, scrolling and setting .value from script all re-render
const code = { innerHTML: '' }, pre = { scrollTop: 0, scrollLeft: 0, querySelector: () => code };
const listeners = {}, ta = Object.create(win.HTMLTextAreaElement.prototype, {}); Object.assign(ta, { scrollTop: 5, scrollLeft: 0, addEventListener: (t, f) => { listeners[t] = f; } });
let current = '';
Object.defineProperty(win.HTMLTextAreaElement.prototype, 'value', { get() { return current; }, set(v) { current = v; }, configurable: true });
attach(ta, pre, () => 'sql');
assert.ok(typeof listeners.input === 'function' && typeof listeners.scroll === 'function');
ta.value = 'DELETE FROM t';
assert.ok(code.innerHTML.includes('>DELETE</span>'), 'a value set from script is highlighted');

const html = editor.markup('manageSql', { label: 'SQL', value: 'a<b' });
assert.ok(html.includes('id="manageSqlHighlight"') && html.includes('id="manageSql"') && html.includes('a&lt;b'));
console.log('editor smoke ok');
