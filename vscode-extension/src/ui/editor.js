'use strict';
// One code editor for every webview: a textarea over a highlighted <pre>. The script defines
// window.cqEditor.highlight(text, language) and cqEditor.attach(textarea, pre, getLanguage);
// the languages are 'sql' and 'sambandha'. Put the script in a page once, and the markup
// from markup() wherever an editor is wanted.
const SQL = 'ABORT ACTION ADD AFTER ALL ALTER ANALYZE AND AS ASC ATTACH AUTOINCREMENT BEFORE BEGIN BETWEEN BY CASCADE CASE CAST CHECK COLLATE COLUMN COMMIT CONFLICT CONSTRAINT CREATE CROSS CURRENT_DATE CURRENT_TIME CURRENT_TIMESTAMP DATABASE DEFAULT DEFERRABLE DEFERRED DELETE DESC DETACH DISTINCT DROP EACH ELSE END ESCAPE EXCEPT EXCLUDE EXCLUSIVE EXISTS EXPLAIN FAIL FILTER FIRST FOLLOWING FOR FOREIGN FROM FULL GLOB GROUP GROUPS HAVING IF IGNORE IMMEDIATE IN INDEX INDEXED INITIALLY INNER INSERT INSTEAD INTERSECT INTO IS ISNULL JOIN KEY LAST LEFT LIKE LIMIT MATCH MATERIALIZED NATURAL NO NOT NOTHING NOTNULL NULL NULLS OF OFFSET ON OR ORDER OTHERS OUTER OVER PARTITION PLAN PRAGMA PRECEDING PRIMARY QUERY RAISE RANGE RECURSIVE REFERENCES REGEXP REINDEX RELEASE RENAME REPLACE RESTRICT RETURNING RIGHT ROLLBACK ROW ROWS SAVEPOINT SELECT SET STRICT TABLE TEMP TEMPORARY THEN TIES TO TRANSACTION TRIGGER UNBOUNDED UNION UNIQUE UPDATE USING VACUUM VALUES VIEW VIRTUAL WHEN WHERE WINDOW WITH WITHOUT';
const SAMBANDHA = 'THING RELATION NATURAL KEY OWNED OWNED-BY SHARED REFERENCED RESTRICT REQUIRED AUTO ADOPT TABLE RELEASE PURGE MERGE EXPLAIN INSERT INTO UPDATE SET DELETE CASCADE FROM SELECT WHERE GROUP BY ORDER LIMIT OFFSET HAVING WITH RECURSIVE UNION INTERSECT EXCEPT AS OF AND OR NOT IN IS NULL DESC ASC DISTINCT VALUES ATOMIC';
const FUNCTIONS = 'AVG COUNT GROUP_CONCAT MAX MIN SUM ABS COALESCE IFNULL INSTR LENGTH LOWER LTRIM NULLIF ROUND RTRIM SUBSTR TRIM TYPEOF UPPER DATE TIME DATETIME STRFTIME NOW JSON JSON_ARRAY JSON_OBJECT JSON_EXTRACT';
const TYPES = 'TEXT INT INTEGER DECIMAL BOOL BOOLEAN TIMESTAMP JSON BLOB FLOAT REAL DATE';

// script is an expression: `const cqEditor = ${script};` gives a page the editor.
const script = `(function () {
  var SQL = new Set(${JSON.stringify(SQL)}.split(' '));
  var SAMB = new Set(${JSON.stringify(SAMBANDHA)}.split(' '));
  var FUNCS = new Set(${JSON.stringify(FUNCTIONS)}.split(' '));
  var TYPES = new Set(${JSON.stringify(TYPES)}.split(' '));
  function esc(s) { return s.replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;'); }
  function highlight(text, language) {
    var samb = language === 'sambandha', keywords = samb ? SAMB : SQL, html = '', i = 0;
    while (i < text.length) {
      var start = i, kind = '', c = text[i], n = text[i + 1];
      if (c === '-' && n === '-') { kind = 'comment'; while (i < text.length && text[i] !== '\\n') i++; }
      else if (c === '/' && n === '*') { kind = 'comment'; i += 2; while (i < text.length && !(text[i] === '*' && text[i + 1] === '/')) i++; i = Math.min(text.length, i + 2); }
      else if (c === "'") { kind = 'string'; i++; while (i < text.length) { if (text[i] === "'" && text[i + 1] === "'") { i += 2; continue; } if (text[i++] === "'") break; } }
      else if (c === '"' || c === '\`' || (c === '[' && !samb)) { kind = 'identifier'; var close = c === '[' ? ']' : c; i++; while (i < text.length && text[i] !== close) i++; if (i < text.length) i++; }
      else if (c === ':' && /[A-Za-z_]/.test(n || '')) { kind = 'param'; i++; while (i < text.length && /[A-Za-z0-9_]/.test(text[i])) i++; }
      else if (/[0-9]/.test(c)) { kind = 'number'; i++; while (i < text.length && /[0-9A-Fa-f_xX.eE]/.test(text[i])) i++; }
      else if (/[A-Za-z_]/.test(c)) {
        i++; while (i < text.length && /[A-Za-z0-9_$]/.test(text[i])) i++;
        var word = text.slice(start, i).toUpperCase();
        if (samb && word === 'OWNED' && text.slice(i, i + 3).toUpperCase() === '-BY') { i += 3; word = 'OWNED-BY'; }
        if (keywords.has(word)) kind = 'keyword';
        else if (FUNCS.has(word)) kind = 'function';
        else if (TYPES.has(word) && samb) kind = 'type';
      } else { i++; }
      var chunk = esc(text.slice(start, i));
      html += kind ? '<span class="sql-token-' + kind + '">' + chunk + '</span>' : chunk;
    }
    return html + (text.endsWith('\\n') ? ' ' : '');
  }
  // attach keeps pre in step with textarea: typing, scrolling, and value set from script.
  function attach(textarea, pre, getLanguage) {
    if (!textarea || !pre || !textarea.addEventListener) return function () {};
    var code = (pre.querySelector && pre.querySelector('code')) || pre;
    function render() { code.innerHTML = highlight(textarea.value, getLanguage ? getLanguage() : 'sql'); pre.scrollTop = textarea.scrollTop; pre.scrollLeft = textarea.scrollLeft; }
    textarea.addEventListener('input', render);
    textarea.addEventListener('scroll', function () { pre.scrollTop = textarea.scrollTop; pre.scrollLeft = textarea.scrollLeft; });
    if (typeof HTMLTextAreaElement !== 'undefined' && textarea instanceof HTMLTextAreaElement) {
      var desc = Object.getOwnPropertyDescriptor(HTMLTextAreaElement.prototype, 'value');
      Object.defineProperty(textarea, 'value', { get: function () { return desc.get.call(this); }, set: function (v) { desc.set.call(this, v); render(); }, configurable: true });
    }
    render();
    return render;
  }
  return { highlight: highlight, attach: attach };
})()`;

const esc = s => String(s).replace(/&/g, '&amp;').replace(/"/g, '&quot;').replace(/</g, '&lt;');

// markup returns the editor: a surface holding the highlight layer and the textarea.
function markup(id, { placeholder = '', label = 'Editor', value = '', rows = 4 } = {}) {
  return `<div class="cq-ed"><pre id="${id}Highlight" aria-hidden="true"><code></code></pre><textarea id="${id}" spellcheck="false" wrap="off" rows="${rows}" aria-label="${esc(label)}" placeholder="${esc(placeholder)}">${String(value).replace(/&/g, '&amp;').replace(/</g, '&lt;')}</textarea></div>`;
}

module.exports = { script, markup };
