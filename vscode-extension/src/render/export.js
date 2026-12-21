'use strict';
// Text formats for results: CSV, TSV, Markdown, JSON (objects), and INSERT statements.
const { plain } = require('./values');

function csvCell(v, sep) {
  const s = v === null || v === undefined ? '' : typeof v === 'object' ? JSON.stringify(v) : String(v);
  return /[",\r\n]/.test(s) || s.includes(sep) || /^\s|\s$/.test(s) ? '"' + s.replace(/"/g, '""') + '"' : s;
}
function delimited(columns, rows, sep) {
  const lines = [columns.map(c => csvCell(c, sep)).join(sep)];
  for (const r of rows) lines.push(columns.map((_, i) => csvCell(r[i], sep)).join(sep));
  return lines.join('\n') + '\n';
}
const toCSV = (columns, rows) => delimited(columns, rows, ',');
const toTSV = (columns, rows) => delimited(columns, rows, '\t').replace(/\r/g, '');

function toMarkdown(columns, rows) {
  const cell = v => plain(v).replace(/\|/g, '\\|').replace(/\r?\n/g, '<br>');
  const head = '| ' + columns.map(cell).join(' | ') + ' |';
  const rule = '| ' + columns.map(() => '---').join(' | ') + ' |';
  return [head, rule, ...rows.map(r => '| ' + columns.map((_, i) => cell(r[i])).join(' | ') + ' |')].join('\n') + '\n';
}

function toObjects(columns, rows) {
  return rows.map(r => Object.fromEntries(columns.map((c, i) => [c, r[i] === undefined ? null : r[i]])));
}
const toJSON = (columns, rows) => JSON.stringify(toObjects(columns, rows), null, 2) + '\n';

function sqlLiteral(v) {
  if (v === null || v === undefined) return 'NULL';
  if (typeof v === 'number' || typeof v === 'bigint') return String(v);
  if (typeof v === 'boolean') return v ? '1' : '0';
  const s = typeof v === 'object' ? JSON.stringify(v) : String(v);
  return "'" + s.replace(/'/g, "''") + "'";
}
function quoteIdent(name) { return '"' + String(name).replace(/"/g, '""') + '"'; }
function toInsertSQL(columns, rows, table = 'table_name') {
  const cols = columns.map(quoteIdent).join(', ');
  return rows.map(r => `INSERT INTO ${quoteIdent(table)} (${cols}) VALUES (${columns.map((_, i) => sqlLiteral(r[i])).join(', ')});`).join('\n') + (rows.length ? '\n' : '');
}

const FORMATS = {
  csv: { label: 'CSV', ext: 'csv', mime: 'text/csv', build: toCSV },
  tsv: { label: 'TSV', ext: 'tsv', mime: 'text/tab-separated-values', build: toTSV },
  json: { label: 'JSON', ext: 'json', mime: 'application/json', build: toJSON },
  markdown: { label: 'Markdown', ext: 'md', mime: 'text/markdown', build: toMarkdown },
  sql: { label: 'SQL INSERTs', ext: 'sql', mime: 'application/sql', build: toInsertSQL },
};

module.exports = { toCSV, toTSV, toMarkdown, toJSON, toObjects, toInsertSQL, sqlLiteral, FORMATS };
