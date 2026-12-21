'use strict';
// The rendering library: typed cells, JSON tree, charts, maps, diagrams, exports, and the
// stylesheet and grid HTML that put them in a webview.
const values = require('./values');
const { renderJson } = require('./jsonview');
const chart = require('./chart');
const geo = require('./geo');
const diagram = require('./diagram');
const exporters = require('./export');
const atlas = require('./atlas');

const { escapeHtml, formatCell, inferColumnTypes } = values;

// renderGrid draws a result as a table with typed cells. Cells whose value is JSON or GeoJSON
// carry a data-detail attribute the page script uses to open the tree.
function renderGrid(columns, rows, options = {}) {
  const types = options.types || inferColumnTypes(columns, rows);
  const head = columns.map((c, i) => `<th data-col="${i}" title="${escapeHtml(types[i])}">${escapeHtml(c)}<span class="cq-type">${escapeHtml(types[i])}</span></th>`).join('');
  const body = rows.map(r => '<tr>' + columns.map((_, i) => {
    const cell = formatCell(r[i], { type: types[i] });
    const detail = cell.type === 'json' || cell.type === 'geojson' || cell.clipped ? ` data-detail="${escapeHtml(cell.text)}"` : '';
    return `<td class="cq-${cell.type}" style="text-align:${cell.align}"${detail}>${cell.html}</td>`;
  }).join('') + '</tr>').join('');
  return `<table class="cq-grid"><thead><tr>${head}</tr></thead><tbody>${body}</tbody></table>`;
}

const STYLES = `
.cq-grid{border-collapse:collapse;font-family:var(--vscode-editor-font-family,monospace);font-size:12px;width:max-content;min-width:100%}
.cq-grid th{position:sticky;top:0;background:var(--vscode-editorWidget-background);text-align:left;padding:4px 8px;border-bottom:1px solid var(--vscode-panel-border);white-space:nowrap}
.cq-grid td{padding:3px 8px;border-bottom:1px solid var(--vscode-panel-border);max-width:420px;overflow:hidden;text-overflow:ellipsis;white-space:nowrap;vertical-align:middle}
.cq-grid tr:hover td{background:var(--vscode-list-hoverBackground)}
.cq-type{margin-left:6px;font-size:10px;font-weight:400;color:var(--vscode-descriptionForeground)}
.cq-null{color:var(--vscode-descriptionForeground);font-style:italic}
.cq-num,.cq-date{font-variant-numeric:tabular-nums}
.cq-true{color:var(--vscode-testing-iconPassed,#73c991)}.cq-false{color:var(--vscode-testing-iconFailed,#f14c4c)}
.cq-uuid,.cq-blob,.cq-vec{color:var(--vscode-descriptionForeground)}
.cq-json{color:var(--vscode-textPreformat-foreground)}
.cq-swatch{display:inline-block;width:12px;height:12px;border-radius:2px;margin-right:6px;vertical-align:-2px;border:1px solid var(--vscode-panel-border)}
.cq-thumb{max-height:28px;border-radius:3px;vertical-align:middle}
.cq-spark{vertical-align:middle;color:var(--vscode-charts-blue,#3794ff)}
td[data-detail]{cursor:pointer}
.cq-empty{padding:16px;color:var(--vscode-descriptionForeground)}
.cq-jsonview{font-family:var(--vscode-editor-font-family,monospace);font-size:12px;line-height:1.55}
.cq-j-kids{margin-left:16px;border-left:1px solid var(--vscode-panel-border);padding-left:8px}
.cq-j-node>summary{cursor:pointer}.cq-j-row{padding-left:14px}
.cq-j-key{color:var(--vscode-symbolIcon-propertyForeground,#9cdcfe)}.cq-j-str{color:var(--vscode-debugTokenExpression-string,#ce9178)}
.cq-j-num{color:var(--vscode-debugTokenExpression-number,#b5cea8)}.cq-j-bool,.cq-j-null{color:var(--vscode-debugTokenExpression-boolean,#569cd6)}
.cq-j-sum{color:var(--vscode-descriptionForeground)}
.cq-legend{display:flex;gap:14px;flex-wrap:wrap;padding:6px 0;font-size:11px;color:var(--vscode-descriptionForeground)}
.cq-impact{border-left:3px solid var(--vscode-panel-border);padding:4px 8px;margin:6px 0;font-size:12px}.cq-impact.ok{border-color:#59a14f}.cq-impact.no{border-color:#edc948}.cq-hint{color:var(--vscode-descriptionForeground)}
.cq-anode{cursor:pointer}.cq-anode:hover rect,.cq-anode:focus rect{fill-opacity:.4}
.cq-key i{display:inline-block;width:10px;height:10px;border-radius:2px;margin-right:4px}
`;

module.exports = { ...values, renderJson, ...chart, ...geo, ...diagram, ...atlas, ...exporters, renderGrid, STYLES };
