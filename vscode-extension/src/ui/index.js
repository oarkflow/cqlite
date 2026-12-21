'use strict';
// Inline local styles so every webview works offline and keeps its existing CSP.
const fs = require('fs');
const path = require('path');
const read = name => fs.readFileSync(path.join(__dirname, name + '.css'), 'utf8');
const base = read('base');
module.exports = {
  base,
  workbench: read('workbench') + base,
  tools: read('tools') + base,
  sambandha: read('sambandha') + base
};
