'use strict';
// Inline local styles so every webview works offline and keeps its existing CSP.
const fs = require('fs');
const path = require('path');
const read = name => fs.readFileSync(path.join(__dirname, name + '.css'), 'utf8');
const base = read('base');
const studio = read('studio');
module.exports = {
  base: base + studio,
  workbench: read('workbench') + base + studio,
  tools: read('tools') + base + studio,
  sambandha: read('sambandha') + base + studio
};
