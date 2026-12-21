'use strict';
// Inline local styles so every webview works offline and keeps its existing CSP.
const fs = require('fs');
const path = require('path');
const read = name => fs.readFileSync(path.join(__dirname, name + '.css'), 'utf8');
const base = read('base');
const studio = read('studio');
const editor = read('editor');
module.exports = {
  editor: require('./editor'),
  base: base + studio + editor,
  workbench: read('workbench') + base + studio + editor,
  tools: read('tools') + base + studio + editor,
  sambandha: read('sambandha') + base + studio + editor
};
