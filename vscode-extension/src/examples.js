'use strict';
// The bundled examples: SQL scripts that show data rendering, and Sambandha files that show
// the model, queries, erasure and adopting SQL tables. Each runs against its own database,
// recreated from scratch every time so that a script can be run again from the top.
const fs = require('fs');
const path = require('path');

const EXAMPLES = [
  { id: 'render', label: 'Data rendering showcase (SQL)', detail: 'Typed cells, maps, charts, JSON trees, vectors', file: 'sql/render_showcase.sql', database: 'render_showcase.cq', setup: 'sql/render_showcase.sql' },
  { id: 'shop', label: 'Shop model (Sambandha)', detail: 'Things, relations, path queries, GROUP BY, CTE, UNION', file: 'sambandha/shop.sambandha', database: 'shop_model.cq' },
  { id: 'privacy', label: 'Right to erasure (Sambandha)', detail: 'EXPLAIN PURGE, PURGE, redacted log', file: 'sambandha/privacy.sambandha', database: 'privacy.cq' },
  { id: 'legacy', label: 'Adopt SQL tables (Sambandha)', detail: 'ADOPT TABLE over an existing SQL shop', file: 'sambandha/legacy.sambandha', database: 'legacy_shop.cq', setup: 'sql/legacy_shop.sql' },
];

const isSambandhaFile = file => file.endsWith('.sambandha');

// prepare recreates the example's database (running its setup script) under dir, and
// returns {database, file}. bridge is the extension's bridge function.
async function prepare(example, { root, dir, bridge }) {
  const database = path.join(dir, example.database);
  for (const p of [database, `${database}.sbd`]) await fs.promises.rm(p, { recursive: true, force: true });
  await fs.promises.mkdir(dir, { recursive: true });
  if (example.setup) {
    const script = await fs.promises.readFile(path.join(root, 'examples', example.setup), 'utf8');
    await bridge(['-sql', script, 'executeBatch'], { db: database });
  } else {
    await bridge(['-sql', 'SELECT 1', 'execute'], { db: database }); // creates the file
  }
  return { database, file: path.join(root, 'examples', example.file) };
}

module.exports = { EXAMPLES, prepare, isSambandhaFile };
