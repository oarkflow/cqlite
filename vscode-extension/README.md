# cQlite Tools

VS Code extension for `github.com/oarkflow/cqlite` databases.

## Features

- Open `.cq` files directly into a table-first workbench with an editable **Editor** view, an inline SQL editor above the data grid, and a persistent, searchable Tables and Views sidebar.
- Browse object structure, columns, primary keys, nullability, indexes, foreign keys, and triggers.
- Browse, filter, sort, and page through table data. Cell edits save when you leave the cell; press Enter to finish an edit or Escape to restore its previous value. Add and delete rows, then use **Save changes** to commit those staged operations.
- Right-click a cell or press `Shift+F10` to set SQL `NULL`, restore that column’s declared default, or enter a SQL expression such as `now()`. SQL `NULL` cells are labeled and styled distinctly from empty text.
- Run one or more SQL statements in the workbench’s syntax-highlighted inline editor with **Run** or `Ctrl/Cmd+Enter`; Tab indents by two spaces. Result tabs and CSV, JSON, and SQL exports appear above the editable table grid. Native SQL documents also have a Run action in the editor title bar; running them opens the `.cq` workbench if needed, then shows results there instead of opening a separate results tab.
- Export query results and table data as CSV, JSON, or SQL. Review, search, rerun, and export query history.
- Add, rename, and drop columns; create tables and views; and create or drop multi-column and unique indexes from Manage. Review generated SQL before applying it, or enter schema SQL directly.
- **Database Tools** panel (toolbar gear in the workbench, the Explorer toolbar, or `cQlite: Database Tools`):
  - **Overview** — version, size, WAL, transactions, encryption status, and per-table row-count bars.
  - **Health & maintenance** — integrity check with a health badge, `ANALYZE`, `VACUUM`, and WAL checkpoint.
  - **Backup & restore** — SHA-256-verified backups; restore always goes to a new location and offers to open it.
  - **Import & export** — SQL dumps, SQL file import, and migration of a real SQLite 3 file.
  - **Vector search** and **Geo search** — nearest-neighbour queries (HNSW / R-tree) with a results grid; selectors are filled from the schema. Geo search handles places that are single lat/lon points *or* any GeoJSON shape (polygon districts, parks, routes): nearest places, places within a radius, or places containing a point, with the distance 0 when the point is inside a shape.
  - The same actions are available from the Command Palette: `Back Up Database`, `Restore Backup`, `Check Integrity`, `Export SQL Dump`, `Import SQL File`, `Import SQLite File`.
- **Encrypted databases** — opening one prompts for its passphrase. It is passed to the bridge through the environment (never the command line) and remembered in VS Code's secret storage; a rejected passphrase prompts again.
- Open the bundled example database from the Command Palette or the cQlite Explorer toolbar.

## Included Example Database

Open the bundled [`complex_embedded.cq`](examples/complex_embedded.cq) directly in VS Code, or run `cQlite: Open Example Database` from the Command Palette or cQlite Explorer toolbar. The command uses the repository example when it is available and otherwise copies the bundled file into writable extension storage before opening it. It includes accounts, orders, settings tables, an index, an `active_orders` view, and seeded rows for browsing and query examples.

Regenerate the committed example from its source with:

```sh
go run ./examples/complex_queries
```

## Run From This Repository

Install or refresh the extension copy:

```sh
make install-and-reload
```

Or validate it without installing:

```sh
make test-extension
```

Build a platform-specific VSIX containing the current bridge and bundled example:

```sh
make package-extension
```

The VSIX is written to `vscode-extension/` and can be installed with VS Code’s **Install from VSIX…** command.

1. Open this repository in VS Code.
2. Open `vscode-extension/` as the extension development folder, or use an Extension Development Host with this folder.
3. Keep the default settings:
   - `cQlite.bridgeCommand`: `go`
   - `cQlite.bridgeArgs`: `["run", "./cmd/cqlite-vscode-bridge"]`
4. Run `cQlite: Open Example Database`, or use `cQlite: Open Database` and choose a `.cq` file, for example:
   - `examples/complex_queries/data/complex_embedded.cq`
   - `examples/complex_queries/data/complex_driver.cq`

The bridge runs from the workspace root and uses the Go engine directly, so it supports this project’s packed single-file `.cq` format.

Opening a `*.cq` file in VS Code automatically uses the cQlite custom editor, sets it as the active database, loads schema into the explorer, and shows a toolbar-driven table/view preview.

## Commands

- `cQlite: Open Database`
- `cQlite: Refresh`
- `cQlite: New Query`
- `cQlite: Run Query`
- `Show Table Data`

## Sambandha, remote servers and data rendering

- **Sambandha files** (`.sambandha`): syntax highlighting, snippets, and `cQlite: Run Sambandha Statement` (Cmd/Ctrl+Enter). Statements are separated by `;` or a blank line. A local database keeps its model in `<db>.sbd`; ADOPT TABLE reaches the database's SQL tables.
- **Model diagram**: `cQlite: Show Sambandha Model Diagram` draws things, relations and links, labelled OWNED / OWNED-BY / SHARED / REFERENCED. `cQlite: Verify Sambandha Log` checks the hash chain.
- **Remote servers**: `cQlite: Connect to Remote cqlited` accepts `tcp://`, `tcps://`, `http://` or `https://`. The token is stored in VS Code secret storage and passed to the bridge through `CQLITE_TOKEN`. Backup, restore and other file tools are local-only. Remote edits are applied one statement at a time, not in a transaction.
- **Results**: a Sambandha result opens as Grid (typed cells: dates, UUIDs, URLs, colours, images, vectors, JSON), Chart (bar, line, pie, scatter), Map (GeoJSON, WKT or lat/lon) and a JSON tree, with export to CSV, TSV, JSON, Markdown or INSERT statements.

## Examples

`cQlite: Open Example (SQL, Sambandha, rendering)` creates a fresh database and opens a bundled file:

| Example | File | Shows |
| --- | --- | --- |
| Data rendering showcase | `examples/sql/render_showcase.sql` | typed cells, map pins, bar and line charts, JSON and GeoJSON trees, vector sparklines |
| Shop model | `examples/sambandha/shop.sambandha` | things and relations, path queries, GROUP BY, CTE, UNION |
| Right to erasure | `examples/sambandha/privacy.sambandha` | EXPLAIN PURGE, PURGE, verified log |
| Adopt SQL tables | `examples/sambandha/legacy.sambandha` | ADOPT TABLE over an existing SQL shop (`examples/sql/legacy_shop.sql`) |

Each example's database is recreated every time you open it, so a file can be run again from the top.

## The relationship atlas

`cQlite: Open Relationship Atlas` (or click any kind under **Sambandha** in the explorer) shows what a table browser cannot: one record in the middle, everything it is connected to around it, drawn by lifecycle (OWNED, OWNED-BY, SHARED, REFERENCED).

- **Walk the graph.** Click a neighbour to move there; the trail above lets you step back. No joins, no ids typed.
- **Travel in time.** Drag the slider (or press play) to see the same neighbourhood at an earlier transaction. Values that have changed since are marked against their current value, and records that did not exist yet say so.
- **Blast radius.** Switch it on to see what removing the record would remove (owned children, records it owns) and what would block it (records that reference it). Below the graph the engine's own `EXPLAIN DELETE` and `EXPLAIN PURGE` answers are shown, including the reason when a delete is refused.
- **Query it.** `Query…` opens the record in the Sambandha panel with a ready-made statement.

The query language has no `SELECT *`; the extension names the fields for you.
