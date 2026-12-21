# Sambandha — relationship-first engine for cQlite

Things and n-ary relations declared with contracts, stored as facts
with history, queried by following paths. No JOINs, foreign keys,
junction tables or NULL in user code.

```go
db, _ := sambandha.Open("app.sambandha", sambandha.Options{})
db.Exec(`
thing Person { name: text, email: text NATURAL KEY }
thing Drug { name: text NATURAL KEY }
relation Prescription {
  doctor: Person REFERENCED RESTRICT,
  patient: Person REFERENCED RESTRICT,
  drug: Drug REFERENCED RESTRICT,
  dose_mg: decimal > 0, on: date
}`)
db.Exec(`INSERT INTO Prescription {
  doctor: MERGE Person { name: 'Dr. Asha', email: 'asha@hospital.np' },
  patient: MERGE Person { name: 'Sujit', email: 'sujit@x.com' },
  drug: MERGE Drug { name: 'Paracetamol' },
  dose_mg: 500.0, on: DATE '2026-12-20' }`)
rows, _ := db.Query(`SELECT patient.name, dose_mg FROM Prescription
  WHERE doctor.name = 'Dr. Asha' AND drug.name = 'Paracetamol'`)
```

Runnable examples (from the repository root):

| Workflow | Command |
|---|---|
| Complete API tour | `go run ./examples/sambandha_complete` |
| Shop checkout, retries and transaction rollback | `go run ./examples/sambandha_checkout` |
| Support-ticket reassignment, history and reopening | `go run ./examples/sambandha_support` |
| Supplier-lot recalls and shipment traceability | `go run ./examples/sambandha_traceability` |

The three focused workflows use synthetic data, check their results, and need
no external services. See [the examples guide](../examples/README.md#sambandha-relationship-first-workflows)
for scenarios and validation instructions.

CLI: `go run ./cmd/sambandha app.sambandha script.txt`
Architecture: `../SAMBANDHA.md`

Bind values with named parameters in `Exec` and `Query`, without wrappers:

```go
query := `SELECT patient.name, dose_mg FROM Prescription WHERE doctor.email = :email`

// Map keys name the parameters (typed string-keyed maps also work).
rows, err := db.Query(query, map[string]any{"email": "asha@hospital.np"})

// Exported struct fields or explicit tags name the parameters; pointers work too.
filter := struct {
    Email string `db:"email"`
}{Email: "asha@hospital.np"}
rows, err = db.Query(query, filter)

// A slice groups binding sources for ONE execution, not a batch of executions.
args := []any{map[string]any{"email": "asha@hospital.np"}}
rows, err = db.Query(query, args) // args... works too
```

Struct fields use the first nonempty tag name in `db`, `sql`, `json` order
(ignoring comma options). A `-` tag excludes the field. Without a tag, exported
field names and their lowercase forms work, including exported embedded structs.
Map keys and explicit tag names match exactly. Slices/arrays can contain maps,
structs, or named arguments; the first matching binding wins. Values inside a
binding, including slices and maps, remain single values.

Names are reusable within a statement; missing names return an error.
`cqlite.Named` and `sql.Named` remain supported. For positional `?` parameters,
pass a value slice as `db.Query(query, values...)`. For multiple objects, use the explicit batch methods below.


### Binding relationship objects

The schema supplies the target kind, so relationships can be bound directly:

```go
_, err := db.Exec(`INSERT INTO Item {
    order: :order, product: :product, qty: :qty, line_total: :total
}`, map[string]any{
    "order": map[string]string{"number": "ORD-100"},
    "product": map[string]string{"sku": "TEA"},
    "qty": 2,
    "total": sambandha.Decimal("39.90"),
})

// For a role declared products: Product[] REFERENCED RESTRICT:
_, err = db.Exec(`UPDATE Collection SET products = :products WHERE name = :name`,
    map[string]any{
        "name": "Featured",
        "products": []map[string]string{{"sku": "TEA"}, {"sku": "COFFEE"}},
    })
```

Objects may be maps, structs (using the same tags as named parameters), or
pointers. Relationship arrays accept typed slices and arrays. An empty slice
clears the array; nil objects and arrays supplied to a singular role are errors.

`REFERENCED` and `OWNED-BY` objects identify existing targets by all their natural
key fields. Unknown fields, incomplete keys and missing targets are errors;
other known fields do not update the target. A scalar natural-key value also
works when the target has a single-field natural key. For targets without a
natural key, retain the explicit `Product(field = :value)` syntax.

`OWNED` objects create nested targets and `SHARED` objects reuse/create them by
natural key, following the existing lifecycle and strict-mode rules. Nested
relationship objects work recursively. These bindings work in INSERT, UPDATE
and batch operations, with the same rollback and deletion contracts.

### Single objects and arrays for CRUD

Use `Exec`/`Query` with one map or struct. Use `ExecBatch`/`QueryBatch` with a
slice or array of maps or structs; each element supplies all bindings for one
execution. Batch methods do not merge separate records into one binding object.

```go
insert := `INSERT INTO Lot { code: :code,
  supplier: Supplier(code = :supplier), product: Product(sku = :sku), status: :status }`

// The supplier and product must already exist.
_, err := db.Exec(insert, map[string]any{
    "code": "LOT-43", "supplier": "SUP-1", "sku": "TEA", "status": "released",
})

_, err = db.ExecBatch(insert, []map[string]any{
    {"code": "LOT-44", "supplier": "SUP-1", "sku": "TEA", "status": "released"},
    {"code": "LOT-45", "supplier": "SUP-1", "sku": "TEA", "status": "released"},
})

_, err = db.ExecBatch(`UPDATE Lot SET status = :status WHERE code = :code`,
    []map[string]any{
        {"code": "LOT-44", "status": "recalled"},
        {"code": "LOT-45", "status": "recalled"},
    })

filters := []map[string]any{{"code": "LOT-44"}, {"code": "LOT-45"}}
rowSets, err := db.QueryBatch(`SELECT code, status FROM Lot WHERE code = :code`, filters)
_, err = db.ExecBatch(`DELETE FROM Lot WHERE code = :code`, filters)
```

Check each returned error before continuing. `ExecBatch` returns one `*Result`
per record, commits the whole batch once, and rolls back all records if a
statement fails. Errors identify the zero-based record index. It requires no
active transaction and accepts one INSERT, UPDATE or DELETE statement.
`QueryBatch` accepts one SELECT and returns row sets in input order, including
empty sets for unmatched filters. An empty typed slice is a no-op.

Named bindings also work in `DATE :on`, `DATETIME :at`, `KEY :request_key` and
`AS OF :tx`. See the [traceability example](../examples/sambandha_traceability/main.go)
for checked batch inserts and queries, and the other Sambandha examples for
single-object insert, update, delete and history queries.

Implemented: declarations (thing/entity/relation/invariant), contracts
(OWNED/OWNED-BY/SHARED/REFERENCED RESTRICT/CASCADE, NATURAL KEY,
REQUIRED/REQUIRED AUTO/OPTIONAL, unique, checks, enum), nested /
reference / MERGE insert, path insert, idempotency KEY, INSERT..SELECT,
UPDATE (value/role/bulk/shared copy-on-edit/REMOVE), DELETE contract
lifecycle + CASCADE + EXPLAIN dry-run + PURGE, path SELECT (reverse,
multi-hop, DISTINCT, GROUP BY/HAVING aggregates, NOT EXISTS, nested
shape, AS OF, WHY, ORDER BY/LIMIT/OFFSET, bound params), transactions,
hash-chained encrypted fact log, Verify, Compact permutation segments,
ADOPT existing cQlite tables, RELEASE, strict mode.

Storage/execution: delta fact log (only changed facts per transaction,
hash-chained, optional AES-GCM), sorted adjacency/field/unique indexes
with candidate-list intersection for path WHERE, binary delta-encoded
CSR adjacency segment readable via mmap (`SegmentNeighbors`), exact
decimal aggregates (scaled-int fast path, big.Rat fallback), plain-SQL
writes to adopted tables translated through the contract planner via
`ExecSQL` and mirrored to the source, direct bypass refused by
authorizer. Statement failure inside an explicit transaction aborts
the transaction. Remaining limits: no replication/sharding; aggregate
grouping is single-pass in memory; segment files are checkpoint
indexes rebuilt by Compact, log remains durability truth.
