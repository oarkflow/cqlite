# Sambandha — Complete Architecture

**A relationship-first database: relationships are declared with a
contract, stored as facts, and queried by following paths. No JOINs,
no foreign keys, no junction tables, no NULL in user code.**

- Date: 2026-12-21 · Status: design, nothing built or benchmarked yet
- Merges: Sambandha hyperedge fabric (storage/execution) +
  Relationship Contracts (lifecycle semantics/surface)
- Target: embedded, single-file, zero-dependency Go engine beside
  cQlite; Phase A prototype on cQlite tables first (section 17)

---

## 1. The problem

Every DBMS encodes the relationship instead of storing it:

- Relational: a prescription (doctor, patient, drug, hospital, dose,
  date) becomes a row with 4 foreign keys; every query JOINs 4 tables
  to reconstruct what was split. A many-to-many becomes a junction
  table. Ownership (this address is mine vs shared) is not recorded,
  so delete/update rules live in application code.
- Property graph: binary edges only; a 5-party fact becomes an
  artificial node plus 5 edges.
- Document: copies embedded; update one, others go stale.
- Triple/EAV store: one fact shredded into many records.

Costs: write burden (insert parent, read ID, insert child, repeat),
lost meaning (owned vs shared indistinguishable), join cost
(intermediates explode on many-to-many/cyclic queries), NULL
conflating absent/unknown/inapplicable, UPDATE destroying history.

## 2. Core idea in one page

Three user concepts: **thing**, **relation**, **follow the path**.

1. Declare things and relations once, with a **contract** per role:
   lifecycle (OWNED / SHARED / REFERENCED), identity (natural key),
   obligation (OPTIONAL / REQUIRED / REQUIRED AUTO), derivation.
2. Write nested objects in the shape they exist. The engine resolves
   existing things by natural key, creates missing ones, links,
   provisions REQUIRED AUTO, checks every rule — one transaction.
3. Query with SQL-shaped text (`SELECT/FROM/WHERE/GROUP BY/ORDER
   BY/LIMIT`) where relationships are dot paths, in either direction.
   No JOIN keyword exists.
4. Underneath, the only stored truth is **typed immutable n-ary
   facts** (hyperedges): one record per relationship instance, with
   roles, exact typed values, valid time, transaction time,
   provenance. Update = retract + assert; delete = retract; history
   and "why" are structural. Absence is absence — there is no NULL.
5. Execution is adjacency-list intersection with factorized
   intermediates (worst-case-optimal), never flat join materialization.

```sql
thing Person   { name: text, email: text NATURAL KEY }
thing Drug     { name: text NATURAL KEY }
thing Hospital { name: text NATURAL KEY }

relation Prescription {
  doctor:   Person   REFERENCED RESTRICT
  patient:  Person   REFERENCED RESTRICT
  drug:     Drug     REFERENCED RESTRICT
  hospital: Hospital REFERENCED
  dose_mg:  decimal > 0
  on:       date
  unique (doctor, patient, drug, on)
}

INSERT INTO Prescription {
  doctor:   MERGE Person   { name: 'Dr. Asha', email: 'asha@hospital.np' },
  patient:  MERGE Person   { name: 'Sujit' },
  drug:     MERGE Drug     { name: 'Paracetamol' },
  hospital: MERGE Hospital { name: 'City Hospital' },
  dose_mg: 500.0, on: DATE '2026-12-20'
};

SELECT patient.name, dose_mg
FROM Prescription
WHERE doctor.name = 'Dr. Asha' AND drug.name = 'Paracetamol';
-- [ { patient: "Sujit", dose_mg: 500.0 } ]
```

## 3. Declaration language

### 3.1 Things

```sql
thing Customer {
  email: text NATURAL KEY,          -- identity without IDs
  name:  text,
  phone: text OPTIONAL,
  wallet: Wallet OWNED REQUIRED AUTO,   -- provisioned on creation
  addresses: Address[] SHARED           -- shared, refcounted
}
thing Product { sku: text NATURAL KEY, title: text, price: decimal }
thing Address { street: text, zip: text, city: text
                NATURAL KEY (street, zip) }
thing Wallet  { balance: decimal DEFAULT 0 }
```

- Field types: text, int, decimal (exact, never float), bool, date,
  time, datetime with timezone, uuid, json, vector(n), geo point,
  enum, bytes — validated/canonicalized on every write path
  (reusing cQlite v2.2 extended-type rules).
- `NATURAL KEY` optional; without it, identity is the internal OID
  and references use a unique field or a returned handle.
- A thing may hold link fields (`wallet`, `addresses`) — these are
  relations under the hood, declared inline for convenience.

### 3.2 Relations (n-ary, first-class)

```sql
relation Order {
  customer: Customer OWNED-BY,        -- order dies with customer
  placed_on: date,
  status: enum('placed','paid','shipped','cancelled')
}
relation Item {
  order:   Order   OWNED-BY,
  product: Product REFERENCED RESTRICT,  -- cannot delete used product
  qty: int > 0,
  price_at_order: decimal
}
relation Approval {
  approves: Prescription REFERENCED,  -- a relation as participant
  by: Person REFERENCED,
  hospital: Hospital REFERENCED
}
invariant: Approval.hospital = Approval.approves.hospital;
```

- Roles are named and typed; cardinality per role (`[1]`, `[0..1]`,
  `[1..n]`), value checks, `unique (...)` over role combinations.
- Declaring `Prescription.doctor: Person` auto-creates the reverse
  path `person.prescriptions_as_doctor` (renameable). Both directions
  are indexed; neither is "the" direction.
- Invariants are path equations / pattern rules checked at commit;
  violation returns witness facts in user terms.

### 3.3 The contract (per role)

| Part | Question | Values |
|---|---|---|
| Lifecycle | What happens on change/delete? | OWNED / OWNED-BY, SHARED, REFERENCED (+ RESTRICT / CASCADE) |
| Identity | How found without an ID? | NATURAL KEY, unique field, handle |
| Obligation | Must it exist? | OPTIONAL, REQUIRED, REQUIRED AUTO (provisioned) |
| Derivation | Stored or computed? | stored, derived from field, maintained from query |

Rules the contract drives:
- OWNED: child stored with parent, deleted with parent, edited in place.
- SHARED: stored once, reference-counted; editing through one owner
  copies (copy-on-edit) and relinks; deleting an owner dereferences;
  removed at refcount zero. The fork is recorded in history.
- REFERENCED: independent thing; RESTRICT refuses delete while
  referenced (listing referrers), CASCADE deletes referrers.
- REQUIRED AUTO: created automatically with the parent (wallet).
- Engine never guesses: exact natural-key match automatic; fuzzy,
  ambiguous or destructive actions refused or previewed (EXPLAIN).

### 3.4 Schema evolution

Schema is versioned data. Adding a thing/relation/optional field is
online. Changing a contract (OWNED -> SHARED), tightening obligation,
or renaming a natural key generates a migration plan, shown before
running, applied atomically or in resumable steps. Existing
SQLite/cQlite databases import: tables -> things, FKs -> REFERENCED
roles, junction tables -> n-ary relations; contract proposals from
containment analysis are suggestions, never auto-applied.

## 4. Identity

- Internal OID: kind + dense ID + generation. Generation increments
  on delete/reuse; stale links are detected, never silently followed.
- Users never write OIDs. They reference by natural key
  (`Person(email = 'asha@hospital.np')`), by unique field, by MERGE,
  or by handle returned from INSERT ... RETURNING.
- Natural-key rename is a defined operation: key changes, OID and all
  links stay valid, history records old and new key.
- Exact matching only. Similar-but-not-equal keys produce a
  suggestion requiring approval; never a silent merge.

## 5. Writing (DML)

### 5.1 Insert

```sql
-- a thing
INSERT INTO Person { name: 'Dr. Asha', email: 'asha@hospital.np' };
INSERT INTO Person { name: 'Sujit' }, { name: 'Mina' };

-- a whole aggregate in one statement (shop example)
INSERT INTO Customer {
  email: 'ada@x.com', name: 'Ada',
  addresses: [{ street: '1 Main', zip: '10001', city: 'NYC' }],
  orders: [{ placed_on: DATE '2026-12-21', status: 'placed',
             items: [{ product: Product(sku = 'SKU-9'), qty: 2,
                       price_at_order: 499.00 }] }]
};
-- engine: creates customer, finds-or-creates shared address (refcount++),
-- creates order+item owned under customer, resolves SKU-9 (RESTRICT:
-- unknown SKU fails whole statement), provisions wallet. One transaction.
```

Three ways to name a participant:
- `Person { ... }` create new, nested, atomic.
- `Person(email = '...')` link existing; error if none or many.
- `MERGE Person { ... }` find-or-create by natural key (upsert).

```sql
-- add related data later, naming the parent by natural key
INSERT INTO Customer(email = 'ada@x.com').orders {
  placed_on: DATE '2026-12-22', status: 'placed',
  items: [{ product: Product(sku = 'SKU-9'), qty: 1, price_at_order: 499.00 }]
};

-- insert from query; returning path fields
INSERT INTO ArchivePrescription
SELECT doctor, patient, drug, hospital, dose_mg, on
FROM Prescription WHERE on < DATE '2020-01-01';

INSERT INTO Prescription { ... } RETURNING patient.name, dose_mg;
```

Idempotency: `INSERT ... KEY 'req-123'` — a retry after timeout
returns the original result instead of duplicating.

### 5.2 Update

```sql
UPDATE Person SET name = 'Dr. Asha Sharma'
WHERE email = 'asha@hospital.np';

UPDATE Prescription SET dose_mg = 250.0
WHERE doctor.name = 'Dr. Asha' AND patient.name = 'Sujit';

-- reassign who participates
UPDATE Prescription SET doctor = Person(email = 'bibek@hospital.np')
WHERE patient.name = 'Sujit' AND on = DATE '2026-12-20';

-- bulk, conditional, returning
UPDATE Prescription SET dose_mg = dose_mg * 0.5
WHERE drug.name = 'Paracetamol' AND dose_mg > 1000
RETURNING patient.name, dose_mg;

-- shared copy-on-edit: Ada gets a new address row, others keep old
UPDATE Customer SET addresses.city = 'Brooklyn'
WHERE email = 'ada@x.com';

-- optional link add/remove (absence, never NULL)
UPDATE Prescription SET approval = Approval {
  by: Person(email = 'asha@hospital.np'),
  hospital: Hospital(name = 'City Hospital')
} WHERE patient.name = 'Sujit';
UPDATE Prescription REMOVE approval WHERE patient.name = 'Sujit';
```

Every update is retract-old-fact + assert-new-fact in one transaction.
Constraints/invariants checked on the new state; violation aborts the
statement naming the offending facts. `AS OF` still sees old values.

### 5.3 Delete

```sql
DELETE FROM Prescription WHERE on < DATE '2020-01-01';
-- participants survive; only the relationship fact is retracted

DELETE FROM Customer WHERE email = 'ada@x.com';
-- OWNED orders/items/wallet deleted; SHARED addresses dereferenced
-- (removed only at refcount zero); REFERENCED products untouched

DELETE FROM Person WHERE name = 'Dr. Asha';
-- ERROR: doctor in 142 Prescription(s), approver in 17 Approval(s).
--        Delete those first, or DELETE CASCADE.
DELETE CASCADE FROM Person WHERE name = 'Dr. Asha';

EXPLAIN DELETE FROM Customer WHERE email = 'ada@x.com';
-- plan: 1 customer, 3 orders, 7 items, 1 wallet deleted;
--       2 addresses dereferenced (1 removed); 0 products touched
```

Delete is retraction: current queries stop seeing it, `AS OF` before
still does, provenance records it. `PURGE` is the separate explicit
physical-erasure operation (segment rewrite, history destroyed on
purpose) for privacy law; never the default.

### 5.4 Transactions

`BEGIN / COMMIT / ROLLBACK`; a single statement is already atomic
including nested creation and all contract effects (provisioning,
refcounts, derived deltas). No partial state is ever visible.
Optimistic concurrency: generation check fails a write whose parent
was concurrently deleted/changed; caller retries.

## 6. Querying

SQL-shaped, path-based. `FROM` names one thing or relation. Dot paths
in SELECT/WHERE/GROUP BY/ORDER BY cross relations in either
direction. Invalid path = parse-time error naming valid roles.
Parameters bound with `?`, never interpolated.

```sql
-- basic: filter inside one fact
SELECT patient.name, dose_mg FROM Prescription
WHERE doctor.name = 'Dr. Asha' AND drug.name = 'Paracetamol';

-- reverse direction
SELECT prescriptions_as_doctor.patient.name,
       prescriptions_as_doctor.dose_mg
FROM Person
WHERE name = 'Dr. Asha'
  AND prescriptions_as_doctor.drug.name = 'Paracetamol';

-- multi-hop: other drugs taken by Dr. Asha's patients
SELECT DISTINCT prescriptions_as_doctor.patient
                .prescriptions_as_patient.drug.name
FROM Person WHERE name = 'Dr. Asha';

-- shop: titles bought by NYC customers
SELECT name, orders.items.product.title, orders.items.qty
FROM Customer WHERE addresses.city = 'NYC';

-- aggregation over factorized paths (no flattened joined rows)
SELECT doctor.name, SUM(dose_mg), COUNT(*) FROM Prescription
GROUP BY doctor.name ORDER BY SUM(dose_mg) DESC LIMIT 10;

SELECT customer.email, SUM(orders.items.qty * orders.items.price_at_order)
FROM Customer GROUP BY customer.email
HAVING SUM(orders.items.qty) > 5;

-- absence: no LEFT JOIN, no IS NULL
SELECT patient.name, drug.name FROM Prescription
WHERE NOT EXISTS approval;

SELECT name FROM Customer WHERE NOT EXISTS orders;

-- nested shape result
SELECT name,
       prescriptions_as_patient { drug.name, dose_mg, on, doctor.name }
FROM Person WHERE name = 'Sujit';
-- { "name": "Sujit", "prescriptions_as_patient": [
--   { "drug": "Paracetamol", "dose_mg": 500.0,
--     "on": "2026-12-20", "doctor": "Dr. Asha" } ] }

-- history / provenance
SELECT patient.name, dose_mg FROM Prescription AS OF '2026-12-20'
WHERE doctor.name = 'Dr. Asha';
SELECT WHY dose_mg FROM Prescription WHERE patient.name = 'Sujit';
-- fact chain: asserted 500 by api-key-7 tx1042, corrected to 250
-- by dr.asha tx1043, provenance correction-of
```

Familiar clauses keep familiar meaning: DISTINCT, GROUP BY, HAVING,
ORDER BY (several keys, each ASC or DESC; an aggregate in the select list
may be named), LIMIT, OFFSET, AND/OR/NOT, IN, NOT IN, BETWEEN, LIKE.
`IN` takes a list, a bound slice (`IN (:ids)` or `IN :ids`) or a subquery.
A select alias on a grouped path names its result key
(`SELECT product.name AS product ... GROUP BY product.name`).

### 6.1 Computed and constant columns

`SELECT name, salary * 12 AS annual, 'staff' AS kind FROM Employee` —
`+ - * /` over a single-valued path or literal on each side, exact (rational)
arithmetic, never a float; the column must be named with `AS`. Not combined
with aggregates: compute inside a CTE first.

### 6.2 Set operations

`SELECT ... UNION [ALL] | INTERSECT | EXCEPT SELECT ...` — columns match by
position and take the first select's names; plain `UNION` removes duplicates
(numbers compare as numbers: 1, 1.0 and "1" are one value). `ORDER BY` and
`LIMIT` belong to the select they follow; to order a whole union, put it in a
CTE: `WITH u AS (a UNION b) SELECT ... FROM u ORDER BY ...`.

### 6.3 Subqueries

`WHERE path [NOT] IN (SELECT col FROM ...)` and `WHERE path > (SELECT AVG(x)
FROM ...)` (a scalar subquery: one column, at most one row). Subqueries are
uncorrelated: evaluated once per statement, and may read CTEs. `?` and `:name`
inside bind in the order written.

### 6.4 WITH (common table expressions)

```sql
WITH revenue AS (
  SELECT store.code AS code, SUM(amount) AS total FROM Sale GROUP BY store.code),
     busy AS (SELECT code FROM revenue WHERE total > :min)
SELECT code FROM Store WHERE code IN (SELECT code FROM busy);
```

Each CTE is evaluated once into a private one-kind state, so everything that
works on a thing works on it (paths, WHERE, GROUP BY, HAVING, ORDER BY, LIMIT,
aggregates). Later CTEs and the main query may read earlier ones.
`WITH name(a, b) AS (...)` renames the columns. A CTE holds values, not links:
it relates to the rest of the database by value, through `IN (SELECT ...)`.

### 6.5 WITH RECURSIVE

```sql
WITH RECURSIVE team AS (
  SELECT name, 0 AS depth FROM Employee WHERE name = :root
  UNION
  SELECT name, :round AS depth FROM Employee WHERE boss.name IN (SELECT name FROM team))
SELECT name, depth FROM team ORDER BY depth, name;
```

`base UNION [ALL] step`: the step reads the CTE (usually through `IN (SELECT ...
FROM team)`) and sees only the rows the previous round added. `:round` is 1 in
the first step, 2 in the next, so a depth can be carried. `UNION` drops rows
already seen, which ends a cycle; `UNION ALL` runs until a round adds nothing.
Both are bounded (10,000 rounds, 1,000,000 rows) and fail with an error instead
of running away. Walk up a hierarchy by selecting `boss.name AS name`.

### 6.6 Exactness and limits

`SUM`, `MIN`, `MAX`, `COUNT`, computed `+ - *` and every stored decimal are exact. A
quotient or an average whose decimal expansion repeats (1175/3) has no exact decimal form:
`AVG` and `/` return it rounded to 20 places (391.66666666666666666667), the same as
PostgreSQL's `numeric`. When the exact value matters, keep `SUM` and `COUNT` and divide
last. A trailing `ORDER BY` / `LIMIT` / `OFFSET` after `UNION` / `INTERSECT` / `EXCEPT`
orders and limits the whole result, and may name only the result's columns.

### 6.7 Binding values

Anywhere a value goes, bind it: `:name` from a struct (fields by `db`, `sql` or
`json` tag, or name; embedded structs too), a pointer to one, any string-keyed
map, `cqlite.Named` / `sql.Named`, or a slice of those; `?` from scalars in
order. A link binds by the natural key of what it points at (`dept: :dept` with
`"ENG"`). `ExecBatch` / `QueryBatch` take a slice or array of records, or one
record; a record is any of the above, a scalar (binds the single `?`), or a
positional list (`[][]any{{"a", 1}, {"b", 2}}`).

Familiar clauses (continued). Derived
relations (e.g. `bought` = customer-product pairs from orders) are
declared once and maintained incrementally; querying them is a path
like any other. Ambiguous path (two routes between same things) is
refused until a role name disambiguates (`billing_address` vs
`shipping_address`).

## 7. Constraints, accuracy, integrity

- Types exact: decimal arithmetic exact, dates/times validated,
  vector dimension checked, enum membership, geo/UUID/IP canonical.
- Cardinality, unique-over-roles, value checks, invariants (path
  equations) enforced at commit; witnesses returned in user terms:
  "Approval hospital 'City' must equal prescription hospital 'General'".
- No NULL: absent vs unknown vs inapplicable vs redacted are distinct
  states, only when explicitly declared; default is simple absence.
- Atomicity: contract effects commit or fail with the statement.
- Stale-reference detection via OID generation.
- Derived state (refcounts, indexes, maintained views) is rebuildable
  from facts; `VERIFY` recomputes and reports/repairs drift.
- Provenance: every automatic action logged with the contract rule
  that caused it; every result traceable to its facts.
- Strict mode: disables auto-creation/cascade/copy-on-edit; every
  effect must be explicit. Dry-run/EXPLAIN for any statement.

## 8. Storage architecture

Two phases, same language (section 17). Phase A stores on cQlite
tables with owned-child prefix clustering. Phase B is the fabric:

### 8.1 Fact log (durability truth)

Append-only, CRC-framed, hash-chained; one record per transaction:

```
tx 1042 | prev_hash 9f3c… | facts:
  +881 Prescription {doctor:17, patient:42, drug:9, hospital:3,
                     dose_mg:->v551, on:->v552}
       valid[2026-12-20,∞) src:api-key-7
  +882 Approval {approves:881, by:17, hospital:3} valid[2026-12-20,∞)
tx 1043 | prev_hash a41b… | -881 (retract)  +903 Prescription
       {doctor:17, patient:42, drug:9, hospital:3,
        dose_mg:->v560, on:->v552} correction-of:881
```

Crash recovery = replay to last valid hash link; a transaction is
fully present or fully absent. Backup/PITR = log copy + replay to tx.

### 8.2 Value store

Content-addressed, deduplicated: `v551 = decimal 500.0`,
`v552 = date 2026-12-20`, `"Dr. Asha"` stored once by hash; facts
carry small integer references. A million 500 mg prescriptions store
the decimal once. Dictionary encoding for repeated text.

### 8.3 Permutation segments (query indexes)

Immutable sorted runs, delta/varint encoded, memory-mapped. Same
facts under several orderings — space traded for direction-free speed:

```
by-type:      Prescription -> [881, 903, ...]   Approval -> [882, ...]
adjacency:    17 -> [(881, doctor), (882, by), ...]
              42 -> [(881, patient), ...]   881 -> [(882, approves)]
role:         (Prescription, drug=9) -> [881, ...]
              (Prescription, patient=42) -> [881, ...]
natural-key:  Person.email 'asha@hospital.np' -> 17
valid-time:   2026-12-20 -> [881, 882, ...]
owned-prefix: customer/7/order/3/item/1   (Phase A clustering,
              kept in Phase B as one permutation among others)
```

New transactions append small delta segments; background compaction
merges into base segments with bounded segment count. Snapshot =
segment set + tx watermark (copy-on-write): readers never block the
writer; any past snapshot queryable (`AS OF`). Optional per-segment
compression and AES-256-GCM encryption; wrong key fails closed.
Estimated tens of bytes per fact per permutation pre-compression;
space budget target ≤2x SQLite after compression — measured in
Phase B, design fails if missed.

### 8.4 Phase A storage (prototype on cQlite)

Contracts in a catalog table; entities/relations as tables; owned
children clustered under parent key prefix
(`customer/<id>/order/<seq>/item/<n>`), shared rows once + refcount +
link entries, referenced by OID, natural-key hash indexes, derived
counts as deltas. All on existing cQlite WAL. Known cost: cross-parent
queries scan ranges, need secondary indexes — measured, not hidden.

## 9. Execution

1. Parse path query -> fact pattern (roles bound to variables).
2. Resolve constants via value/natural-key indexes.
3. Order variables by selectivity; intersect sorted adjacency lists
   (worst-case-optimal multiway intersection) — cyclic/many-to-many
   patterns never materialize pairwise join intermediates.
4. Keep intermediates factorized (nested); aggregates evaluate over
   the factorization in one pass; flatten only at output boundary,
   or return nested shape directly.
5. Derived relations/views maintained by differential dataflow:
   update cost proportional to change size, not database size.
6. Write planner: statement + contracts -> plan (resolve, create,
   link, provision, cascade, refcount) -> EXPLAIN-able -> one tx.
   Batch inserts resolve all natural keys in one pass.
7. Locks scoped to owning entity/relation instance; writes to
   different customers do not contend. Readers lock-free on snapshots.

## 10. Concurrency, durability, reliability

- Single-writer serialization per database (embedded model), many
  snapshot readers; optimistic generation checks for stale parents.
- WAL/fact-log fsync policy configurable (FULL/NORMAL/OFF) with the
  same honesty rules as cQlite: OFF means crash may lose last txs.
- Integrity: hash chain verification, segment CRCs, `VERIFY`
  rebuilds derived state from facts and reports drift.
- Servers (binary/Postgres-wire/HTTP) refuse non-loopback bind
  without token, as fixed in cQlite v2.2.1. RBAC/authorizer hooks;
  row-level rules via invariants + redacted state.

## 11. API surfaces

- Text language (sections 3, 5, 6) — primary.
- Generated typed Go API from declarations; typo = compile error:

```go
rows := db.Prescriptions().
    Where(Doctor.Name.Eq("Dr. Asha"), Drug.Name.Eq("Paracetamol")).
    Select(Patient.Name, DoseMg).All()
db.Save(&Prescription{Doctor: asha, Patient: sujit, Drug: paracetamol,
    Hospital: city, DoseMg: decimal.New(500), On: today})
```

- CLI: declare, insert, query, EXPLAIN, VERIFY, import-sqlite,
  export-sql (compatibility only), history/why inspection. The `cqlite`
  command runs Sambandha with `-lang sambandha` against a file, or against
  a running server with `-connect`.
- Network: `cqlited -sambandha <file>` serves the same Sambandha database
  over the binary protocol (a `MsgSambandha` frame) and HTTP (`POST
  /sambandha`); both carry a `sambandha.Request` (statement, `:name`
  params, `?` args, `atomic`, or a `command`: verify, stats, kinds, adopted)
  and return a `sambandha.Result` as JSON (whole numbers as numbers,
  decimals as exact strings). The Go `client` package wraps both. Postgres
  clients switch a session with `SET cqlite.language = 'sambandha'`. A
  connection has no transaction of its own, so BEGIN/COMMIT/ROLLBACK are
  refused there and a script that must be all-or-nothing is sent with
  `atomic`. Plain SQL INSERT/UPDATE/DELETE on an adopted table is routed
  through its contracts and mirrored. Sambandha has no row policies, so
  when HTTP row policies are in force only a request carrying the admin
  token may use it.
- Plain SQL: read-only projections for tools/BI; writes to contracted
  entities must go through the contract language (bypass would corrupt
  refcounts/cascades) — enforced, with clear error.

## 12. Extensibility: object kinds

Contract layer is kind-agnostic. A kind (table row, document, graph
node, vector, blob, time series) implements:

```go
type Kind interface {
    Resolve(key NaturalKey) (OID, bool)
    Exists(oid OID) (gen uint64, ok bool)
    Create(v Value) (OID, error)
    Delete(oid OID) error
    Subscribe(fn func(Change))
}
```

OID = kind + container + local ID + generation. Same four-part
contract relates any two kinds; prototype ships tables only, second
kind after semantics proven.

## 13. Edge cases (defined behavior)

| Situation | Behavior |
|---|---|
| Parent does not exist | Insert fails; `ON MISSING CREATE {...}` explicit only |
| Referenced SKU unknown | RESTRICT fails whole statement, nothing written |
| Retried request | Idempotency KEY returns original result |
| Parent deleted concurrently | Generation check fails insert; retry |
| Two paths, same things | Refused until role name given |
| Natural key change | Rename op; OID/links stable; history kept |
| Shared edit | Copy-on-edit, relink, refcount--, fork in history |
| Delete referenced thing | Refused listing referrers, or DELETE CASCADE |
| Ambiguous reference | Error naming matches; never guess |
| Contract change on live data | Migration plan previewed, then applied |
| Data before contract existed | Background recluster/index; queries correct meanwhile |
| PURGE vs DELETE | PURGE erases physically; DELETE retracts, AS OF works |

## 14. Worked example, end to end (prescription)

Declare (section 2). Insert nested (section 5.1) -> facts 881/882 in
tx 1042 (section 8.1), values deduplicated, segments updated
(section 8.3). Query `doctor.name='Dr. Asha' AND
drug.name='Paracetamol'` -> dictionary resolve 17 and 9, intersect
adjacency lists -> [881], read fact once -> ("Sujit", 500.0) with
provenance {881}. Correct dose -> retract 881, assert 903 (250.0,
correction-of 881): current 250, `AS OF` yesterday 500, `WHY` shows
chain. Delete Dr. Asha -> refused with counts; `DELETE CASCADE`
retracts her prescriptions/approvals atomically, patients/drugs
untouched, history preserved.

Shop example exercises the other half: OWNED orders/items (range
read/delete), SHARED address (refcount, copy-on-edit), REFERENCED
product RESTRICT, REQUIRED AUTO wallet, natural keys email/SKU,
derived `bought` relation. Both examples are prototype test fixtures.

## 15. Risks, honest limits

- Space amplification (permutations) may miss ≤2x budget -> Phase B
  stops, Phase A remains the product.
- Planner complexity: bad variable ordering worse than hash join;
  needs cost model + fallback, fuzzed against oracle results.
- Implicit behavior surprise: mitigated by EXPLAIN/dry-run/strict
  mode/logging, not eliminated.
- Natural keys messy in real data: optional, rename supported,
  exact-match only.
- New language adoption: SQL-shaped to lower cost; still new.
- Unproven combined/embedded at scale: prototype exists to falsify.
- Not claimed: replication, sharding, columnar HTAP, full SQL
  compatibility — future work, not silent gaps.

## 16. Alternatives considered

Relational+FK (status quo), property graph (binary edges), document
(copies), EAV/triple (shredded facts), pure event sourcing (no query
structure), CRDT-first (convergence over accuracy), contracts-only on
tables (Phase A alone: good semantics, direction-bound storage),
fabric-only without contracts (weak lifecycle meaning). The merged
design keeps each half where it is strongest.

## 17. Build plan and success criteria

**Phase A — contracts on cQlite (validate semantics/surface):**
catalog + declaration parser; nested insert/path query planner;
OWNED/SHARED/REFERENCED execution; EXPLAIN/dry-run/strict mode;
differential tests vs hand-written SQL and sqlite3 oracle; crash/
concurrency tests; benchmark vs multi-statement SQL.
Pass: final data equals hand-written SQL on randomized scenarios;
no partial state under fault injection; one statement replaces the
sequence; customer-with-orders read ≥ join speed; nested insert
within 2x hand-written cost. Fail -> stop before storage change.

**Phase B — Sambandha fabric (validate storage/execution):**
fact log + value store + permutation segments + path compiler +
factorized execution, same language; benchmark vs Phase A and
SQLite/cQlite v2.2.1 on point lookup, 1/2/3-hop expansion,
many-to-many aggregate, cross-parent query, insert tx, reopen,
bytes/fact, RSS. Pass: wins cross-direction/many-to-many, space
≤2x SQLite, no correctness divergence from Phase A oracle.
Fail -> keep Phase A.

**Phase C — hardening:** encryption, backup/PITR from log, servers
with token guard, fuzzing (parser, planner, segment merge),
migration tooling, docs/examples, ZIP release with benchmarks on
Sujit's hardware.

Decisions already taken: contract vocabulary + OWNED-BY; natural
keys optional; contracts govern all writes; nested literals;
tables-only prototype; 2x write-cost budget. Open: Phase A first
(recommended) vs merged spike directly.

## 18. Why "thing", not "table" — and using existing tables

A table is a storage shape: rows, columns, foreign-key values. A
thing is a meaning: an identity with fields and relationships,
however stored. The distinction matters because in Sambandha a thing
is not necessarily one row — Phase A stores it as a table row,
Phase B as attribute facts; an OWNED child lives under its parent, a
SHARED thing once with refcount, a relation as one hyperedge fact.
Calling it "table" would promise row/column/FK semantics the model
deliberately removes, and would make `relation Prescription` (which
is not a table at all) confusing. `entity` is accepted as a synonym
keyword for users who prefer it; they are identical.

Existing tables are adopted, not replaced:

```sql
-- existing cQlite/SQLite schema, untouched data:
--   persons(id, name, email), drugs(id, name),
--   hospitals(id, name),
--   prescriptions(id, doctor_id, patient_id, drug_id,
--                 hospital_id, dose_mg, on_date)

ADOPT TABLE persons AS thing Person {
  email: NATURAL KEY
};
ADOPT TABLE drugs AS thing Drug { name: NATURAL KEY };
ADOPT TABLE hospitals AS thing Hospital { name: NATURAL KEY };
ADOPT TABLE prescriptions AS relation Prescription {
  doctor_id   -> doctor:   Person   REFERENCED RESTRICT,
  patient_id  -> patient:  Person   REFERENCED RESTRICT,
  drug_id     -> drug:     Drug     REFERENCED RESTRICT,
  hospital_id -> hospital: Hospital REFERENCED,
  on_date     -> on
};
```

After adoption, immediately, with the tables left where they are:

```sql
SELECT patient.name, dose_mg FROM Prescription
WHERE doctor.name = 'Dr. Asha' AND drug.name = 'Paracetamol';

INSERT INTO Prescription {
  doctor: Person(email = 'asha@hospital.np'),
  patient: MERGE Person { name: 'Sujit' },
  drug: Drug(name = 'Paracetamol'),
  hospital: Hospital(name = 'City Hospital'),
  dose_mg: 500.0, on: DATE '2026-12-20'
};
```

Adoption rules:

1. **In place.** Phase A keeps the tables and rows exactly where they
   are; contracts live in the catalog. Owned-child reclustering is a
   background pass; queries are correct before, during and after.
2. **Mapping is explicit.** PK -> OID identity, chosen unique column
   -> natural key, FK columns -> relation roles, junction table ->
   n-ary relation, plain columns -> fields. `ADOPT ... AUTO` proposes
   the mapping from FK/unique metadata and containment analysis;
   proposals are shown and confirmed, never silently applied.
3. **Old SQL keeps reading.** `SELECT * FROM prescriptions` and
   existing joins keep working as read-only projections, so tools,
   reports and ORMs do not break on day one.
4. **Writes go through contracts.** Plain-SQL INSERT/UPDATE/DELETE on
   adopted tables is either translated through the contract planner
   (simple cases) or refused with a clear error — never allowed to
   bypass refcounts/cascades silently. Unadopted tables are
   completely unaffected; adoption is per-table and gradual.
5. **Reversible.** `RELEASE thing Person` drops the contract and
   returns the table to plain SQL, data intact.
6. **Phase B migration** (optional, later): adopted tables export to
   facts (rows -> attribute facts, FKs -> role bindings, junction
   rows -> relation facts) with differential verification that path
   queries return identical results before cutover.

So: new users declare things; existing users adopt tables and get
path queries, nested writes, lifecycle rules and history on the data
they already have, without a rewrite or a flag day.

### 18.1 What adopting a normal table does, and does not

`ADOPT TABLE` is how Sambandha works with ordinary SQL tables and the data already in them.

- **The table stays a table.** Nothing is migrated or altered. Plain SQL `SELECT` on it keeps
  working, for any tool.
- **Sambandha reads the rows once.** `ADOPT` imports them into Sambandha's own state (held in
  memory and recorded in its log), which is what lets path queries, `GROUP BY` and CTEs follow
  links with no JOIN. It is a copy: about 2-3 KB per row on the benchmark dataset, and 100,000
  rows import in roughly a quarter of a second.
- **Writes go through `ExecSQL`** (or `DB.ExecAuto`, or a remote request). They are checked
  against the contracts, written to the table, and recorded, in that order, and a write the table
  itself rejects (a CHECK or UNIQUE constraint the contracts do not know) is undone in the log.
  Supported: `INSERT INTO t (cols) VALUES (...)[, (...)]`, `UPDATE t SET col = value [, ...] WHERE col
  = value [AND ...]`, `DELETE FROM t WHERE ...`, all with `?` or `:name` bound. Anything else (a
  subquery, an expression, `OR`, a second statement, `RETURNING`) is refused and not run.
- **Direct SQL writes are refused** (`DELETE`, `UPDATE`, `DROP`, ...), for every writer that uses
  the same database handle. A process that writes the file by some other route is not seen, so
  `Verify` compares each adopted table's row count with its contracts and reports a mismatch;
  `RELEASE` and `ADOPT` again resynchronise.
- **Ids.** Links between adopted tables follow the `id` column. A table that lets the database
  assign `id` (autoincrement) works: the id is read back after the insert, so the next statement can
  refer to the new row (a `WITHOUT ROWID` table cannot be read back this way and must be given
  its ids). A table with no `id` column (a text or composite key) adopts and can be written by its
  key, but other tables cannot link to it.
- **Orphans block adoption.** A row whose foreign key points at nothing cannot be put under a
  contract: `ADOPT` stops and lists the rows (`payments.id=2 (invoice_id=999)`); fix them, then adopt.
- **`RELEASE`** hands a table back: it drops Sambandha's copy of the rows (the table is untouched)
  and is refused while another adopted table still points at it.
- **Types.** `INTEGER`, `DECIMAL`/`REAL`/`NUMERIC`, `TEXT`, `BOOL` and `DATE` columns map to the
  matching Sambandha types; `NULL` columns read back as absent values (`NOT EXISTS field`).
