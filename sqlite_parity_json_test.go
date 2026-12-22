package cqlite

import (
	"strings"
	"testing"
)

// JSON operators and table-valued functions over columns, checked against the
// sqlite3 oracle: -> / ->>, json_each / json_tree with correlated arguments,
// and LIKE / GLOB on BLOB values.
var longText = "0123456789abcdefghij"

func TestParityJSONAndBlob(t *testing.T) {
	requireSQLite3(t)
	setup := []string{
		`CREATE TABLE d(id INTEGER PRIMARY KEY, j TEXT, tags TEXT, b BLOB)`,
		`INSERT INTO d VALUES (1, '{"a":1,"b":[1,2],"s":"x","n":null,"t":true}', '["x","y"]', x'414243')`,
		`INSERT INTO d VALUES (2, '{"a":2}', '[]', x'ff00')`,
		`INSERT INTO d VALUES (3, '{"a":3,"b":[7]}', NULL, NULL)`,
	}
	queries := []string{
		// -> returns JSON text, ->> a SQL value
		`SELECT id, j -> 'a', j ->> 'a', j -> 's', j ->> 's' FROM d ORDER BY id`,
		`SELECT id, j -> 'n', j ->> 'n', j ->> 't', j -> 'zz', j ->> 'zz' FROM d ORDER BY id`,
		`SELECT id, j -> '$.b', j -> '$.b[0]', j ->> '$.b[1]', j -> 'b' -> 0 FROM d ORDER BY id`,
		`SELECT '[5,6,7]' -> 0, '[5,6,7]' ->> 2, '[5,6,7]' -> -1, '[5,6,7]' ->> -2, '[5,6,7]' -> 9`,
		`SELECT '{"a b":1}' -> 'a b', '{"a":{"b":[1,{"c":4}]}}' ->> '$.a.b[1].c'`,
		`SELECT typeof(j ->> 'a'), typeof(j -> 'a'), typeof(j ->> 'b') FROM d WHERE id = 1`,
		`SELECT id FROM d WHERE j ->> 'a' >= 2 ORDER BY id`,
		`SELECT NULL -> 'a', NULL ->> 'a', '{"a":1}' -> NULL`,
		// json_each / json_tree over a column
		`SELECT d.id, e.key, e.value, e.type FROM d, json_each(d.tags) e ORDER BY d.id, e.key`,
		`SELECT d.id, e.value FROM d JOIN json_each(d.j, '$.b') e ORDER BY d.id, e.key`,
		`SELECT d.id, e.value FROM d LEFT JOIN json_each(d.tags) e ON 1 ORDER BY d.id, e.key`,
		`SELECT d.id, e.value FROM d, json_each(d.j -> 'b') e WHERE e.value > 1 ORDER BY d.id`,
		`SELECT d.id, count(e.value) FROM d, json_each(d.j, '$.b') e GROUP BY d.id ORDER BY d.id`,
		`SELECT id, (SELECT count(*) FROM json_each(d.j, '$.b')) FROM d ORDER BY id`,
		`SELECT d.id, e.value, o.value FROM d, json_each(d.tags) e, json_each(d.j, '$.b') o ORDER BY d.id, e.key, o.key`,
		`SELECT d.id, t.fullkey FROM d, json_tree(d.j, '$.b') t ORDER BY d.id, t.id`,
		// object members come out in document order, with quoted path keys
		`SELECT d.id, e.key, e.fullkey FROM d, json_each('{"z":1,"a":{"y":2,"b":3},"a b":4}') e WHERE d.id = 1 ORDER BY e.rowid`,
		`SELECT t.fullkey, t.path, t.type FROM json_tree('{"z":1,"a":{"y":2,"b":[3]},"a b":4}') t ORDER BY t.id`,
		`SELECT key, value FROM json_each('{"b":1,"a":2,"c":{"y":1,"x":2}}')`,
		// ids, parents and paths follow SQLite's JSONB offsets
		`SELECT key, id, parent, fullkey, path FROM json_tree('{"z":1,"a":{"y":2,"b":[3,4]},"m":[5]}') ORDER BY id`,
		`SELECT key, id, parent, fullkey, path FROM json_tree('{"z":1,"a":{"y":2,"b":[3,4]},"m":[5]}', '$.a') ORDER BY id`,
		`SELECT key, id, parent, fullkey, path FROM json_each('{"z":1,"a":{"y":2,"b":[3,4]},"m":[5]}', '$.a')`,
		`SELECT key, id, parent, fullkey, path FROM json_each('[1,[2,3]]')`,
		`SELECT key, id, parent, fullkey, path FROM json_tree('[1,[2,3]]', '$[1]') ORDER BY id`,
		`SELECT key, id, parent, fullkey, path, type FROM json_each('5')`,
		`SELECT key, id, parent, fullkey, path FROM json_each('{"a":{"b":1}}', '$.a.b')`,
		`SELECT key, id, parent, fullkey FROM json_tree('{"a":[10,{"c":"` + longText + longText + `"},3],"b":1}') ORDER BY id`,
		`SELECT count(*) FROM json_each('{"a":1}', '$.nope')`,
		// RIGHT / FULL joins keep the function's rows
		`SELECT d.id, e.value FROM d RIGHT JOIN json_each(d.tags) e ON 1 ORDER BY d.id, e.key`,
		`SELECT d.id, e.value FROM d FULL JOIN json_each(d.tags) e ON e.value = 'y' ORDER BY d.id, e.key`,
		`SELECT d.id, e.value FROM d LEFT JOIN json_each(d.tags) e ON e.value = 'y' ORDER BY d.id`,
		// JSONB: the binary form and every function that accepts it
		`SELECT hex(jsonb('{"a":[1,2.5,"x\n",null,true,false]}'))`,
		`SELECT hex(jsonb('[]')), hex(jsonb('{}')), hex(jsonb('"hi"')), hex(jsonb('123')), hex(jsonb('-4.25')), hex(jsonb('null'))`,
		`SELECT hex(jsonb('{"k":"` + longText + `"}'))`,
		`SELECT hex(jsonb_array(1,'a',NULL)), hex(jsonb_object('k',1,'j','v'))`,
		`SELECT json(jsonb('{"a":[1,{"b":2}],"c":"d"}')), json_extract(jsonb('{"a":[1,{"b":2}]}'), '$.a[1].b')`,
		`SELECT json_type(jsonb('[1]')), json_array_length(jsonb('[1,2,3]')), jsonb('{"a":1}') -> 'a', jsonb('{"a":"x"}') ->> 'a'`,
		`SELECT typeof(jsonb('{}')), typeof(jsonb_extract('{"a":[1]}','$.a')), typeof(jsonb_extract('{"a":1}','$.a')), jsonb_extract('{"a":"s"}','$.a')`,
		`SELECT json(jsonb_set(jsonb('{"a":1}'),'$.b',2)), json(jsonb_insert('{"a":1}','$.a',9)), json(jsonb_replace('{"a":1}','$.a',9)), json(jsonb_remove('{"a":1,"b":2}','$.a'))`,
		`SELECT json(jsonb_patch('{"a":1,"b":2}','{"a":null,"c":3}'))`,
		`SELECT json_valid(jsonb('{}')), json_valid(jsonb('{}'), 4), json_valid(jsonb('{}'), 8), json_valid('{}', 4), json_valid('{a:1}'), json_valid('{a:1}', 2), json_valid('{"a":1}', 3), json_valid(x'00ff', 4)`,
		`SELECT json(x'4b13311761'), json_valid(x'ffff'), json_valid(x'ffff', 4)`,
		`SELECT d.id, e.value FROM d, json_each(jsonb(d.tags)) e ORDER BY d.id, e.key`,
		`SELECT id, hex(jsonb(j)) FROM d WHERE id = 2`,
		`SELECT hex(jsonb_group_array(id)), hex(jsonb_group_object(id, id)) FROM d`,
		`SELECT id FROM d WHERE jsonb(j) ->> 'a' = 2`,
		// BLOB operands are matched as their bytes
		`SELECT id FROM d WHERE b LIKE 'abc' ORDER BY id`,
		`SELECT id FROM d WHERE b NOT LIKE 'a%' ORDER BY id`,
		`SELECT id FROM d WHERE b GLOB 'A*' ORDER BY id`,
		`SELECT id FROM d WHERE 'ABC' LIKE b ORDER BY id`,
		`SELECT id FROM d WHERE b LIKE x'6162' || '%' ORDER BY id`,
	}
	if !sqlite3Supports("SELECT jsonb('{}');") {
		t.Log("sqlite3 oracle has no JSONB; skipping JSONB parity cases while retaining JSON/JSON1 coverage")
		filtered := queries[:0]
		for _, query := range queries {
			if strings.Contains(strings.ToLower(query), "jsonb") || strings.Contains(query, "json_valid('{}', 4)") || strings.Contains(query, "json_valid(x'ffff', 4)") {
				continue
			}
			filtered = append(filtered, query)
		}
		queries = filtered
	}
	if got, ok := sqlite3Output("SELECT '[5,6,7]' -> -1;"); !ok || got != "7" {
		t.Log("sqlite3 oracle lacks negative JSON array indexes; skipping that parity case")
		queries = filterQueries(queries, func(query string) bool { return strings.Contains(query, "-> -1") || strings.Contains(query, "->> -2") })
	}
	if got, ok := sqlite3Output(`SELECT id, parent FROM json_tree('{"z":1,"a":{"y":2,"b":[3,4]},"m":[5]}') WHERE fullkey IN ('$.a','$.a.y') ORDER BY fullkey;`); !ok || got != "6|0\n9|6" {
		t.Log("sqlite3 oracle uses a different internal JSON table id scheme; skipping id/parent parity cases")
		queries = filterQueries(queries, func(query string) bool {
			return strings.Contains(query, "json_tree(") || strings.Contains(query, "json_each(") && strings.Contains(query, ", id,")
		})
	}
	if got, ok := sqlite3Output(`SELECT fullkey FROM json_tree('[1,[2,3]]', '$[1]') ORDER BY fullkey;`); !ok || got != "$[1]\n$[1][0]\n$[1][1]" {
		t.Log("sqlite3 oracle has different json_tree root-path semantics; skipping that version-specific case")
		queries = filterQueries(queries, func(query string) bool { return strings.Contains(query, "json_tree('[1,[2,3]]', '$[1]')") })
	}
	auditQueries(t, setup, queries)
}

func filterQueries(queries []string, skip func(string) bool) []string {
	out := queries[:0]
	for _, query := range queries {
		if !skip(query) {
			out = append(out, query)
		}
	}
	return out
}
