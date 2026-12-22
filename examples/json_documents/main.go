// JSON documents and binary data: query JSON inside rows and search blobs.
//
// Scenario: a support inbox stores each ticket's payload as JSON (customer,
// tags, line items) and each attachment as raw bytes. You want to filter on a
// JSON field, unpack a JSON array into rows, and find attachments by their
// leading bytes, all in SQL.
//
// Shows:    the -> and ->> operators, json_extract, json_each over a column
//
//	(one row per array element, joined back to its ticket), json_group_array,
//	LIKE and GLOB on BLOB values, document-order object members, JSONB, and
//	the JSON column type rejecting bad input.
//
// Run:      go run ./examples/json_documents
// Expect:   the tickets of one customer, a tag count per ticket, the order
//
//	lines unpacked into rows, and the attachments whose bytes start "%PDF".
package main

import (
	"context"
	"fmt"
	"os"
	"strings"

	cqlite "github.com/oarkflow/cqlite"
)

func must(err error) {
	if err != nil {
		fmt.Fprintln(os.Stderr, "json_documents:", err)
		os.Exit(1)
	}
}

func check(ok bool, format string, args ...any) {
	if !ok {
		fmt.Fprintf(os.Stderr, "json_documents: "+format+"\n", args...)
		os.Exit(1)
	}
}

func main() {
	ctx := context.Background()
	db, err := cqlite.Open(":memory:", cqlite.Options{})
	must(err)
	defer db.Close()

	_, err = db.Exec(ctx, `CREATE TABLE tickets (
		id INTEGER PRIMARY KEY,
		payload JSON,        -- must be valid JSON text
		attachment BLOB)`)
	must(err)

	insert := `INSERT INTO tickets VALUES (?, ?, ?)`
	for _, t := range []struct {
		id      int64
		payload string
		file    []byte
	}{
		{1, `{"customer":"ada","tags":["billing","urgent"],"items":[{"sku":"A1","qty":2},{"sku":"B7","qty":1}]}`, []byte("%PDF-1.7 invoice")},
		{2, `{"customer":"grace","tags":[],"items":[{"sku":"C3","qty":5}]}`, []byte("\x89PNG screenshot")},
		{3, `{"customer":"ada","tags":["refund"],"items":[]}`, []byte("%PDF-1.4 receipt")},
	} {
		_, err = db.Exec(ctx, insert, t.id, t.payload, t.file)
		must(err)
	}

	// 1. ->> returns a SQL value, -> returns JSON text.
	fmt.Println("tickets from ada:")
	rows, err := db.Query(ctx, `SELECT id, payload -> 'tags' FROM tickets WHERE payload ->> 'customer' = 'ada' ORDER BY id`)
	must(err)
	var ada []string
	for r, ok := rows.Next(); ok; r, ok = rows.Next() {
		fmt.Printf("  ticket %v tags=%v\n", r[0], r[1])
		ada = append(ada, fmt.Sprint(r[0]))
	}
	check(strings.Join(ada, ",") == "1,3", "expected tickets 1,3 got %v", ada)

	// 2. Paths and array positions: $.items[0].sku, or -1 for the last element.
	rows, err = db.Query(ctx, `SELECT payload ->> '$.items[0].sku', payload -> 'tags' ->> -1 FROM tickets WHERE id = 1`)
	must(err)
	r, _ := rows.Next()
	fmt.Printf("first sku=%v last tag=%v\n", r[0], r[1])
	check(r[0] == "A1" && r[1] == "urgent", "unexpected path result %v", r)

	// 3. json_each over a column: one row per array element, joined to its ticket.
	fmt.Println("order lines:")
	rows, err = db.Query(ctx, `SELECT t.id, i.value ->> 'sku', i.value ->> 'qty'
		FROM tickets t, json_each(t.payload, '$.items') i ORDER BY t.id, i.key`)
	must(err)
	lines := 0
	for r, ok := rows.Next(); ok; r, ok = rows.Next() {
		fmt.Printf("  ticket %v: %v x%v\n", r[0], r[1], r[2])
		lines++
	}
	check(lines == 3, "expected 3 order lines, got %d", lines)

	// 4. LEFT JOIN keeps tickets whose array is empty (ticket 2 has no tags).
	rows, err = db.Query(ctx, `SELECT t.id, count(g.value) FROM tickets t
		LEFT JOIN json_each(t.payload, '$.tags') g ON 1 GROUP BY t.id ORDER BY t.id`)
	must(err)
	fmt.Println("tags per ticket:")
	counts := map[string]string{}
	for r, ok := rows.Next(); ok; r, ok = rows.Next() {
		fmt.Printf("  ticket %v: %v\n", r[0], r[1])
		counts[fmt.Sprint(r[0])] = fmt.Sprint(r[1])
	}
	check(counts["1"] == "2" && counts["2"] == "0" && counts["3"] == "1", "unexpected tag counts %v", counts)

	// 5. Build JSON back up from rows.
	rows, err = db.Query(ctx, `SELECT json_group_array(payload ->> 'customer') FROM tickets`)
	must(err)
	r, _ = rows.Next()
	fmt.Println("customers as JSON:", r[0])

	// 6. LIKE and GLOB treat BLOB values as their bytes.
	rows, err = db.Query(ctx, `SELECT id FROM tickets WHERE attachment LIKE '%PDF%' ORDER BY id`)
	must(err)
	var pdfs []string
	for r, ok := rows.Next(); ok; r, ok = rows.Next() {
		pdfs = append(pdfs, fmt.Sprint(r[0]))
	}
	fmt.Println("PDF attachments:", pdfs)
	check(strings.Join(pdfs, ",") == "1,3", "expected PDFs 1,3 got %v", pdfs)

	rows, err = db.Query(ctx, `SELECT count(*) FROM tickets WHERE attachment GLOB x'89' || 'PNG*'`)
	must(err)
	r, _ = rows.Next()
	check(fmt.Sprint(r[0]) == "1", "expected 1 PNG, got %v", r[0])

	// 7. Objects unpack in document order, and JSONB stores a document as bytes
	// that every JSON function (and -> / ->>) reads back.
	rows, err = db.Query(ctx, `SELECT key FROM json_each('{"zeta":1,"alpha":2,"mid":3}')`)
	must(err)
	var order []string
	for r, ok := rows.Next(); ok; r, ok = rows.Next() {
		order = append(order, fmt.Sprint(r[0]))
	}
	fmt.Println("members in document order:", order)
	check(strings.Join(order, ",") == "zeta,alpha,mid", "key order lost: %v", order)

	rows, err = db.Query(ctx, `SELECT typeof(jsonb(payload)), json(jsonb(payload)) ->> 'customer',
		jsonb(payload) -> 'tags', json_extract(jsonb_set(jsonb(payload), '$.status', 'closed'), '$.status')
		FROM tickets WHERE id = 1`)
	must(err)
	r, _ = rows.Next()
	fmt.Printf("JSONB: type=%v customer=%v tags=%v status=%v\n", r[0], r[1], r[2], r[3])
	check(r[0] == "blob" && r[1] == "ada" && r[3] == "closed", "unexpected JSONB result %v", r)

	// 8. A JSON column refuses text that is not JSON.
	_, err = db.Exec(ctx, insert, int64(4), `{not json`, nil)
	check(err != nil, "invalid JSON should have been rejected")
	fmt.Println("invalid JSON rejected:", err)
}
