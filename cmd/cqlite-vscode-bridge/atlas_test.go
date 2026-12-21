package main

import (
	"context"
	"encoding/json"
	"strings"
	"testing"

	"github.com/oarkflow/cqlite/sambandha"
)

func atlasOf(t *testing.T, c *conn, req atlasRequest) atlasResult {
	t.Helper()
	payload, _ := json.Marshal(req)
	res, err := dispatch(context.Background(), c, "sambandhaAtlas", "x", "", "", string(payload), "", 100)
	if err != nil {
		t.Fatalf("%+v: %v", req, err)
	}
	var out atlasResult
	data, _ := json.Marshal(res.Data)
	if err := json.Unmarshal(data, &out); err != nil {
		t.Fatal(err)
	}
	return out
}

func TestAtlasShowsARecordItsNeighboursTimeAndImpact(t *testing.T) {
	for name, c := range serve(t) {
		t.Run(name, func(t *testing.T) {
			sb := func(stmt string, params map[string]any) {
				payload, _ := json.Marshal(sambandha.Request{Statement: stmt, Params: params})
				if _, err := dispatch(context.Background(), c, "sambandha", "x", "", "", string(payload), "", 100); err != nil {
					t.Fatalf("%s: %v", stmt, err)
				}
			}
			sb(`thing Address { street: text, city: text }
			    thing Customer { email: text NATURAL KEY, name: text, addresses: Address[] OWNED }
			    relation Order { customer: Customer REFERENCED RESTRICT, number: text NATURAL KEY, total: decimal > 0 }`, nil)
			email := name + "@mail.example"
			sb(`INSERT INTO Customer { email: :email, name: 'Asha', addresses: [{ street: '12 Lakeside', city: 'Pokhara' }] }`, map[string]any{"email": email})
			sb(`INSERT INTO Order { customer: :email, number: :n, total: 49.90 }`, map[string]any{"email": email, "n": name + "-1"})
			sb(`UPDATE Customer SET name = 'Asha G' WHERE email = :email`, map[string]any{"email": email})

			// no id: it starts at the first record, and lists the others to pick from
			first := atlasOf(t, c, atlasRequest{Kind: "Customer"})
			var customer atlasNode
			for _, cand := range first.Candidates {
				if cand.Label == email {
					customer = cand
				}
			}
			if customer.ID == 0 {
				t.Fatalf("candidates should list the customer: %+v", first.Candidates)
			}
			a := atlasOf(t, c, atlasRequest{Kind: "Customer", ID: customer.ID})
			if !a.Exists || a.Label != email || a.Values["name"] != "Asha G" {
				t.Fatalf("focus: %+v", a)
			}
			// outgoing: the owned address; incoming: the order that references the customer
			if len(a.Out) != 1 || a.Out[0].Field != "addresses" || a.Out[0].Lifecycle != "OWNED" || len(a.Out[0].Nodes) != 1 || a.Out[0].Nodes[0].Kind != "Address" {
				t.Fatalf("out: %+v", a.Out)
			}
			if len(a.In) != 1 || a.In[0].Kind != "Order" || a.In[0].Field != "customer" || a.In[0].Lifecycle != "REFERENCED" || a.In[0].Count != 1 || a.In[0].Nodes[0].Label != name+"-1" {
				t.Fatalf("in: %+v", a.In)
			}
			// the engine's own answer to "what if I delete this": refused, and why
			if d := a.Impact["delete"]; d.OK || !strings.Contains(d.Text, "referenced by 1 Order as customer") {
				t.Fatalf("a customer with an order cannot be deleted: %+v", d)
			}

			// walk to the order, then back: the order's outgoing edge is the customer
			ord := atlasOf(t, c, atlasRequest{Kind: "Order", ID: a.In[0].Nodes[0].ID})
			if !ord.Relation || len(ord.Out) != 1 || ord.Out[0].Nodes[0].ID != customer.ID {
				t.Fatalf("order: %+v", ord)
			}
			// the order has nothing referencing it, so removing it is allowed
			if d := ord.Impact["delete"]; !d.OK || !strings.Contains(d.Text, "affected: 1") {
				t.Fatalf("an order can be deleted: %+v", d)
			}

			// time travel: before the rename the name was Asha, and the live value is shown beside it
			past := atlasOf(t, c, atlasRequest{Kind: "Customer", ID: customer.ID, AsOf: a.Tx - 1})
			if !past.Exists || past.Values["name"] != "Asha" || past.Live["name"] != "Asha G" || past.Impact != nil {
				t.Fatalf("as of %d: %+v", a.Tx-1, past)
			}
			// before the customer existed
			before := atlasOf(t, c, atlasRequest{Kind: "Customer", ID: customer.ID, AsOf: 1})
			if before.Exists {
				t.Fatalf("the customer should not exist at tx 1: %+v", before)
			}
			if _, err := dispatch(context.Background(), c, "sambandhaAtlas", "x", "", "", `{"kind":"Nope; DROP"}`, "", 1); err == nil {
				t.Fatal("an unknown kind was accepted")
			}
		})
	}
}
