package kgraph

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// toyEmbed maps words about money and about health onto two axes.
func toyEmbed(_ context.Context, texts []string) ([][]float32, error) {
	out := make([][]float32, len(texts))
	for i, t := range texts {
		v := []float32{0.01, 0.01, 0.01}
		for _, w := range strings.Fields(strings.ToLower(t)) {
			switch strings.Trim(w, ".,") {
			case "loan", "payment", "money", "repaid":
				v[0]++
			case "surgery", "patient", "clinic", "operation":
				v[1]++
			default:
				v[2] += 0.02
			}
		}
		out[i] = v
	}
	return out, nil
}

func TestImportSearchAndResolve(t *testing.T) {
	ctx := context.Background()
	docs := t.TempDir()
	write := func(name, body string) {
		os.WriteFile(filepath.Join(docs, name), []byte(body), 0o600)
	}
	write("loan.txt", "Sita Sharma signed a loan with Everest Bank for NPR 500,000 on 2026-01-05. Ref LN-2041.")
	write("clinic.txt", "The patient had surgery at Patan Hospital. S. Sharma paid the clinic.")
	write("broken.png", "not text")
	path := filepath.Join(t.TempDir(), "g")
	g, err := Open(path, Options{Embed: toyEmbed})
	if err != nil {
		t.Fatal(err)
	}
	st := g.Import(ctx, Dir(docs)).Wait()
	if st.State != "done" || st.Imported != 2 || len(st.Failed) != 1 {
		t.Fatal(st)
	}
	if st := g.Import(ctx, Dir(docs)).Wait(); st.Imported != 0 || st.Unchanged != 2 {
		t.Fatal(st)
	}
	hits, err := g.Search(ctx, "money repaid", 1) // no shared words: the vector side finds it
	if err != nil || len(hits) != 1 || hits[0].URI != "loan.txt" {
		t.Fatal(hits, err)
	}
	var kinds []string
	for _, e := range hits[0].Entities {
		kinds = append(kinds, e.Kind+"="+e.Name)
	}
	for _, want := range []string{"person=Sita Sharma", "organization=Everest Bank", "money=NPR 500,000", "date=2026-01-05", "reference=LN-2041"} {
		if !strings.Contains(strings.Join(kinds, ";"), want) {
			t.Error("missing", want, "in", kinds)
		}
	}
	if hits, err = g.Search(ctx, `LN-2041 "unbalanced AND (`, 3); err != nil || len(hits) == 0 || hits[0].URI != "loan.txt" {
		t.Fatal(hits, err)
	}
	// "S. Sharma" is not a person by the two-capitalized-words rule, so add one
	// that is a near match and check that merging needs approval.
	g.Ingest(ctx, "note.txt", "Seeta Sharma and Sita Sharme attended.")
	props, err := g.Proposals(ctx)
	if err != nil || len(props) == 0 {
		t.Fatal(props, err)
	}
	if err := g.Decide(ctx, props[0].ID, true); err != nil {
		t.Fatal(err)
	}
	e, _ := g.entity(ctx, props[0].B.ID)
	if e.ID != props[0].A.ID {
		t.Fatal("not merged", e)
	}
	g.Split(ctx, props[0].B.ID)
	if e, _ = g.entity(ctx, props[0].B.ID); e.ID != props[0].B.ID {
		t.Fatal("not split", e)
	}

	// Replacing and removing drop old passages, across a reopen.
	if _, err := g.Ingest(ctx, "loan.txt", "Cancelled."); err != nil {
		t.Fatal(err)
	}
	g.Close()
	if g, err = Open(path, Options{Embed: toyEmbed}); err != nil {
		t.Fatal(err)
	}
	defer g.Close()
	hits, err = g.Search(ctx, "LN-2041", 10)
	if err != nil {
		t.Fatal(err)
	}
	for _, h := range hits {
		if strings.Contains(h.Text, "LN-2041") {
			t.Fatal("old passage still there", h)
		}
	}
	if err := g.Remove(ctx, "clinic.txt"); err != nil {
		t.Fatal(err)
	}
	hits, _ = g.Search(ctx, "surgery patient", 10)
	for _, h := range hits {
		if h.URI == "clinic.txt" {
			t.Fatal("removed document returned")
		}
	}
}
