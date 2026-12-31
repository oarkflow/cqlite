// Command case_file_search ingests a folder of a law office's files — Word
// documents, an e-mail and a spreadsheet — and answers one query with ranked
// passages and the people, organizations, amounts and references they mention.
//
// Run: go run ./examples/case_file_search
//
// Expect: an import summary, the passages about the loan with their entities,
// and merge suggestions for near-identical names.
package main

import (
	"archive/zip"
	"bytes"
	"context"
	"fmt"
	"log"
	"os"
	"path/filepath"

	"github.com/oarkflow/cqlite/kgraph"
)

func check(err error) {
	if err != nil {
		log.Fatal(err)
	}
}

// docx builds a minimal Word document.
func docx(paragraphs ...string) []byte {
	var b bytes.Buffer
	z := zip.NewWriter(&b)
	w, err := z.Create("word/document.xml")
	check(err)
	fmt.Fprint(w, `<w:document xmlns:w="w"><w:body>`)
	for _, p := range paragraphs {
		fmt.Fprintf(w, "<w:p><w:r><w:t>%s</w:t></w:r></w:p>", p)
	}
	fmt.Fprint(w, `</w:body></w:document>`)
	check(z.Close())
	return b.Bytes()
}

func main() {
	ctx := context.Background()
	dir, err := os.MkdirTemp("", "casefile")
	check(err)
	defer os.RemoveAll(dir)
	files := dir + "/files"
	check(os.Mkdir(files, 0o700))
	for name, body := range map[string][]byte{
		"agreement.docx": docx("Loan agreement LN-2041 dated 2026-01-05.",
			"Sita Sharma borrows NPR 500,000 from Everest Bank for two years."),
		"reminder.eml": []byte("From: recovery@everest.example\r\nSubject: Overdue instalment\r\n\r\nDear Ms. Sita Sharme,\r\nthe loan instalment under LN-2041 is overdue.\r\n"),
		"ledger.csv":   []byte("reference,party,amount\nLN-2041,Sita Sharma,\"NPR 25,000\"\n"),
		"scan.png":     []byte("an image"),
	} {
		check(os.WriteFile(filepath.Join(files, name), body, 0o600))
	}

	g, err := kgraph.Open(dir+"/graph", kgraph.Options{}) // pass Embed for meaning-based search too
	check(err)
	defer g.Close()
	status := g.Import(ctx, kgraph.Dir(files)).Wait()
	fmt.Printf("imported %d of %d; failed: %v\n", status.Imported, status.Total, status.Failed)

	hits, err := g.Search(ctx, "loan LN-2041", 3)
	check(err)
	for _, h := range hits {
		fmt.Printf("\n%s (%.4f)\n", h.URI, h.Score)
		for _, e := range h.Entities {
			fmt.Printf("  %-12s %s\n", e.Kind, e.Name)
		}
	}
	proposals, err := g.Proposals(ctx)
	check(err)
	for _, p := range proposals {
		fmt.Printf("\nsame %s? %q and %q (needs a reviewer's approval)\n", p.A.Kind, p.A.Name, p.B.Name)
	}
}
