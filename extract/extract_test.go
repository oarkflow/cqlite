package extract

import (
	"archive/zip"
	"bytes"
	"compress/zlib"
	"errors"
	"strings"
	"testing"
)

func zipOf(files map[string]string) []byte {
	var b bytes.Buffer
	z := zip.NewWriter(&b)
	for name, body := range files {
		w, _ := z.Create(name)
		w.Write([]byte(body))
	}
	z.Close()
	return b.Bytes()
}

func pdfOf(content string) []byte {
	var z bytes.Buffer
	w := zlib.NewWriter(&z)
	w.Write([]byte(content))
	w.Close()
	return append(append([]byte("%PDF-1.7\n1 0 obj\n<< /Length 1 /Filter /FlateDecode >>\nstream\n"), z.Bytes()...), "\nendstream\nendobj\n%%EOF"...)
}

func TestFormats(t *testing.T) {
	eml := "From: a@b.io\r\nSubject: =?utf-8?q?Caf=C3=A9?=\r\nContent-Type: multipart/mixed; boundary=x\r\n\r\n" +
		"--x\r\nContent-Type: text/plain\r\nContent-Transfer-Encoding: base64\r\n\r\naGVsbG8gd29ybGQ=\r\n" +
		"--x\r\nContent-Type: text/csv\r\nContent-Disposition: attachment; filename=a.csv\r\n\r\nk,v\r\n--x--\r\n"
	for name, c := range map[string]struct {
		data []byte
		want []string
	}{
		"a.html": {[]byte("<head><title>no</title></head><p>Fish &amp; chips</p><script>no()</script>"), []string{"Fish & chips"}},
		"a.csv":  {[]byte("name,city\n\"Rai, A\",Pokhara\n"), []string{"Rai, A | Pokhara"}},
		"a.docx": {zipOf(map[string]string{"word/document.xml": `<w:document xmlns:w="x"><w:p><w:r><w:t>First</w:t></w:r></w:p><w:p><w:r><w:t>Second</w:t></w:r></w:p></w:document>`}), []string{"First\nSecond"}},
		"a.xlsx": {zipOf(map[string]string{"xl/sharedStrings.xml": `<sst><si><t>total</t></si></sst>`, "xl/worksheets/sheet1.xml": `<worksheet><sheetData><row><c t="s"><v>0</v></c><c><v>42</v></c></row></sheetData></worksheet>`}), []string{"total | 42"}},
		"a.eml":  {[]byte(eml), []string{"Subject: Café", "hello world", "k | v"}},
		"a.pdf":  {pdfOf("BT /F1 12 Tf 72 700 Td (Claim \\(17\\)) Tj 0 -14 Td [(app) -20 (roved)] TJ <21> Tj ET"), []string{"Claim (17)", "approved!"}},
	} {
		got, err := Text(name, c.data, Limits{})
		if err != nil {
			t.Fatal(name, err)
		}
		for _, w := range c.want {
			if !strings.Contains(got, w) {
				t.Errorf("%s: %q lacks %q", name, got, w)
			}
		}
		if strings.Contains(got, "no()") {
			t.Errorf("%s kept a script", name)
		}
		// Truncated input must fail or return less, never panic.
		for i := range c.data {
			Text(name, c.data[:i], Limits{})
		}
	}
	bomb := zipOf(map[string]string{"word/document.xml": strings.Repeat(" ", 1<<20)})
	if _, err := Text("b.docx", bomb, Limits{Expanded: 1 << 10}); !errors.Is(err, ErrTooLarge) {
		t.Fatal(err)
	}
	if _, err := Text("b.txt", []byte(strings.Repeat("a", 100)), Limits{Output: 10}); !errors.Is(err, ErrTooLarge) {
		t.Fatal(err)
	}
	if _, err := Text("b.png", []byte("x"), Limits{}); !errors.Is(err, ErrUnsupported) {
		t.Fatal(err)
	}
}
