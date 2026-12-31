package extract

import "testing"

// FuzzText checks that no input makes extraction panic.
func FuzzText(f *testing.F) {
	for i, seed := range [][]byte{[]byte("%PDF-1.7\n<< >>\nstream\nBT (a) Tj ET\nendstream"), []byte("Content-Type: multipart/mixed; boundary=x\r\n\r\n--x\r\n\r\nhi\r\n--x--"), []byte("<p>a</p>"), zipOf(map[string]string{"word/document.xml": "<t>a</t>"})} {
		f.Add(i, seed)
	}
	names := []string{"a.pdf", "a.eml", "a.html", "a.docx", "a.xlsx", "a.csv"}
	f.Fuzz(func(t *testing.T, kind int, data []byte) {
		Text(names[uint(kind)%uint(len(names))], data, Limits{Input: 1 << 20, Output: 1 << 20, Expanded: 1 << 20})
	})
}
