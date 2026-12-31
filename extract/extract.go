// Package extract gets the text out of documents: PDF, DOCX, XLSX, EML, HTML,
// CSV and plain text.
//
// Input is treated as hostile: size, expansion, part count and nesting are all
// bounded, and malformed files return errors.
//
// PDF support reads the text of unencrypted files whose fonts use a byte-wide
// encoding. Scanned pages (images) and most CID-keyed fonts yield ErrNoText;
// use a dedicated tool for those.
package extract

import (
	"archive/zip"
	"bytes"
	"compress/zlib"
	"encoding/base64"
	"encoding/csv"
	"encoding/xml"
	"errors"
	"fmt"
	"html"
	"io"
	"mime"
	"mime/multipart"
	"mime/quotedprintable"
	"net/mail"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"unicode"
	"unicode/utf8"
)

var (
	ErrTooLarge    = errors.New("extract: document exceeds the limits")
	ErrUnsupported = errors.New("extract: unsupported format")
	ErrNoText      = errors.New("extract: no readable text")
)

// Limits bound the work done for one document. Zero values are defaults.
type Limits struct {
	Input    int // bytes read; default 64 MiB
	Output   int // text bytes; default 8 MiB
	Expanded int // bytes decompressed in total; default 256 MiB
}

type job struct {
	lim      Limits
	expanded int
	out      strings.Builder
}

func (j *job) write(s string) error {
	if j.out.Len()+len(s) > j.lim.Output {
		return ErrTooLarge
	}
	j.out.WriteString(s)
	return nil
}

// inflate reads r, charging it against the expansion budget.
func (j *job) inflate(r io.Reader) ([]byte, error) {
	left := j.lim.Expanded - j.expanded
	b, err := io.ReadAll(io.LimitReader(r, int64(left)+1))
	j.expanded += len(b)
	if len(b) > left {
		return nil, ErrTooLarge
	}
	return b, err
}

// Text returns the text of a document; the format is taken from the name's
// extension.
func Text(name string, data []byte, lim Limits) (string, error) {
	if lim.Input <= 0 {
		lim.Input = 64 << 20
	}
	if lim.Output <= 0 {
		lim.Output = 8 << 20
	}
	if lim.Expanded <= 0 {
		lim.Expanded = 256 << 20
	}
	if len(data) > lim.Input {
		return "", ErrTooLarge
	}
	j := &job{lim: lim}
	if err := j.extract(strings.ToLower(filepath.Ext(name)), data, 0); err != nil {
		return "", err
	}
	text := strings.TrimSpace(j.out.String())
	if text == "" {
		return "", ErrNoText
	}
	return text, nil
}

func (j *job) extract(ext string, data []byte, depth int) error {
	switch ext {
	case ".txt", ".md", ".log", ".json", "":
		if !utf8.Valid(data) {
			return ErrUnsupported
		}
		return j.write(string(data))
	case ".html", ".htm":
		return j.html(string(data))
	case ".csv":
		return j.csv(data)
	case ".docx":
		return j.office(data, func(n string) bool { return n == "word/document.xml" })
	case ".xlsx":
		return j.xlsx(data)
	case ".eml":
		return j.eml(data, depth)
	case ".pdf":
		return j.pdf(data)
	}
	return fmt.Errorf("%w: %s", ErrUnsupported, ext)
}

var (
	htmlDrop  = regexp.MustCompile(`(?is)<(script|style|head)\b.*?</(script|style|head)\s*>|<!--.*?-->`)
	htmlBreak = regexp.MustCompile(`(?i)</(p|div|tr|li|h[1-6])\s*>|<br\s*/?>`)
	htmlTag   = regexp.MustCompile(`(?s)<[^>]*>`)
)

func (j *job) html(s string) error {
	s = htmlDrop.ReplaceAllString(s, " ")
	s = htmlBreak.ReplaceAllString(s, "\n")
	return j.write(html.UnescapeString(htmlTag.ReplaceAllString(s, " ")))
}

func (j *job) csv(data []byte) error {
	r := csv.NewReader(bytes.NewReader(data))
	r.FieldsPerRecord = -1
	r.LazyQuotes = true
	for {
		rec, err := r.Read()
		if err == io.EOF {
			return nil
		}
		if err != nil {
			return fmt.Errorf("extract: csv: %w", err)
		}
		if err := j.write(strings.Join(rec, " | ") + "\n"); err != nil {
			return err
		}
	}
}

func (j *job) zipParts(data []byte, want func(string) bool) (map[string][]byte, []string, error) {
	z, err := zip.NewReader(bytes.NewReader(data), int64(len(data)))
	if err != nil {
		return nil, nil, fmt.Errorf("extract: %w", err)
	}
	if len(z.File) > 10_000 {
		return nil, nil, ErrTooLarge
	}
	parts := map[string][]byte{}
	var names []string
	for _, f := range z.File {
		if !want(f.Name) {
			continue
		}
		rc, err := f.Open()
		if err != nil {
			return nil, nil, fmt.Errorf("extract: %w", err)
		}
		b, err := j.inflate(rc)
		rc.Close()
		if err != nil {
			return nil, nil, err
		}
		parts[f.Name] = b
		names = append(names, f.Name)
	}
	sort.Strings(names)
	return parts, names, nil
}

// xmlText walks a part, calling text for character data inside <t> elements and
// end for every closing element.
func xmlText(part []byte, text func(string) error, end func(string) error) error {
	d := xml.NewDecoder(bytes.NewReader(part))
	in := false
	for {
		tok, err := d.Token()
		if err == io.EOF {
			return nil
		}
		if err != nil {
			return fmt.Errorf("extract: xml: %w", err)
		}
		switch t := tok.(type) {
		case xml.StartElement:
			in = t.Name.Local == "t"
		case xml.EndElement:
			in = false
			if err := end(t.Name.Local); err != nil {
				return err
			}
		case xml.CharData:
			if in {
				if err := text(string(t)); err != nil {
					return err
				}
			}
		}
	}
}

func (j *job) office(data []byte, want func(string) bool) error {
	parts, names, err := j.zipParts(data, want)
	if err != nil {
		return err
	}
	for _, n := range names {
		err := xmlText(parts[n], j.write, func(el string) error {
			switch el {
			case "p":
				return j.write("\n")
			case "tc":
				return j.write(" | ")
			}
			return nil
		})
		if err != nil {
			return err
		}
	}
	return nil
}

func (j *job) xlsx(data []byte) error {
	parts, names, err := j.zipParts(data, func(n string) bool {
		return n == "xl/sharedStrings.xml" || strings.HasPrefix(n, "xl/worksheets/") && strings.HasSuffix(n, ".xml")
	})
	if err != nil {
		return err
	}
	var shared []string
	var cur strings.Builder
	if p := parts["xl/sharedStrings.xml"]; p != nil {
		err := xmlText(p, func(s string) error { cur.WriteString(s); return nil }, func(el string) error {
			if el == "si" {
				shared = append(shared, cur.String())
				cur.Reset()
			}
			return nil
		})
		if err != nil {
			return err
		}
	}
	for _, n := range names {
		if n == "xl/sharedStrings.xml" {
			continue
		}
		var sheet struct {
			Rows []struct {
				Cells []struct {
					Type   string `xml:"t,attr"`
					Value  string `xml:"v"`
					Inline string `xml:"is>t"`
				} `xml:"c"`
			} `xml:"sheetData>row"`
		}
		if err := xml.Unmarshal(parts[n], &sheet); err != nil {
			return fmt.Errorf("extract: xlsx: %w", err)
		}
		for _, row := range sheet.Rows {
			var cells []string
			for _, c := range row.Cells {
				v := c.Value
				switch c.Type {
				case "s":
					if i, err := strconv.Atoi(v); err == nil && i >= 0 && i < len(shared) {
						v = shared[i]
					}
				case "inlineStr":
					v = c.Inline
				}
				cells = append(cells, v)
			}
			if err := j.write(strings.Join(cells, " | ") + "\n"); err != nil {
				return err
			}
		}
	}
	return nil
}

func (j *job) eml(data []byte, depth int) error {
	m, err := mail.ReadMessage(bytes.NewReader(data))
	if err != nil {
		return fmt.Errorf("extract: eml: %w", err)
	}
	dec := new(mime.WordDecoder)
	for _, h := range []string{"From", "To", "Date", "Subject"} {
		if v := m.Header.Get(h); v != "" {
			if d, err := dec.DecodeHeader(v); err == nil {
				v = d
			}
			if err := j.write(h + ": " + v + "\n"); err != nil {
				return err
			}
		}
	}
	return j.mimePart(m.Header.Get("Content-Type"), m.Header.Get("Content-Transfer-Encoding"), "", m.Body, depth)
}

func (j *job) mimePart(contentType, encoding, filename string, body io.Reader, depth int) error {
	if depth > 5 {
		return ErrTooLarge
	}
	switch strings.ToLower(encoding) {
	case "base64":
		body = base64.NewDecoder(base64.StdEncoding, body)
	case "quoted-printable":
		body = quotedprintable.NewReader(body)
	}
	kind, params, err := mime.ParseMediaType(contentType)
	if err != nil {
		kind = "text/plain"
	}
	if strings.HasPrefix(kind, "multipart/") {
		r := multipart.NewReader(body, params["boundary"])
		for n := 0; ; n++ {
			p, err := r.NextRawPart()
			if err == io.EOF {
				return nil
			}
			if err != nil || n > 200 {
				return fmt.Errorf("extract: eml: bad or too many parts: %w", errors.Join(err, ErrTooLarge))
			}
			err = j.mimePart(p.Header.Get("Content-Type"), p.Header.Get("Content-Transfer-Encoding"), p.FileName(), p, depth+1)
			if err != nil {
				return err
			}
		}
	}
	data, err := j.inflate(body)
	if err != nil {
		return err
	}
	ext := strings.ToLower(filepath.Ext(filename))
	switch {
	case ext != "":
		// An attachment of a kind we cannot read is skipped, not fatal.
		err := j.extract(ext, data, depth+1)
		if errors.Is(err, ErrTooLarge) {
			return err
		}
		return j.write("\n")
	case kind == "text/html":
		return j.html(string(data))
	case strings.HasPrefix(kind, "text/"):
		return j.write(strings.ToValidUTF8(string(data), "") + "\n")
	}
	return nil
}

var pdfStream = regexp.MustCompile(`(?s)<<((?:[^<>]|<<[^<>]*>>|<[^<>]*>)*)>>\s*stream\r?\n`)

func (j *job) pdf(data []byte) error {
	if !bytes.HasPrefix(data, []byte("%PDF-")) {
		return fmt.Errorf("%w: not a PDF", ErrUnsupported)
	}
	if bytes.Contains(data, []byte("/Encrypt")) {
		return fmt.Errorf("%w: encrypted PDF", ErrUnsupported)
	}
	for _, m := range pdfStream.FindAllSubmatchIndex(data, 100_000) {
		dict := data[m[2]:m[3]]
		end := bytes.Index(data[m[1]:], []byte("endstream"))
		if end < 0 || bytes.Contains(dict, []byte("/Image")) {
			continue
		}
		body := data[m[1] : m[1]+end]
		if bytes.Contains(dict, []byte("/FlateDecode")) {
			zr, err := zlib.NewReader(bytes.NewReader(body))
			if err != nil {
				continue
			}
			out, err := j.inflate(zr)
			zr.Close()
			if errors.Is(err, ErrTooLarge) {
				return err
			}
			body = out
		} else if bytes.Contains(dict, []byte("/Filter")) {
			continue
		}
		if err := j.pdfText(body); err != nil {
			return err
		}
	}
	return nil
}

// pdfText reads the text-showing operators of a content stream.
func (j *job) pdfText(s []byte) error {
	var pending []string
	inText := false
	for i := 0; i < len(s); {
		c := s[i]
		switch {
		case c == '(':
			str, n := pdfLiteral(s[i:])
			pending = append(pending, str)
			i += n
		case c == '<' && i+1 < len(s) && s[i+1] != '<':
			end := bytes.IndexByte(s[i:], '>')
			if end < 0 {
				return nil
			}
			hex := strings.Map(func(r rune) rune {
				if unicode.IsSpace(r) {
					return -1
				}
				return r
			}, string(s[i+1:i+end]))
			if len(hex)%2 == 1 {
				hex += "0"
			}
			var b []byte
			for k := 0; k+1 < len(hex); k += 2 {
				v, err := strconv.ParseUint(hex[k:k+2], 16, 8)
				if err != nil {
					break
				}
				b = append(b, byte(v))
			}
			pending = append(pending, latin1(b))
			i += end + 1
		case c == '%':
			for i < len(s) && s[i] != '\n' && s[i] != '\r' {
				i++
			}
		case c == '\'' || c == '"' || c >= 'A' && c <= 'Z' || c >= 'a' && c <= 'z':
			k := i + 1
			for k < len(s) && (s[k] == '*' || s[k] >= 'A' && s[k] <= 'Z' || s[k] >= 'a' && s[k] <= 'z') {
				k++
			}
			op := string(s[i:k])
			i = k
			var out string
			switch op {
			case "BT":
				inText = true
			case "ET":
				inText, out = false, "\n"
			case "Tj", "TJ":
				if inText {
					out = strings.Join(pending, "")
				}
			case "'", "\"":
				if inText {
					out = "\n" + strings.Join(pending, "")
				}
			case "Td", "TD", "T*", "Tm":
				if inText {
					out = " "
				}
			}
			pending = pending[:0]
			if out != "" {
				if err := j.write(out); err != nil {
					return err
				}
			}
		default:
			i++
		}
	}
	return nil
}

// latin1 decodes bytes, dropping strings that are not text (glyph ids).
func latin1(b []byte) string {
	out := make([]rune, 0, len(b))
	for _, c := range b {
		if c < 32 && c != '\n' && c != '\t' {
			return ""
		}
		out = append(out, rune(c))
	}
	return string(out)
}

// pdfLiteral decodes a (string) and returns it with the bytes consumed.
func pdfLiteral(s []byte) (string, int) {
	var out []byte
	depth := 0
	for i := 0; i < len(s); i++ {
		switch c := s[i]; c {
		case '(':
			if depth++; depth > 1 {
				out = append(out, c)
			}
		case ')':
			if depth--; depth == 0 {
				return latin1(out), i + 1
			}
			out = append(out, c)
		case '\\':
			if i++; i >= len(s) {
				break
			}
			switch e := s[i]; {
			case e == 'n':
				out = append(out, '\n')
			case e == 't':
				out = append(out, '\t')
			case e == 'r' || e == 'b' || e == 'f' || e == '\n' || e == '\r':
			case e >= '0' && e <= '7':
				v := 0
				for k := 0; k < 3 && i < len(s) && s[i] >= '0' && s[i] <= '7'; k++ {
					v = v*8 + int(s[i]-'0')
					i++
				}
				i--
				out = append(out, byte(v))
			default:
				out = append(out, e)
			}
		default:
			out = append(out, c)
		}
	}
	return latin1(out), len(s)
}
