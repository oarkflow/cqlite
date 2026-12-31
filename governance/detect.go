package governance

import (
	"regexp"
	"strings"
	"unicode"
)

// Finding is a piece of personal data found in text.
type Finding struct {
	Kind       string // email, phone, card, ssn, ip, iban
	Start, End int
}

var detectors = []struct {
	kind  string
	re    *regexp.Regexp
	valid func(string) bool
}{
	{"email", regexp.MustCompile(`[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}`), nil},
	{"card", regexp.MustCompile(`\b\d(?:[ -]?\d){12,18}\b`), luhn},
	{"iban", regexp.MustCompile(`\b[A-Z]{2}\d{2}(?: ?[A-Z0-9]{4}){2,7}(?: ?[A-Z0-9]{1,4})?\b`), iban},
	{"ssn", regexp.MustCompile(`\b\d{3}-\d{2}-\d{4}\b`), func(v string) bool {
		return v[:3] != "000" && v[:3] != "666" && v[0] != '9' && v[4:6] != "00" && v[7:] != "0000"
	}},
	{"ip", regexp.MustCompile(`\b(?:(?:25[0-5]|2[0-4]\d|1?\d?\d)\.){3}(?:25[0-5]|2[0-4]\d|1?\d?\d)\b`), nil},
	{"phone", regexp.MustCompile(`\+\d[\d ().-]{7,18}\d|\(\d{3}\) ?\d{3}-\d{4}|\b\d{3}-\d{3}-\d{4}\b`), nil},
}

func digits(s string) string {
	return strings.Map(func(r rune) rune {
		if unicode.IsDigit(r) {
			return r
		}
		return -1
	}, s)
}

func luhn(s string) bool {
	d := digits(s)
	sum := 0
	for i := range len(d) {
		n := int(d[len(d)-1-i] - '0')
		if i%2 == 1 {
			if n *= 2; n > 9 {
				n -= 9
			}
		}
		sum += n
	}
	return len(d) >= 13 && len(d) <= 19 && sum%10 == 0
}

func iban(s string) bool {
	s = strings.ReplaceAll(s, " ", "")
	if len(s) < 15 || len(s) > 34 {
		return false
	}
	rem := 0
	for _, c := range s[4:] + s[:4] {
		switch {
		case c >= '0' && c <= '9':
			rem = (rem*10 + int(c-'0')) % 97
		case c >= 'A' && c <= 'Z':
			rem = (rem*100 + int(c-'A') + 10) % 97
		default:
			return false
		}
	}
	return rem == 1
}

// Detect finds personal data by pattern. It is a help for classification, not
// a guarantee: names, addresses and free-form identifiers are not found.
func Detect(text string) []Finding {
	var out []Finding
	taken := func(a, b int) bool {
		for _, f := range out {
			if a < f.End && f.Start < b {
				return true
			}
		}
		return false
	}
	for _, d := range detectors {
		for _, m := range d.re.FindAllStringIndex(text, -1) {
			if !taken(m[0], m[1]) && (d.valid == nil || d.valid(text[m[0]:m[1]])) {
				out = append(out, Finding{d.kind, m[0], m[1]})
			}
		}
	}
	return out
}

func levelOf(kind string) Level {
	switch kind {
	case "card", "ssn", "iban":
		return Restricted
	}
	return Confidential
}

// Masking strategies for values that do not come through SQL.
const (
	MaskFull    = "full"    // every character
	MaskPartial = "partial" // all but the last four
	MaskRedact  = "redact"  // replaced by [REDACTED]
)

// MaskValue hides a value; an unknown strategy redacts it.
func MaskValue(strategy, v string) string {
	r := []rune(v)
	switch strategy {
	case MaskFull:
		return strings.Repeat("*", len(r))
	case MaskPartial:
		if len(r) > 4 {
			return strings.Repeat("*", len(r)-4) + string(r[len(r)-4:])
		}
		return strings.Repeat("*", len(r))
	}
	return "[REDACTED]"
}

// Redact masks every finding in text.
func Redact(text, strategy string) string {
	findings := Detect(text)
	// Replace from the end so that earlier positions stay valid.
	for len(findings) > 0 {
		last := 0
		for i, f := range findings {
			if f.Start > findings[last].Start {
				last = i
			}
		}
		f := findings[last]
		text = text[:f.Start] + MaskValue(strategy, text[f.Start:f.End]) + text[f.End:]
		findings = append(findings[:last], findings[last+1:]...)
	}
	return text
}
