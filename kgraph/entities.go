package kgraph

import (
	"context"
	"errors"
	"regexp"
	"slices"
	"strings"

	cqlite "github.com/oarkflow/cqlite"
)

// Mention is an entity found in text.
type Mention struct{ Kind, Name string }

// Entity is a resolved person, organization or identifier.
type Entity struct {
	ID         int64
	Kind, Name string
}

var (
	patterns = []struct {
		kind string
		re   *regexp.Regexp
	}{
		{"email", regexp.MustCompile(`[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}`)},
		{"money", regexp.MustCompile(`(?:USD|EUR|GBP|NPR|INR|\$|€|£) ?\d[\d,]*(?:\.\d+)?`)},
		{"date", regexp.MustCompile(`\b\d{4}-\d{2}-\d{2}\b`)},
		{"reference", regexp.MustCompile(`\b[A-Z]{2,6}-\d{2,}(?:-\d+)*\b`)},
		{"organization", regexp.MustCompile(`\b(?:[A-Z][\p{L}&'-]+ ){1,5}(?:Ltd|Limited|Inc|LLC|GmbH|Bank|Corporation|University|Hospital|Court|Ministry)\b`)},
		{"person", regexp.MustCompile(`\b(?:(?:Mr|Mrs|Ms|Dr|Prof|Justice)\.? )?\p{Lu}\p{Ll}+(?: \p{Lu}\.)?(?: \p{Lu}\p{Ll}+){1,2}\b`)},
	}
	honorific = regexp.MustCompile(`^(?:Mr|Mrs|Ms|Dr|Prof|Justice)\.? `)
	// Capitalized words that start sentences or name days are not people.
	notNames = map[string]bool{"The": true, "This": true, "That": true, "These": true, "On": true, "In": true,
		"At": true, "We": true, "Our": true, "Please": true, "Dear": true, "If": true, "For": true, "And": true}
)

// Entities finds mentions by rules.
func Entities(text string) []Mention {
	var out []Mention
	var taken [][2]int
	for _, p := range patterns {
		for _, m := range p.re.FindAllStringIndex(text, -1) {
			if slices.ContainsFunc(taken, func(t [2]int) bool { return m[0] < t[1] && t[0] < m[1] }) {
				continue
			}
			name := text[m[0]:m[1]]
			if p.kind == "person" || p.kind == "organization" {
				words := strings.Fields(name)
				for len(words) > 0 && notNames[words[0]] {
					words = words[1:]
				}
				name = strings.Join(words, " ")
				if len(words) < 2 {
					continue
				}
			}
			taken = append(taken, [2]int{m[0], m[1]})
			if mention := (Mention{p.kind, name}); !slices.Contains(out, mention) {
				out = append(out, mention)
			}
		}
	}
	return out
}

func normalize(m Mention) string {
	name := m.Name
	if m.Kind == "person" {
		name = honorific.ReplaceAllString(name, "")
	}
	return m.Kind + ":" + strings.ToLower(strings.Join(strings.Fields(strings.ReplaceAll(name, ".", "")), " "))
}

// similar says two different names may be the same person or organization:
// the same first and last word, or the same last word and first initial, or one
// letter apart.
func similar(a, b string) bool {
	x, y := strings.Fields(a), strings.Fields(b)
	if len(x) > 1 && len(y) > 1 && x[len(x)-1] == y[len(y)-1] &&
		(x[0] == y[0] || (len(x[0]) == 1 || len(y[0]) == 1) && x[0][0] == y[0][0]) {
		return true
	}
	if d := len(a) - len(b); d < -1 || d > 1 || len(a) < 6 {
		return false
	}
	i := 0
	for i < min(len(a), len(b)) && a[i] == b[i] {
		i++
	}
	k := 0
	for k < min(len(a), len(b))-i && a[len(a)-1-k] == b[len(b)-1-k] {
		k++
	}
	return i+k >= max(len(a), len(b))-1
}

// resolve returns the entity of a mention, adding it if new and proposing a
// merge with look-alikes. Look-alikes are never merged without approval.
func resolve(ctx context.Context, tx *cqlite.Tx, m Mention) (int64, error) {
	norm := normalize(m)
	rows, err := query(ctx, tx, `SELECT id FROM kg_entities WHERE norm = ?`, norm)
	if err != nil {
		return 0, err
	}
	if len(rows) > 0 {
		return num(rows[0][0]), nil
	}
	res, err := tx.Exec(ctx, `INSERT INTO kg_entities (kind, name, norm) VALUES (?, ?, ?)`, m.Kind, m.Name, norm)
	if err != nil {
		return 0, err
	}
	id := res.LastInsertID
	if m.Kind != "person" && m.Kind != "organization" {
		return id, nil
	}
	others, err := query(ctx, tx, `SELECT id, norm FROM kg_entities WHERE kind = ? AND id <> ?`, m.Kind, id)
	if err != nil {
		return 0, err
	}
	prefix := len(m.Kind) + 1
	for _, o := range others {
		if similar(norm[prefix:], str(o[1])[prefix:]) {
			if _, err := tx.Exec(ctx, `INSERT OR IGNORE INTO kg_proposals (a, b, status) VALUES (?, ?, 'open')`, num(o[0]), id); err != nil {
				return 0, err
			}
		}
	}
	return id, nil
}

// entity follows merges to the surviving entity.
func (g *Graph) entity(ctx context.Context, id int64) (Entity, error) {
	for range 32 {
		rows, err := query(ctx, g.db, `SELECT kind, name, merged_into FROM kg_entities WHERE id = ?`, id)
		if err != nil || len(rows) == 0 {
			return Entity{}, errors.Join(err, errors.New("kgraph: unknown entity"))
		}
		if next := num(rows[0][2]); next != 0 {
			id = next
			continue
		}
		return Entity{ID: id, Kind: str(rows[0][0]), Name: str(rows[0][1])}, nil
	}
	return Entity{}, errors.New("kgraph: merge cycle")
}

// Proposal suggests that two entities are one.
type Proposal struct {
	ID   int64
	A, B Entity
}

// Proposals lists those awaiting a decision.
func (g *Graph) Proposals(ctx context.Context) ([]Proposal, error) {
	g.mu.RLock()
	defer g.mu.RUnlock()
	rows, err := query(ctx, g.db, `SELECT id, a, b FROM kg_proposals WHERE status = 'open' ORDER BY id`)
	if err != nil {
		return nil, err
	}
	var out []Proposal
	for _, r := range rows {
		a, err := g.entity(ctx, num(r[1]))
		if err != nil {
			return nil, err
		}
		b, err := g.entity(ctx, num(r[2]))
		if err != nil {
			return nil, err
		}
		if a.ID != b.ID {
			out = append(out, Proposal{ID: num(r[0]), A: a, B: b})
		}
	}
	return out, nil
}

// Decide approves a proposal, merging B into A, or rejects it.
func (g *Graph) Decide(ctx context.Context, id int64, approve bool) error {
	g.mu.Lock()
	defer g.mu.Unlock()
	rows, err := query(ctx, g.db, `SELECT a, b FROM kg_proposals WHERE id = ? AND status = 'open'`, id)
	if err != nil || len(rows) == 0 {
		return errors.Join(err, errors.New("kgraph: no such open proposal"))
	}
	status := "rejected"
	if approve {
		a, err := g.entity(ctx, num(rows[0][0]))
		if err != nil {
			return err
		}
		b, err := g.entity(ctx, num(rows[0][1]))
		if err != nil {
			return err
		}
		if a.ID != b.ID {
			if _, err := g.db.Exec(ctx, `UPDATE kg_entities SET merged_into = ? WHERE id = ?`, a.ID, b.ID); err != nil {
				return err
			}
		}
		status = "approved"
	}
	_, err = g.db.Exec(ctx, `UPDATE kg_proposals SET status = ? WHERE id = ?`, status, id)
	return err
}

// Split undoes a merge: the entity stands on its own again.
func (g *Graph) Split(ctx context.Context, entity int64) error {
	g.mu.Lock()
	defer g.mu.Unlock()
	_, err := g.db.Exec(ctx, `UPDATE kg_entities SET merged_into = NULL WHERE id = ?`, entity)
	return err
}
