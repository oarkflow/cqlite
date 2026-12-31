package governance

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	cqlite "github.com/oarkflow/cqlite"
	"github.com/oarkflow/cqlite/auth"
	"github.com/oarkflow/cqlite/keys"
	"github.com/oarkflow/cqlite/kv"
)

func newStore(t *testing.T) *Store {
	t.Helper()
	db, err := kv.Open(t.TempDir(), kv.Options{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	s, err := New(db)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func TestDetectAndRedact(t *testing.T) {
	text := "mail a.b@example.com card 4111 1111 1111 1111 ssn 536-90-4399 iban GB82 WEST 1234 5698 7654 32 ip 10.1.2.3 tel +44 20 7946 0958"
	got := map[string]bool{}
	for _, f := range Detect(text) {
		got[f.Kind] = true
	}
	for _, k := range []string{"email", "card", "ssn", "iban", "ip", "phone"} {
		if !got[k] {
			t.Error("missed", k)
		}
	}
	if len(Detect("order 4111 1111 1111 1112, part 000-12-3456, version 1.2.3")) != 0 {
		t.Error("false positive", Detect("order 4111 1111 1111 1112, part 000-12-3456, version 1.2.3"))
	}
	if out := Redact("to a@b.io from c@d.io", MaskRedact); out != "to [REDACTED] from [REDACTED]" {
		t.Error(out)
	}
	if MaskValue(MaskPartial, "4111111111111111") != "************1111" {
		t.Error("partial")
	}
}

type allowAll struct{}

func (allowAll) Authorize(context.Context, auth.Principal, string, string) error { return nil }

func TestRulesLabelsAndRecords(t *testing.T) {
	s := newStore(t)
	ctx := context.Background()
	now := time.Now()
	s.now = func() time.Time { return now }
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	must(s.Label("sql/patients", Labels{Level: Confidential, Tags: []string{"health"}, Regions: []string{"eu"}}))
	l, err := s.Classify("sql/patients/contact", "ann@example.com")
	must(err)
	l, err = s.LabelsOf("sql/patients/contact")
	must(err)
	if l.Level != Confidential || len(l.Tags) != 3 {
		t.Fatal(l)
	}
	must(s.ImportPack("hipaa"))
	must(s.ImportPack("gdpr"))
	must(s.ImportPack("pci"))
	alerts := make(chan Violation, 8)
	s.OnViolation(time.Hour, func(v Violation) { alerts <- v })
	a := s.Authorizer(allowAll{})
	nurse := auth.Principal{ID: "nia", Roles: []string{"clinician"}}
	clerk := auth.Principal{ID: "carl", Roles: []string{"clerk"}}
	must(a.Authorize(ctx, nurse, "sql:query", "sql/patients"))
	for range 3 {
		if err := a.Authorize(ctx, clerk, "sql:query", "sql/patients"); !errors.Is(err, auth.ErrDenied) || !errors.Is(err, ErrBlocked) {
			t.Fatal(err)
		}
	}
	must(a.Authorize(ctx, clerk, "sql:query", "sql/menu"))
	<-alerts
	select {
	case v := <-alerts:
		t.Fatal("alert not rate limited", v)
	case <-time.After(20 * time.Millisecond):
	}
	if _, err := s.RequestBreakGlass("carl", "sql/patients", " ", time.Hour); err == nil {
		t.Fatal("no reason given")
	}
	g, err := s.RequestBreakGlass("carl", "sql/patients", "patient collapsed", time.Hour)
	must(err)
	if a.Authorize(ctx, clerk, "sql:query", "sql/patients") == nil {
		t.Fatal("a request alone granted access")
	}
	if _, err := s.ApproveBreakGlass(g.ID, "carl"); !errors.Is(err, ErrBlocked) {
		t.Fatal("approved own request", err)
	}
	_, err = s.ApproveBreakGlass(g.ID, "nia")
	must(err)
	must(a.Authorize(ctx, clerk, "sql:query", "sql/patients"))
	now = now.Add(2 * time.Hour)
	if a.Authorize(ctx, clerk, "sql:query", "sql/patients") == nil {
		t.Fatal("break-glass did not expire")
	}

	if err := s.CheckResidency("sql/patients/contact", "us"); !errors.Is(err, ErrResidency) {
		t.Fatal(err)
	}
	must(s.CheckResidency("sql/patients", "eu"))

	if err := s.Require("ann", "marketing"); !errors.Is(err, ErrNoConsent) {
		t.Fatal(err)
	}
	must(s.Grant("ann", "marketing", "signup form", now.Add(time.Hour)))
	must(s.Require("ann", "marketing"))
	must(s.Withdraw("ann", "marketing"))
	if s.Require("ann", "marketing") == nil {
		t.Fatal("withdrawn consent holds")
	}

	must(s.Derived("s3/report", "aggregate", "sql/patients"))
	must(s.Derived("s3/deck", "render", "s3/report"))
	steps, err := s.Lineage("s3/deck")
	must(err)
	if len(steps) != 2 {
		t.Fatal(steps)
	}
	b, err := s.ReportBreach("laptop", 12, now.Add(-80*time.Hour))
	must(err)
	r, err := s.Report()
	must(err)
	if len(r.Overdue) != 1 || r.Violations == 0 {
		t.Fatal(r.Overdue, r.Violations)
	}
	must(s.MarkNotified(b.ID, now))
}

type fakeSource struct {
	items    []Item
	disposed []string
}

func (f *fakeSource) Items(context.Context, string) ([]Item, error) { return f.items, nil }
func (f *fakeSource) Dispose(_ context.Context, it Item, _ bool) error {
	f.disposed = append(f.disposed, it.Resource)
	return nil
}

func TestScheduleHonoursHolds(t *testing.T) {
	s := newStore(t)
	old := time.Now().Add(-48 * time.Hour)
	src := &fakeSource{items: []Item{{"s3/logs/a", old}, {"s3/logs/case/b", old}, {"s3/logs/new", time.Now()}}}
	s.PutSchedule(Schedule{Name: "logs", Prefix: "s3/logs", After: 24 * time.Hour})
	s.PlaceHold("s3/logs/case", "litigation")
	d, err := s.Run(context.Background(), src)
	if err != nil || len(src.disposed) != 1 || src.disposed[0] != "s3/logs/a" || len(d.Held) != 1 {
		t.Fatal(d, src.disposed, err)
	}
}

// Erasing a subject must leave nothing readable on disk, history included.
func TestEraseLeavesNoPlaintext(t *testing.T) {
	s := newStore(t)
	ctx := context.Background()
	dir := t.TempDir()
	ring, err := keys.Open(filepath.Join(dir, "ring"), make([]byte, 32))
	if err != nil {
		t.Fatal(err)
	}
	vault := &Vault{ring}
	database, err := cqlite.Open(filepath.Join(dir, "db"), cqlite.Options{})
	if err != nil {
		t.Fatal(err)
	}
	exec := func(q string, args ...any) {
		t.Helper()
		if _, err := database.Exec(ctx, q, args...); err != nil {
			t.Fatal(err)
		}
	}
	const secret = "diagnosis-zebra-pox-7781"
	sealed, err := vault.Seal("ann", "diagnosis", []byte(secret))
	if err != nil {
		t.Fatal(err)
	}
	exec("CREATE TABLE p (id INTEGER PRIMARY KEY, subject TEXT, diagnosis BLOB)")
	exec("INSERT INTO p VALUES (1, 'ann', ?)", sealed)
	exec("UPDATE p SET diagnosis = diagnosis WHERE id = 1")
	cert, err := s.Erase(ctx, "ann", vault, Eraser{"sql", func(ctx context.Context, subject string) (int, error) {
		res, err := database.Exec(ctx, "DELETE FROM p WHERE subject = ?", subject)
		return int(res.RowsAffected), err
	}})
	if err != nil || !cert.Complete || !cert.KeyDestroyed || cert.Removed["sql"] != 1 {
		t.Fatal(cert, err)
	}
	if _, err := vault.Open("ann", "diagnosis", sealed); !errors.Is(err, keys.ErrNoKey) {
		t.Fatal("still readable", err)
	}
	if err := database.Close(); err != nil {
		t.Fatal(err)
	}
	scanned := 0
	filepath.WalkDir(dir, func(path string, d os.DirEntry, err error) error {
		if err == nil && d.Type().IsRegular() {
			raw, _ := os.ReadFile(path)
			scanned++
			if bytes.Contains(raw, []byte(secret)) {
				t.Error("plaintext in", path)
			}
		}
		return nil
	})
	if scanned < 2 {
		t.Fatal("nothing scanned")
	}

	s.PlaceHold("subject/bo", "court order")
	if _, err := s.Erase(ctx, "bo", vault); !errors.Is(err, ErrHeld) {
		t.Fatal(err)
	}
}
