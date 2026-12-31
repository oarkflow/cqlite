//go:build unix

package secretrun

import (
	"context"
	"errors"
	"strings"
	"testing"
)

func TestRun(t *testing.T) {
	t.Setenv("PARENT_SECRET", "nope")
	var out strings.Builder
	r := Runner{Allow: []string{"/usr/bin/env"}, Stdout: &out}
	if err := r.Run(context.Background(), map[string]string{"DB_PASSWORD": "s3cret; rm -rf /"}, "/usr/bin/env"); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(out.String(), "DB_PASSWORD=s3cret; rm -rf /\n") || strings.Contains(out.String(), "PARENT_SECRET") {
		t.Fatal(out.String())
	}
	for _, program := range []string{"/bin/sh", "env", "/usr/bin/../bin/sh"} {
		if err := r.Run(context.Background(), nil, program); !errors.Is(err, ErrNotAllowed) {
			t.Fatal(program, err)
		}
	}
	if err := r.Run(context.Background(), map[string]string{"LD_PRELOAD": "x"}, "/usr/bin/env"); err == nil {
		t.Fatal("loader variable accepted")
	}
}
