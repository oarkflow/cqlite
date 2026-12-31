// Package secretrun runs a permitted program with secrets in its environment,
// so that they need not be written to a file or a command line.
//
// The program receives the secrets and can do anything with them: allow only
// programs you trust with them. No server in this module uses this package.
package secretrun

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
)

var ErrNotAllowed = errors.New("secretrun: program is not on the allow list")

// Runner runs programs on its allow list.
type Runner struct {
	Allow []string // absolute paths
	// Env is the rest of the child's environment. The parent's is not passed
	// on, so that its own secrets do not leak.
	Env            []string
	Stdout, Stderr io.Writer
}

// Run starts program with args (no shell is involved) and the secrets as
// environment variables.
func (r Runner) Run(ctx context.Context, secrets map[string]string, program string, args ...string) error {
	if !filepath.IsAbs(program) || !slices.Contains(r.Allow, filepath.Clean(program)) {
		return fmt.Errorf("%w: %s", ErrNotAllowed, program)
	}
	env := slices.Clone(r.Env)
	if env == nil {
		env = []string{"PATH=" + os.Getenv("PATH")}
	}
	for name, v := range secrets {
		// Variables that make a loader or interpreter run other code.
		bad := name == "" || strings.ContainsAny(name, "=\x00") || strings.ContainsRune(v, 0) ||
			strings.HasPrefix(name, "LD_") || strings.HasPrefix(name, "DYLD_") ||
			slices.Contains([]string{"PATH", "BASH_ENV", "ENV", "IFS", "NODE_OPTIONS", "PYTHONPATH", "PERL5OPT", "RUBYOPT"}, name)
		if bad {
			return fmt.Errorf("secretrun: %q cannot be used as a variable", name)
		}
		env = append(env, name+"="+v)
	}
	cmd := exec.CommandContext(ctx, program, args...)
	cmd.Env, cmd.Stdout, cmd.Stderr = env, r.Stdout, r.Stderr
	return cmd.Run()
}
