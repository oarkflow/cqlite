package velocitybench

import (
	"os"
	"strings"
	"testing"
)

// keepTB hands out temp dirs that outlive the sub-benchmark that created them,
// so a preloaded engine can be shared by several sub-benchmarks.
type keepTB struct {
	testing.TB
	name string
}

func (k keepTB) TempDir() string {
	d, err := os.MkdirTemp("", "vb-"+strings.ReplaceAll(k.name, "/", "_"))
	must(k.TB, err)
	return d
}
