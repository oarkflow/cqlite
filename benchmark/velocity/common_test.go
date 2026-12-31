package velocitybench

// Side-by-side benchmarks of cQlite against Velocity (v1 root and v2 plugins).
//
// Durability is matched by what the code actually calls on macOS:
//
//	powerloss  F_FULLFSYNC per write (os.File.Sync)
//	fsync      fsync/fdatasync per write
//	nosync     no sync per write

import (
	"context"
	"fmt"
	"io"
	"log"
	"math/rand"
	"os"
	"testing"

	"github.com/oarkflow/velocity/v2/api"
	"github.com/oarkflow/velocity/v2/kernel"
	"github.com/oarkflow/velocity/v2/plugins/compliance"
	cryptofips "github.com/oarkflow/velocity/v2/plugins/crypto-fips"
	"github.com/oarkflow/velocity/v2/plugins/kv"
	"github.com/oarkflow/velocity/v2/plugins/object"
	"github.com/oarkflow/velocity/v2/plugins/search"
	"github.com/oarkflow/velocity/v2/plugins/secret"
	vsql "github.com/oarkflow/velocity/v2/plugins/sql"
	storagelsm "github.com/oarkflow/velocity/v2/plugins/storage-lsm"
)

const (
	powerloss = "powerloss"
	fsync     = "fsync"
	nosync    = "nosync"
)

var ctx = context.Background()

func TestMain(m *testing.M) {
	log.SetOutput(io.Discard)
	os.Exit(m.Run())
}

func must(tb testing.TB, err error) {
	tb.Helper()
	if err != nil {
		tb.Fatal(err)
	}
}

// bootV2 boots the v2 kernel the way velocityd does.
func bootV2(tb testing.TB, dir, class string, extra ...string) *kernel.Kernel {
	tb.Helper()
	lsmCfg := map[string]any{"dir": dir, "always_sync": class != nosync}
	switch class {
	case fsync:
		lsmCfg["fsync_mode"] = "posix"
	default:
		lsmCfg["fsync_mode"] = "full"
	}
	specs := []kernel.PluginSpec{
		{Name: "storage-lsm", Enabled: true, Config: lsmCfg},
		{Name: "kv", Enabled: true},
	}
	all := []api.Plugin{storagelsm.New(), kv.New("storage-lsm")}
	for _, name := range extra {
		spec := kernel.PluginSpec{Name: name, Enabled: true, Config: map[string]any{}}
		switch name {
		case "sql":
			all = append(all, vsql.NewPlugin("kv"))
		case "object":
			all = append(all, object.New("storage-lsm"))
		case "search":
			spec.Config["vector_dimension"] = vecDim
			all = append(all, search.NewPlugin("kv"))
		case "secret":
			all = append(all, secret.NewPlugin("storage-lsm", "crypto-fips"))
		case "crypto-fips":
			spec.Config["key"] = "MDEyMzQ1Njc4OWFiY2RlZjAxMjM0NTY3ODlhYmNkZWY="
			all = append(all, cryptofips.New())
		case "compliance":
			all = append(all, compliance.NewPlugin("storage-lsm"))
		default:
			tb.Fatalf("unknown plugin %s", name)
		}
		specs = append(specs, spec)
	}
	manifest := kernel.Manifest{Plugins: specs}
	k := kernel.New(manifest)
	must(tb, k.Boot(ctx, all, manifest.Enabled()))
	return k
}

func lookup[T any](tb testing.TB, k *kernel.Kernel, name string) T {
	tb.Helper()
	svc, ok := k.Registry().Lookup(name)
	if !ok {
		tb.Fatalf("service %s not registered", name)
	}
	return svc.(T)
}

func key(i int) []byte { return []byte(fmt.Sprintf("user:%08d", i)) }

func value(i, n int) []byte {
	v := make([]byte, n)
	rand.New(rand.NewSource(int64(i))).Read(v)
	return v
}
