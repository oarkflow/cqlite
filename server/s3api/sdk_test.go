package s3api

import (
	"os"
	"os/exec"
	"path/filepath"
	"testing"
)

// TestSDKs runs the TypeScript and Python SDK test scripts against this
// server (signing vector + live put/get/list/presign/delete round-trip),
// skipping a language whose runtime is absent.
func TestSDKs(t *testing.T) {
	ts := newAdminTestServer(t, nil)
	defer ts.admin.Close()
	sdkDir := filepath.Join("..", "..", "sdk")
	env := append(os.Environ(),
		"CQLITE_ENDPOINT="+ts.srv.URL,
		"CQLITE_ACCESS_KEY="+testAccess,
		"CQLITE_SECRET_KEY="+testSecret,
	)
	if node, err := exec.LookPath("node"); err == nil {
		cmd := exec.Command(node, filepath.Join(sdkDir, "typescript", "test.mjs"))
		cmd.Env = env
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("typescript SDK: %v\n%s", err, out)
		} else {
			t.Logf("typescript SDK:\n%s", out)
		}
	} else {
		t.Log("node absent, skipping typescript SDK")
	}
	if py, err := exec.LookPath("python3"); err == nil {
		cmd := exec.Command(py, filepath.Join(sdkDir, "python", "test_cqlite_storage.py"))
		cmd.Env = env
		cmd.Dir = filepath.Join(sdkDir, "python")
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("python SDK: %v\n%s", err, out)
		} else {
			t.Logf("python SDK:\n%s", out)
		}
	} else {
		t.Log("python3 absent, skipping python SDK")
	}
}
