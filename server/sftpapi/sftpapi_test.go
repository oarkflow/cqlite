package sftpapi

import (
	"bytes"
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	"github.com/oarkflow/cqlite/objectstore"
)

// runSFTP runs the real OpenSSH sftp client against addr, feeding it batch
// commands on stdin and answering the password prompt via SSH_ASKPASS.
// (sftp -b batch mode implies BatchMode=yes, which disables password
// prompting entirely, so stdin is the way to batch with password auth.)
func runSFTP(t *testing.T, addr, password, batch string) (string, error) {
	t.Helper()
	sftpPath, err := exec.LookPath("sftp")
	if err != nil {
		t.Skip("sftp binary not available")
	}
	dir := t.TempDir()
	askpass := filepath.Join(dir, "askpass.sh")
	script := "#!/bin/sh\nprintf '%s\\n' \"$SFTP_TEST_PASSWORD\"\n"
	if err := os.WriteFile(askpass, []byte(script), 0o700); err != nil {
		t.Fatal(err)
	}
	host, portStr, err := splitHostPort(addr)
	if err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command(sftpPath,
		"-oStrictHostKeyChecking=no",
		"-oUserKnownHostsFile=/dev/null",
		"-oPreferredAuthentications=password",
		"-oPubkeyAuthentication=no",
		"-oNumberOfPasswordPrompts=1",
		"-oConnectTimeout=10",
		"-P", strconv.Itoa(portStr),
		"tester@"+host,
	)
	cmd.Stdin = strings.NewReader(batch + "quit\n")
	cmd.Env = append(os.Environ(),
		"SSH_ASKPASS="+askpass,
		"SSH_ASKPASS_REQUIRE=force",
		"DISPLAY=:0",
		"SFTP_TEST_PASSWORD="+password,
	)
	out, err := cmd.CombinedOutput()
	return string(out), err
}

func splitHostPort(addr string) (string, int, error) {
	i := strings.LastIndex(addr, ":")
	if i < 0 {
		return "", 0, fmt.Errorf("bad addr %q", addr)
	}
	port, err := strconv.Atoi(addr[i+1:])
	return addr[:i], port, err
}

func TestSFTPRealClient(t *testing.T) {
	if _, err := exec.LookPath("sftp"); err != nil {
		t.Skip("sftp binary not available")
	}
	store, err := objectstore.Open(t.TempDir(), objectstore.Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	srv, err := Listen(Config{Store: store, Bucket: "files", Password: "s3cret-pw"}, "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer srv.Close()
	addr := srv.Addr().String()

	work := t.TempDir()
	small := []byte("hello sftp\n")
	big := make([]byte, 3<<20)
	if _, err := rand.Read(big); err != nil {
		t.Fatal(err)
	}
	smallPath := filepath.Join(work, "small.txt")
	bigPath := filepath.Join(work, "big.bin")
	downPath := filepath.Join(work, "downloaded.bin")
	if err := os.WriteFile(smallPath, small, 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(bigPath, big, 0o644); err != nil {
		t.Fatal(err)
	}

	// Phase 1: put (small + 3MiB), ls, get, verify identical.
	batch := fmt.Sprintf("put %s small.txt\nput %s big.bin\nls -l\nget big.bin %s\n",
		smallPath, bigPath, downPath)
	out, err := runSFTP(t, addr, "s3cret-pw", batch)
	if err != nil {
		t.Fatalf("sftp phase1: %v\n%s", err, out)
	}
	if !strings.Contains(out, "small.txt") || !strings.Contains(out, "big.bin") {
		t.Fatalf("ls output missing files:\n%s", out)
	}
	down, err := os.ReadFile(downPath)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(down, big) {
		t.Fatalf("downloaded big.bin differs: %d vs %d bytes", len(down), len(big))
	}
	ctx := context.Background()
	obj, rc, err := store.GetObject(ctx, "files", "small.txt", "", 0, -1)
	if err != nil {
		t.Fatal(err)
	}
	got, _ := io.ReadAll(rc)
	rc.Close()
	if obj.Size != int64(len(small)) || !bytes.Equal(got, small) {
		t.Fatalf("stored small.txt = %q", got)
	}

	// Phase 2: rename, mkdir, put into dir, ls dir, rm, rmdir.
	batch = fmt.Sprintf("rename small.txt renamed.txt\nmkdir subdir\nput %s subdir/inner.txt\nls subdir\nrm subdir/inner.txt\nrmdir subdir\nls -l\n",
		smallPath)
	out, err = runSFTP(t, addr, "s3cret-pw", batch)
	if err != nil {
		t.Fatalf("sftp phase2: %v\n%s", err, out)
	}
	if !strings.Contains(out, "inner.txt") || !strings.Contains(out, "renamed.txt") {
		t.Fatalf("phase2 ls output:\n%s", out)
	}
	if _, err := store.HeadObject(ctx, "files", "renamed.txt", ""); err != nil {
		t.Fatalf("renamed.txt not in store: %v", err)
	}
	if _, err := store.HeadObject(ctx, "files", "small.txt", ""); !errors.Is(err, objectstore.ErrNoSuchKey) {
		t.Fatalf("small.txt should be gone, err=%v", err)
	}
	if _, err := store.HeadObject(ctx, "files", "subdir/", ""); !errors.Is(err, objectstore.ErrNoSuchKey) {
		t.Fatalf("subdir marker should be gone, err=%v", err)
	}

	// Phase 3: rm the rest.
	out, err = runSFTP(t, addr, "s3cret-pw", "rm renamed.txt\nrm big.bin\nls -l\n")
	if err != nil {
		t.Fatalf("sftp phase3: %v\n%s", err, out)
	}
	res, err := store.ListObjects(ctx, "files", objectstore.ListOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Objects) != 0 {
		t.Fatalf("bucket not empty after rm: %+v", res.Objects)
	}

	// Phase 4: append/resume upload (put -a sends only the tail beyond
	// the remote size), chmod (SETSTAT), directory rename.
	longPath := filepath.Join(work, "long.txt")
	if err := os.WriteFile(longPath, append(append([]byte{}, small...), small...), 0o644); err != nil {
		t.Fatal(err)
	}
	batch = fmt.Sprintf("put %s app.txt\nput -a %s app.txt\nchmod 600 app.txt\nmkdir olddir\nput %s olddir/x.txt\nrename olddir newdir\nls newdir\n",
		smallPath, longPath, smallPath)
	out, err = runSFTP(t, addr, "s3cret-pw", batch)
	if err != nil {
		t.Fatalf("sftp phase4: %v\n%s", err, out)
	}
	if !strings.Contains(out, "x.txt") {
		t.Fatalf("phase4 ls output:\n%s", out)
	}
	obj, err = store.HeadObject(ctx, "files", "app.txt", "")
	if err != nil {
		t.Fatal(err)
	}
	if obj.Size != int64(2*len(small)) {
		t.Fatalf("appended app.txt size = %d, want %d", obj.Size, 2*len(small))
	}
	if _, err := store.HeadObject(ctx, "files", "newdir/x.txt", ""); err != nil {
		t.Fatalf("newdir/x.txt after dir rename: %v", err)
	}

	// Wrong password must be rejected.
	out, err = runSFTP(t, addr, "wrong-password", "ls\n")
	if err == nil {
		t.Fatalf("wrong password accepted:\n%s", out)
	}
}

func TestListenValidation(t *testing.T) {
	if _, err := Listen(Config{Bucket: "x"}, "127.0.0.1:0"); err == nil {
		t.Fatal("nil store accepted")
	}
	store, err := objectstore.Open(t.TempDir(), objectstore.Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	if _, err := Listen(Config{Store: store}, "127.0.0.1:0"); err == nil {
		t.Fatal("empty bucket accepted")
	}
	srv, err := Listen(Config{Store: store, Bucket: "b"}, "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	if srv.HostPublicKey() == nil {
		t.Fatal("no host key generated")
	}
	if err := srv.Close(); err != nil {
		t.Fatal(err)
	}
	if err := srv.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}
}
