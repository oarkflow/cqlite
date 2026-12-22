package main

import (
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
)

func TestValidateListenerSecurity(t *testing.T) {
	tests := []struct {
		name      string
		addr      string
		auth      bool
		tls       bool
		wantError bool
	}{
		{name: "loopback without auth", addr: "127.0.0.1:8080"},
		{name: "localhost without auth", addr: "localhost:8080"},
		{name: "remote without auth", addr: "0.0.0.0:8080", wantError: true},
		{name: "remote without tls", addr: "10.0.0.4:8080", auth: true, wantError: true},
		{name: "remote secured", addr: "[2001:db8::1]:8080", auth: true, tls: true},
		{name: "bad address", addr: "bad", wantError: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := validateListenerSecurity(tt.addr, tt.auth, tt.tls)
			if (err != nil) != tt.wantError {
				t.Fatalf("validateListenerSecurity() error = %v, wantError %t", err, tt.wantError)
			}
		})
	}
}

func TestProtocolEnabled(t *testing.T) {
	for _, tt := range []struct {
		protocols, want string
		ok              bool
	}{
		{"binary,http", "http", true},
		{"pg", "postgres", true},
		{"http", "postgres", false},
	} {
		if got := protocolEnabled(tt.protocols, tt.want); got != tt.ok {
			t.Errorf("protocolEnabled(%q, %q) = %t, want %t", tt.protocols, tt.want, got, tt.ok)
		}
	}
}

func TestLoadSessionsAndResolveIdentity(t *testing.T) {
	path := filepath.Join(t.TempDir(), "sessions.json")
	if err := os.WriteFile(path, []byte(`{"sessions":[{"token":"user-secret","roles":["tenant"],"values":{"tenant_id":"acme"}}]}`), 0o600); err != nil {
		t.Fatal(err)
	}
	sessions, err := loadSessions(path)
	if err != nil {
		t.Fatal(err)
	}
	r := httptest.NewRequest("POST", "/query", nil)
	r.Header.Set("Authorization", "Bearer user-secret")
	cfg, err := sessionResolver(sessions)(r)
	if err != nil || cfg == nil || len(cfg.Roles) != 1 || cfg.Roles[0] != "tenant" || cfg.Values["tenant_id"] != "acme" {
		t.Fatalf("resolved session = %#v, error = %v", cfg, err)
	}
	r.Header.Set("Authorization", "Bearer unknown")
	if _, err := sessionResolver(sessions)(r); err == nil {
		t.Fatal("unknown token resolved successfully")
	}
}

func TestLoadSessionsRejectsUnsafeFilesAndAdminEntries(t *testing.T) {
	for _, tc := range []struct {
		name string
		body string
		mode os.FileMode
	}{
		{name: "world readable", body: `{"sessions":[{"token":"x"}]}`, mode: 0o644},
		{name: "admin in session list", body: `{"sessions":[{"token":"x","admin":true}]}`, mode: 0o600},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "sessions.json")
			if err := os.WriteFile(path, []byte(tc.body), tc.mode); err != nil {
				t.Fatal(err)
			}
			if _, err := loadSessions(path); err == nil {
				t.Fatal("loadSessions succeeded")
			}
		})
	}
}
