package main

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
)

func TestDAVAuthDiagnosticsStayLocal(t *testing.T) {
	server, _, _ := testDAVService(t, false)
	svc := server.Config.Handler.(*davService)
	log := &runtimeLog{closed: true}
	svc.manager = &davManager{app: &guiApp{runLog: log}}
	wrong := httptest.NewRequest("PROPFIND", "/dav/", nil)
	wrong.SetBasicAuth("synthetic-user", "synthetic-password")
	for _, tc := range []struct{ auth, diagnostic string }{
		{"", "未发送认证"},
		{"Basic malformed-credential", "有效的 HTTP Basic"},
		{wrong.Header.Get("Authorization"), "用户名或密码不匹配"},
	} {
		req := httptest.NewRequest("PROPFIND", "/dav/", nil)
		if tc.auth != "" {
			req.Header.Set("Authorization", tc.auth)
		}
		w := httptest.NewRecorder()
		svc.ServeHTTP(w, req)
		if w.Code != 401 || !strings.HasPrefix(w.Header().Get("WWW-Authenticate"), "Basic ") ||
			w.Body.String() != "需要 WebDAV 用户名和密码\n" {
			t.Fatal("client challenge changed")
		}
		activity := svc.manager.activity
		if len(activity) == 0 || !strings.Contains(activity[len(activity)-1].Error, tc.diagnostic) {
			t.Fatal("missing local diagnostic", tc.diagnostic)
		}
		if len(log.entries) == 0 || !strings.Contains(log.entries[len(log.entries)-1].Error, tc.diagnostic) {
			t.Fatal("missing log diagnostic", tc.diagnostic)
		}
		records := fmt.Sprint(activity, log.entries)
		for _, secret := range []string{"synthetic-user", "synthetic-password", tc.auth} {
			if secret != "" && strings.Contains(records, secret) {
				t.Fatal("request credentials leaked into diagnostics")
			}
		}
	}
}

func TestDAVRestartOnlyPublishesUsableCredentials(t *testing.T) {
	d, in := asyncFixture(t)
	in.Password = ""
	active, err := d.Start(t.Context(), in)
	if err != nil {
		t.Fatal(err)
	}
	password := active["generated_password"].(string)
	if password == "" {
		t.Fatal("generated password missing")
	}
	for _, path := range []string{"/dav", "/dav/"} {
		r, err := http.NewRequestWithContext(t.Context(), "PROPFIND", fmt.Sprintf("http://127.0.0.1:%d%s", in.Port, path), nil)
		if err != nil {
			t.Fatal(err)
		}
		r.Header.Set("Depth", "1")
		r.SetBasicAuth(in.Username, password)
		resp, err := http.DefaultClient.Do(r)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		if resp.StatusCode != http.StatusMultiStatus {
			t.Fatalf("%s returned %d with advertised credentials", path, resp.StatusCode)
		}
	}
	d.Stop()
	// Simulate a config assembled from two revisions. The verifier is
	// authoritative; a stale encrypted password must never reach the form.
	file := filepath.Join(d.app.data, "webdav.json")
	cfg, err := readDAVConfig(file)
	if err != nil {
		t.Fatal(err)
	}
	other := in
	other.Password = "another-credential"
	updated, _, err := prepareDAVSettings(&other, cfg)
	if err != nil {
		t.Fatal(err)
	}
	updated.GeneratedPassword = cfg.GeneratedPassword
	if err := writeDAVConfig(file, *updated); err != nil {
		t.Fatal(err)
	}
	next, err := d.Start(t.Context(), in)
	if err != nil {
		t.Fatal(err)
	}
	if next["generated_password"] != "" || !next["has_password"].(bool) || next["generation"] == active["generation"] {
		t.Fatal("stale credentials published after restart")
	}
}
