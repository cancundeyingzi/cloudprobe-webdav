package main

import (
	"context"
	"net/url"
	"strings"
	"testing"
	"time"

	"golang.org/x/net/webdav"
)

func lockAuditPath(t *testing.T, server, name string) string {
	t.Helper()
	const body = `<d:lockinfo xmlns:d="DAV:"><d:lockscope><d:exclusive/></d:lockscope><d:locktype><d:write/></d:locktype><d:owner>client</d:owner></d:lockinfo>`
	code, _, headers := davRequest(t, server, "LOCK", name, strings.NewReader(body), map[string]string{"Depth": "0", "Timeout": "Second-600"})
	token := headers.Get("Lock-Token")
	if code != 200 || token == "" {
		t.Fatalf("LOCK %s: %d, token=%q", name, code, token)
	}
	return token
}

func TestTreeMutationLockScope(t *testing.T) {
	const root = "/联通云盘-1/"
	for _, method := range []string{"COPY", "MOVE", "DELETE"} {
		t.Run(method, func(t *testing.T) {
			srv, _, fs := testDAVService(t, true)
			for _, dir := range []string{"source", "target"} {
				wantDAV(t, srv.URL, "MKCOL", root+dir, "", 201, nil)
				for _, file := range []string{"/a", "/b"} {
					wantDAV(t, srv.URL, "PUT", root+dir+file, dir, 201, nil)
				}
			}
			a, b := root+"target/a", root+"target/b"
			tokenA := lockAuditPath(t, srv.URL, a)
			tokenB := lockAuditPath(t, srv.URL, b)
			wantDAV(t, srv.URL, "PUT", a, "denied", 423, nil)
			headers := map[string]string{"Destination": "/dav" + root + "target", "Overwrite": "T"}
			src := root + "source"
			if method == "DELETE" {
				src = root + "target"
			}
			wantDAV(t, srv.URL, method, src, "", 423, headers)
			tag := func(name, token string) string {
				u, _ := url.Parse(srv.URL)
				u.Path = "/dav" + name
				return "<" + u.String() + "> (" + token + ")"
			}
			headers["If"] = tag(a, tokenA)
			wantDAV(t, srv.URL, method, src, "", 423, headers)
			headers["If"] = tag(b, tokenA)
			wantDAV(t, srv.URL, method, src, "", 412, headers)
			headers["If"] = tag(a, "Not "+tokenA)
			wantDAV(t, srv.URL, method, src, "", 412, headers)
			if got := wantDAV(t, srv.URL, "GET", a, "", 200, nil); string(got) != "target" || len(fs.overwrites.pending()) != 0 {
				t.Fatal("locked destination modified")
			}
			headers["If"] = tag(a, tokenA) + " " + tag(b, tokenB)
			wantDAV(t, srv.URL, method, src, "", 204, headers)
			if method == "DELETE" {
				wantDAV(t, srv.URL, "GET", a, "", 404, nil)
			} else if string(wantDAV(t, srv.URL, "GET", b, "", 200, nil)) != "source" {
				t.Fatal("new target not readable")
			}
		})
	}
}

func TestTreeCopySourceAndMoveIntermediateLocks(t *testing.T) {
	srv, d, fs := testDAVService(t, true)
	const root = "/联通云盘-1/"
	wantDAV(t, srv.URL, "MKCOL", root+"new", "", 201, nil)
	wantDAV(t, srv.URL, "PUT", root+"a", "v", 201, nil)
	token := lockAuditPath(t, srv.URL, root+"a")
	wantDAV(t, srv.URL, "COPY", root+"a", "", 201, map[string]string{"Destination": "/dav" + root + "b"})
	wantDAV(t, srv.URL, "MOVE", root+"a", "", 423, map[string]string{"Destination": "/dav" + root + "new/a"})
	wantDAV(t, srv.URL, "UNLOCK", root+"a", "", 204, map[string]string{"Lock-Token": token})
	ls := srv.Config.Handler.(*davService).handler.LockSystem
	mid, err := ls.Create(time.Now(), webdav.LockDetails{Root: root + "c", Duration: time.Minute, ZeroDepth: true})
	if err != nil {
		t.Fatal(err)
	}
	wantDAV(t, srv.URL, "MOVE", root+"a", "", 423, map[string]string{"Destination": "/dav" + root + "new/c"})
	if err := ls.Unlock(time.Now(), mid); err != nil {
		t.Fatal(err)
	}
	if items, err := d.List(context.Background(), "0"); err != nil || len(items) != 3 || len(fs.overwrites.pending()) != 0 {
		t.Fatal("blocked move altered directory")
	}
}

func TestBackgroundRecoveryRespectsDescendantLock(t *testing.T) {
	d, m, j, r := overwriteFixture(t, "COPY", overwriteBackedUp)
	ls := webdav.NewMemLS()
	fs := &davFS{mounts: []*davMount{m}, overwrites: j, locks: ls}
	if err := j.save(r, true); err != nil {
		t.Fatal(err)
	}
	token, err := ls.Create(time.Now(), webdav.LockDetails{Root: "/" + m.Alias + "/target/child", ZeroDepth: true, Duration: time.Minute})
	if err != nil {
		t.Fatal(err)
	}
	if ok, _ := fs.recoverOverwrite(t.Context(), m, r); ok || len(j.pending()) != 1 {
		t.Fatal("locked subtree was restored")
	}
	if err := ls.Unlock(time.Now(), token); err != nil {
		t.Fatal(err)
	}
	if ok, err := fs.recoverOverwrite(t.Context(), m, r); !ok || err != nil {
		t.Fatal(err)
	}
	items, _ := d.List(t.Context(), "0")
	if old, err := uniqueNamedEntry(items, "target"); err != nil || old == nil || old.ID != r.Original.ID {
		t.Fatal("old directory not restored")
	}
}
