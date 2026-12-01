package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
)

func TestDAVMobileSubmountColdStartAndRestore(t *testing.T) {
	d, in := asyncFixture(t)
	var scans atomic.Int32
	var replace atomic.Bool
	api := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Parent string `json:"parentFileId"`
		}
		if r.URL.Path != "/file/list" || json.NewDecoder(r.Body).Decode(&req) != nil {
			t.Errorf("unexpected mobile request %s", r.URL.Path)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		items := []map[string]any{}
		add := func(id, name, kind string) {
			items = append(items, map[string]any{"fileId": id, "name": name, "type": kind, "size": 1})
		}
		switch req.Parent {
		case "/":
			add("elsewhere", "sibling", "folder")
			add("p", "parent", "folder")
		case "elsewhere":
			scans.Add(1)
			add("outside", "outside.txt", "file")
		case "p":
			id := "chosen"
			if replace.Load() {
				id = "replacement"
			}
			add(id, "published", "folder")
		case "chosen":
			add("inside", "inside.txt", "file")
		case "replacement":
			t.Error("looked inside the same-name replacement")
		default:
			t.Errorf("unrecognized parent %q", req.Parent)
		}
		respondJSON(w, 200, map[string]any{"success": true, "code": "0", "data": map[string]any{"items": items}})
	}))
	t.Cleanup(api.Close)
	a := guiAccount{Key: "mobile", Provider: "mobile", Root: "/", credentials: map[string]any{
		"user_id": "fixture", "mobile_web_host": api.URL, "mobile_web_token": "website",
		"token": "bound", "mobile_app_id": "app", "mobile_app_secret": "secret",
	}}
	d.app.accounts[a.Key] = a
	const configured = "channel0:chosen"
	in.Mounts = []davMountInput{{Account: a.Key, Alias: "sub", Root: configured, Writable: true}}
	if _, err := d.Start(t.Context(), in); err != nil {
		t.Fatal(err)
	}
	awaitLoads(t, d, func(s map[string]davLoadState) bool { return s[a.Key].State == "mounted" })
	url := fmt.Sprintf("http://127.0.0.1:%d", in.Port)
	checkMount := func(mgr *davManager) {
		t.Helper()
		body := string(wantDAV(t, url, "PROPFIND", "/sub/", "", 207, map[string]string{"Depth": "1"}))
		if !strings.Contains(body, "inside.txt") || strings.Contains(body, "sibling") {
			t.Fatalf("wrong WebDAV root: %s", body)
		}
		wantDAV(t, url, "PROPFIND", "/sub/outside.txt", "", 404, map[string]string{"Depth": "0"})
		cfg, err := readDAVConfig(filepath.Join(mgr.app.data, "webdav.json"))
		if err != nil || len(cfg.Mounts) != 1 {
			t.Fatalf("saved mounts: %+v, %v", cfg.Mounts, err)
		}
		saved := cfg.Mounts[0]
		if saved.Root != configured || saved.MobileRoot == nil || saved.MobileRoot.Channel != mobileWebChannel ||
			saved.MobileRoot.NativeID != "chosen" || !reflect.DeepEqual(saved.MobileRoot.Path, []string{"parent", "published"}) {
			t.Fatalf("missing verified mount root: %+v", saved)
		}
	}
	checkMount(d)
	if scans.Load() == 0 {
		t.Fatal("cold discovery did not run")
	}
	reader, _, err := d.app.guiReadDrive(a.Key, nil)
	if err != nil {
		t.Fatal(err)
	}
	list, err := reader.List(t.Context(), "/")
	if err != nil || len(list) != 2 {
		t.Fatalf("GUI account root unavailable: %v %v", list, err)
	}
	d.Stop()
	before := scans.Load()
	fresh := newDAVManager(d.app)
	d.app.dav = fresh
	t.Cleanup(fresh.Stop)
	fresh.AutoStart(t.Context())
	awaitLoads(t, fresh, func(s map[string]davLoadState) bool { return s[a.Key].State == "mounted" })
	checkMount(fresh)
	if scans.Load() != before {
		t.Fatal("restart searched unrelated directories")
	}
	fresh.Stop()

	replace.Store(true)
	// A normal settings submission must preserve the saved proof too.
	if _, err := fresh.Start(context.Background(), in); err != nil {
		t.Fatal(err)
	}
	awaitLoads(t, fresh, func(s map[string]davLoadState) bool { return s[a.Key].State == "failed" })
	if len(fresh.fs.mountSnapshot()) != 0 || scans.Load() != before {
		t.Fatal("a replaced root was published or silently rediscovered")
	}
}

func TestDAVMobileNativeSubmountKeepsIdentityWhenLoginChannelsChange(t *testing.T) {
	api := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Parent string `json:"parentFileId"`
		}
		if r.URL.Path != "/file/list" || json.NewDecoder(r.Body).Decode(&req) != nil {
			t.Errorf("unexpected endpoint: %s", r.URL.Path)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		items := []any{map[string]any{"fileId": "dir", "type": "folder", "name": "selected"}}
		if req.Parent == "dir" {
			items = []any{map[string]any{"fileId": "f", "type": "file", "name": "file.txt", "size": 1}}
		}
		respondJSON(w, 200, map[string]any{"success": true, "data": map[string]any{"items": items}})
	}))
	defer api.Close()
	web := &mobileWebDrive{host: api.URL, http: api.Client()}
	m := &davMount{drive: web, Root: "dir"}
	proof, err := prepareMobileSubmount(t.Context(), m, nil)
	if err != nil || proof == nil || !proof.NativeIDs || proof.Channel != mobileWebChannel {
		t.Fatalf("single-API root lost native IDs: proof=%+v, err=%v", proof, err)
	}
	checkNativeMount := func() {
		t.Helper()
		items, err := m.drive.List(t.Context(), m.Root)
		if err != nil || len(items) != 1 || items[0].ID != "f" || items[0].channelParent == nil {
			t.Fatalf("native ID or parent evidence lost: %+v, %v", items, err)
		}
		if _, err := m.drive.List(t.Context(), "/"); err == nil {
			t.Fatal("legacy ID mount exposed the account root")
		}
		o := &davOverwrite{mount: m, record: overwriteRecord{Original: overwriteObject{ID: "f"}, Mount: mountForOverwrite(m)}}
		if err := o.bindChannel(false); err != nil || o.channel == nil {
			t.Fatal("legacy native journal could not bind to original channel", err)
		}
	}
	checkNativeMount()
	m.drive = &mobileDAVDrive{}
	if _, err := prepareMobileSubmount(t.Context(), m, proof); err == nil {
		t.Fatal("bare ID was rebound to a different login channel")
	}
	m.drive = &cloudChannelDrive{channels: mobileChannels(web, &mobileDAVDrive{})}
	if _, err := prepareMobileSubmount(t.Context(), m, proof); err != nil {
		t.Fatalf("existing native namespace not retained after adding a channel: %v", err)
	}
	checkNativeMount()
}

func TestDAVMobileSubmountRetriesWhileOpenListServesReads(t *testing.T) {
	d, in := asyncFixture(t)
	var offline atomic.Bool
	offline.Store(true)
	api := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if offline.Load() {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		var req struct {
			Parent string `json:"parentFileId"`
		}
		if r.URL.Path != "/file/list" || json.NewDecoder(r.Body).Decode(&req) != nil {
			t.Errorf("unexpected mobile request %s", r.URL.Path)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		items := []map[string]any{{"fileId": "dir", "type": "folder", "name": "sub"}}
		if req.Parent == "dir" {
			items = []map[string]any{{"fileId": "n", "type": "file", "name": "native.txt", "size": 1}}
		}
		respondJSON(w, 200, map[string]any{"success": true, "data": map[string]any{"items": items}})
	}))
	t.Cleanup(api.Close)
	a := guiAccount{Key: "mobile", Provider: "mobile", Root: "/", credentials: map[string]any{"user_id": "test", "mobile_web_host": api.URL, "mobile_web_token": "fixture"}}
	d.app.accounts[a.Key] = a
	const root = "channel0:dir"
	in.Mounts = []davMountInput{{Account: a.Key, Alias: "sub", Root: root, Writable: true}}
	backupDrive := newFakeDAV(t)
	if _, err := backupDrive.Mkdir(t.Context(), "0", "backup-folder"); err != nil {
		t.Fatal(err)
	}
	backup, writes := newOpenListFixture(t, backupDrive)
	id := davIdentity(a)
	if err := d.app.saveOpenList(t.Context(), id+":sub", openListSaved{openListInput: backup.cfg, Verified: true, Identity: id + "\x00" + root}); err != nil {
		t.Fatal(err)
	}
	if _, err := d.Start(t.Context(), in); err != nil {
		t.Fatal(err)
	}
	awaitLoads(t, d, func(s map[string]davLoadState) bool { return s[a.Key].State == "mounted" && s[a.Key].Retry > 0 })
	url := fmt.Sprintf("http://127.0.0.1:%d", in.Port)
	body := wantDAV(t, url, "PROPFIND", "/sub/", "", 207, map[string]string{"Depth": "1"})
	if !strings.Contains(string(body), "backup-folder") {
		t.Fatalf("missing fallback listing: %s", body)
	}
	wantDAV(t, url, "MKCOL", "/sub/unverified", "", 403, nil)
	if writes.Load() != 0 {
		t.Fatal("fallback wrote through OpenList")
	}
	offline.Store(false)
	if err := d.retryMount(a.Key); err != nil {
		t.Fatal(err)
	}
	awaitLoads(t, d, func(s map[string]davLoadState) bool { return s[a.Key].State == "mounted" && s[a.Key].Retry == 0 })
	body = wantDAV(t, url, "PROPFIND", "/sub/", "", 207, map[string]string{"Depth": "1"})
	if !strings.Contains(string(body), "native.txt") || !d.fs.mountSnapshot()[0].Writable {
		t.Fatalf("native mount did not recover: %s", body)
	}
}

func TestDAVColdMobileSubmountRestoresItsOverwriteRecord(t *testing.T) {
	server, fs, web, bound := mobileOverwriteFixture(t, "/parent", true)
	m := fs.mounts[0]
	list, err := bound.List(t.Context(), bound.root)
	parent, findErr := uniqueNamedEntry(list, "parent")
	if err != nil || findErr != nil || parent == nil {
		t.Fatalf("fixture parent: %+v, %v, %v", parent, err, findErr)
	}
	m.Root = cloudChannelKey(1, parent.ID)
	proof, err := prepareMobileSubmount(t.Context(), m, nil)
	if err != nil {
		t.Fatal(err)
	}
	r := abortAfterMobileBackup(t, server, fs, web, bound, "/mobile")

	mount := &davMount{Alias: m.Alias, Root: m.Root, Identity: m.Identity, Provider: "mobile", Writable: true, drive: newMirroredOverwriteChannels(web, bound)}
	if _, err := prepareMobileSubmount(t.Context(), mount, proof); err != nil {
		t.Fatal(err)
	}
	next := &davFS{mounts: []*davMount{mount}, overwrites: openOverwriteJournal(fs.overwrites.dir)}
	done, err := next.recoverOverwrite(t.Context(), mount, r)
	if !done || err != nil || len(next.overwrites.pending()) != 0 || web.writes.Load() != 0 {
		t.Fatalf("recovery done=%v, err=%v, primary writes=%d", done, err, web.writes.Load())
	}
	f, err := next.OpenFile(t.Context(), "/mobile/target/original.txt", os.O_RDONLY, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	data, err := io.ReadAll(f)
	if err != nil || string(data) != "old" {
		t.Fatalf("restored %q: %v", data, err)
	}
}

func TestDAVSavingOversizedMountProofPreservesReadableConfig(t *testing.T) {
	file := filepath.Join(t.TempDir(), "webdav.json")
	before := davSavedConfig{Port: 4321}
	if err := writeDAVConfig(file, before); err != nil {
		t.Fatal(err)
	}
	next := before
	next.Mounts = []davSavedMount{{Alias: "sub", Root: "id", Identity: "account", MobileRoot: &mobileMountRootProof{
		Channel: mobileWebChannel, NativeID: "id", Path: []string{strings.Repeat("x", maxDAVConfigBytes)},
	}}}
	if err := writeDAVConfig(file, next); err == nil {
		t.Fatal("stored a config larger than the read limit")
	}
	after, err := readDAVConfig(file)
	if err != nil || !sameDAVConfig(before, after) {
		t.Fatalf("previous configuration changed: %v", err)
	}
}
