package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// Wopan changes updateTime on rename even though the same object ID and FID
// continue to address the same bytes.
type wopanFileRenameDrive struct {
	*fakeDAVDrive
	after func(davEntry, string) error
}

func (d *wopanFileRenameDrive) Move(ctx context.Context, it davEntry, parent, name string) error {
	if err := d.fakeDAVDrive.Move(ctx, it, parent, name); err != nil {
		return err
	}
	d.mu.Lock()
	current := d.entries[it.ID]
	current.Modified = current.Modified.Add(time.Minute)
	d.entries[it.ID] = current
	d.mu.Unlock()
	if d.after != nil {
		return d.after(it, name)
	}
	return nil
}

func TestWopanFileOverwriteAcceptsOnlyExpectedRenames(t *testing.T) {
	const root = "/联通云盘-1/"
	for _, tc := range []struct {
		mode, method string
		code         int
		pending      bool
	}{
		{"copy", "COPY", 204, false},
		{"move", "MOVE", 204, false},
		{"lost backup reply", "COPY", 204, false},
		{"lost move reply", "MOVE", 204, false},
		{"rollback", "COPY", 502, false},
		{"different backup FID", "COPY", 502, true},
		{"external change after backup", "MOVE", 502, true},
	} {
		t.Run(tc.mode, func(t *testing.T) {
			srv, d, fs := testDAVService(t, true)
			wantDAV(t, srv.URL, "PUT", root+"source", "new", 201, nil)
			wantDAV(t, srv.URL, "PUT", root+"target", "old", 201, nil)
			_, _, before := davRequest(t, srv.URL, "HEAD", root+"target", nil, nil)
			driver := &wopanFileRenameDrive{fakeDAVDrive: d}
			fs.mounts[0].drive = driver
			driver.after = func(it davEntry, name string) error {
				if strings.HasPrefix(name, "CloudProbe-backup-") {
					switch tc.mode {
					case "lost backup reply":
						return errors.New("backup reply lost")
					case "different backup FID":
						d.mu.Lock()
						entry := d.entries[it.ID]
						entry.FID = "external"
						d.entries[it.ID] = entry
						d.contents[it.ID] = []byte("ext")
						d.mu.Unlock()
					}
					return nil
				}
				if name == "target" && !strings.HasPrefix(it.Name, "CloudProbe-backup-") {
					pending := fs.overwrites.pending()
					if len(pending) != 1 {
						t.Errorf("pending transactions = %d, want 1", len(pending))
						return errors.New("no pending overwrite")
					}
					backupID := pending[0].Original.ID
					d.mu.Lock()
					defer d.mu.Unlock()
					entry := d.entries[backupID]
					if !pending[0].Original.matches(&entry) {
						t.Error("unverified backup before publication")
						return errors.New("backup ETag was not pinned")
					}
					switch tc.mode {
					case "external change after backup":
						entry.Modified = entry.Modified.Add(time.Minute)
						d.entries[backupID] = entry
					case "lost move reply":
						return errors.New("MOVE response lost")
					}
				}
				return nil
			}
			d.failUpload = tc.mode == "rollback"
			wantDAV(t, srv.URL, tc.method, root+"source", "", tc.code, map[string]string{"Destination": "/dav" + root + "target"})
			pending := fs.overwrites.pending()
			if tc.pending {
				if len(pending) != 1 {
					t.Fatalf("pending=%d", len(pending))
				}
				want := "old"
				if tc.mode == "different backup FID" {
					want = "ext"
				}
				if got := wantDAV(t, srv.URL, "GET", root+pending[0].Backup, "", 200, nil); string(got) != want {
					t.Fatalf("unexpected backup: %q", got)
				}
				wantDAV(t, srv.URL, "PUT", root+"target", "x", 423, nil)
				return
			}
			if len(pending) != 0 {
				t.Fatal("verified operation still blocking writes")
			}
			want := "new"
			if tc.mode == "rollback" {
				want = "old"
			}
			if got := wantDAV(t, srv.URL, "GET", root+"target", "", 200, nil); string(got) != want {
				t.Fatalf("target=%q", got)
			}
			// Even a rollback to the same bytes retains the new HTTP validator.
			wantDAV(t, srv.URL, "HEAD", root+"target", "", 412, map[string]string{"If-Match": before.Get("ETag")})
			if tc.method == "MOVE" {
				wantDAV(t, srv.URL, "GET", root+"source", "", 404, nil)
			}
		})
	}
}

type editedFileBackupDrive struct{ *fakeDAVDrive }

func (d *editedFileBackupDrive) Upload(ctx context.Context, parent, name string, f *os.File) (davEntry, error) {
	e, err := d.fakeDAVDrive.Upload(ctx, parent, name, f)
	d.mu.Lock()
	defer d.mu.Unlock()
	for id, item := range d.entries {
		if strings.HasPrefix(item.Name, "CloudProbe-backup-") {
			item.Modified = item.Modified.Add(time.Minute)
			d.entries[id] = item
		}
	}
	return e, err
}

func TestWopanFileOverwriteChecksBackupAgainAfterCopyUpload(t *testing.T) {
	srv, d, fs := testDAVService(t, true)
	const root = "/联通云盘-1/"
	wantDAV(t, srv.URL, "PUT", root+"source", "new", 201, nil)
	wantDAV(t, srv.URL, "PUT", root+"target", "old", 201, nil)
	fs.mounts[0].drive = &editedFileBackupDrive{d}
	wantDAV(t, srv.URL, "COPY", root+"source", "", 409, map[string]string{"Destination": "/dav" + root + "target"})
	wantDAV(t, srv.URL, "GET", root+"target", "", 404, nil)
	pending := fs.overwrites.pending()
	if len(pending) != 1 || pending[0].Phase != overwriteBackedUp {
		t.Fatalf("backup changed during upload, pending = %+v", pending)
	}
	if got := wantDAV(t, srv.URL, "GET", root+pending[0].Backup, "", 200, nil); string(got) != "old" {
		t.Fatalf("backup altered: %q", got)
	}
}

func TestWopanFileOverwriteDurableRenameBoundaries(t *testing.T) {
	for _, tc := range []struct {
		phase, change string
		blocked       bool
	}{
		{overwritePrepared, "renamed", false},
		{overwritePrepared, "legacy", true},
		{overwritePrepared, "different size", true},
		{overwritePrepared, "different version", true},
		{overwritePrepared, "foreign ID", true},
		{overwritePrepared, "other provider", true},
		{overwriteMoving, "moved", false},
		{overwriteMoving, "moved file changed", true},
		{overwritePublishing, "published", false},
		{overwriteRestoring, "restored", false},
		{overwriteCommitted, "backup drifted", true},
	} {
		t.Run(tc.change, func(t *testing.T) {
			ctx := t.Context()
			d := &wopanFileRenameDrive{fakeDAVDrive: newFakeDAV(t)}
			m := &davMount{Identity: "account", Provider: "wopan", Root: "0", Alias: "disk", Writable: true, drive: d}
			if tc.change == "other provider" {
				m.Provider = "quark"
			}
			file := func(name string) davEntry {
				e := davEntry{Item: Item{ID: "id-" + name, FID: "fid-" + name, Name: name, Size: 3}, Modified: time.Unix(100, 0)}
				d.entries[e.ID] = e
				d.parents[e.ID] = m.Root
				return e
			}
			source, old := file("source"), file("target")
			r := overwriteRecord{Version: 1, ID: randomKey(), Mount: mountForOverwrite(m), Method: "COPY", Phase: tc.phase,
				Source: overwriteLocation{Path: "/source", Parent: m.Root}, Target: overwriteLocation{Path: "/target", Parent: m.Root},
				From: overwriteIdentity(source), Original: overwriteIdentity(old)}
			r.Backup, r.Partial = overwriteNames(r.ID, r.Target.Path)
			move := func(e davEntry, name string) {
				t.Helper()
				if err := d.Move(ctx, e, "", name); err != nil {
					t.Fatal(err)
				}
			}
			move(old, r.Backup)
			backup := d.entries[old.ID]
			if tc.phase != overwritePrepared {
				r.Original = overwriteIdentity(backup)
			}
			switch tc.change {
			case "legacy":
				r.Original.Proof = renameProof{}
			case "different size":
				backup.Size++
				d.entries[backup.ID] = backup
			case "different version":
				backup.ContentVersion = "changed"
				d.entries[backup.ID] = backup
			case "foreign ID":
				r.Original.ID = "not-the-backup"
			case "moved", "moved file changed":
				r.Method = "MOVE"
				move(source, "target")
				if tc.blocked {
					changed := d.entries[source.ID]
					changed.FID = "replaced"
					d.entries[changed.ID] = changed
				}
			case "published":
				stage := file("stage")
				r.Result = overwriteIdentity(stage)
				move(stage, "target")
			case "restored":
				move(backup, "target")
			case "backup drifted":
				result := file("result")
				move(result, "target")
				r.Result = overwriteIdentity(d.entries[result.ID])
				backup.Modified = backup.Modified.Add(time.Minute)
				d.entries[backup.ID] = backup
			}
			dir := filepath.Join(t.TempDir(), "overwrites")
			if err := openOverwriteJournal(dir).save(r, true); err != nil {
				t.Fatal(err)
			}
			for pass := 0; pass < 2; pass++ {
				fs := &davFS{mounts: []*davMount{m}, overwrites: openOverwriteJournal(dir)}
				if fs.overwrites.loadErr != nil {
					t.Fatal(fs.overwrites.loadErr)
				}
				done, err := fs.recoverOverwrite(ctx, m, r)
				if tc.blocked {
					if err == nil || done || len(fs.overwrites.pending()) != 1 || d.entries[old.ID].Name != r.Backup {
						t.Fatalf("unsafe recovery: done=%v err=%v", done, err)
					}
					if tc.change == "legacy" && !strings.Contains(err.Error(), "核对备份") {
						t.Fatalf("missing legacy recovery guidance: %v", err)
					}
					continue
				}
				if err != nil || done != (pass == 0) || len(fs.overwrites.pending()) != 0 {
					t.Fatalf("recovery %d: done=%v err=%v", pass, done, err)
				}
				want := old.ID
				if tc.phase == overwriteMoving {
					want = source.ID
				}
				if d.entries[want].Name != "target" {
					t.Fatal("target lost")
				}
				if tc.phase == overwritePublishing && d.entries[r.Result.ID].Name != r.Partial {
					t.Fatal("published COPY not preserved")
				}
				if tc.phase == overwriteMoving && d.entries[old.ID].ID != "" {
					t.Fatal("backup not cleaned")
				}
			}
		})
	}
}

func TestWopanOverwriteKeepsLegacyDirectoryDigest(t *testing.T) {
	d := newFakeDAV(t)
	e := davEntry{Item: Item{ID: "child", FID: "version", Name: "x", Size: 1}}
	d.entries[e.ID], d.parents[e.ID] = e, "0"
	tag := overwriteIdentity(e).ETag
	v1 := sha256.Sum256([]byte(fmt.Sprintf("[\"/x\",{\"id\":\"child\",\"etag\":%q}]\n", tag)))
	got, err := overwriteTreeVersion(t.Context(), d, "0")
	if err != nil || got != hex.EncodeToString(v1[:]) {
		t.Fatalf("legacy digest changed: %q, %v", got, err)
	}
}

type postCommitFaultDrive struct {
	*wopanFileRenameDrive
	mode    string
	deletes int
}

func (d *postCommitFaultDrive) List(ctx context.Context, parent string) ([]davEntry, error) {
	d.mu.Lock()
	down := d.mode == "list" && d.deletes > 0
	d.mu.Unlock()
	if down {
		return nil, errors.New("listing offline")
	}
	return d.fakeDAVDrive.List(ctx, parent)
}

func (d *postCommitFaultDrive) Remove(ctx context.Context, e davEntry) error {
	if !strings.HasPrefix(e.Name, "CloudProbe-backup-") {
		return errors.New("unexpected removal")
	}
	d.mu.Lock()
	d.deletes++
	mode := d.mode
	switch mode {
	case "backup":
		it := d.entries[e.ID]
		it.FID = "changed"
		d.entries[e.ID] = it
	case "target":
		for id, it := range d.entries {
			if it.Name == "target" {
				it.Modified = it.Modified.Add(time.Minute)
				d.entries[id] = it
			}
		}
	}
	d.mu.Unlock()
	if mode == "tree" {
		if _, err := d.Mkdir(ctx, e.ID, "external"); err != nil {
			return err
		}
	}
	if mode != "" && mode != "list" {
		return errors.New("remove unavailable")
	}
	return d.fakeDAVDrive.Remove(ctx, e)
}

func TestWopanOverwriteDefersOnlyVerifiedCleanup(t *testing.T) {
	const root = "/联通云盘-1/"
	for _, tc := range []struct {
		method, mode string
		code         int
	}{
		{"COPY", "remove", 204}, {"MOVE", "remove", 204}, {"MOVE", "list", 204},
		{"COPY", "backup", 502}, {"MOVE", "target", 502}, {"COPY", "tree", 502},
	} {
		t.Run(tc.method+"/"+tc.mode, func(t *testing.T) {
			srv, base, fs := testDAVService(t, true)
			wantDAV(t, srv.URL, "PUT", root+"source", "new", 201, nil)
			if tc.mode == "tree" {
				wantDAV(t, srv.URL, "MKCOL", root+"target", "", 201, nil)
			} else {
				wantDAV(t, srv.URL, "PUT", root+"target", "old", 201, nil)
			}
			driver := &postCommitFaultDrive{wopanFileRenameDrive: &wopanFileRenameDrive{fakeDAVDrive: base}, mode: tc.mode}
			m := fs.mounts[0]
			m.drive = driver
			log := &runtimeLog{closed: true}
			srv.Config.Handler.(*davService).manager = &davManager{app: &guiApp{runLog: log}}
			wantDAV(t, srv.URL, tc.method, root+"source", "", tc.code, map[string]string{"Destination": "/dav" + root + "target"})
			reopened := openOverwriteJournal(fs.overwrites.dir)
			records := reopened.pending()
			if reopened.loadErr != nil || len(records) != 1 || records[0].Phase != overwriteCommitted {
				t.Fatalf("expected durable commit: %v %v", reopened.loadErr, records)
			}
			queued := false
			log.mu.Lock()
			for _, e := range log.entries {
				if e.Result == "已提交，待清理" && e.Operation == "清理覆盖备份" && e.Path == root+"target" && e.Detail == records[0].Backup {
					queued = true
				}
			}
			log.mu.Unlock()
			if queued != (tc.code == 204) {
				t.Fatalf("cleanup log %v for HTTP %d", queued, tc.code)
			}
			next := &davFS{mounts: []*davMount{m}, overwrites: reopened}
			if done, err := next.recoverOverwrite(t.Context(), m, records[0]); done || err == nil || len(reopened.pending()) != 1 {
				t.Fatalf("retry lost pending record: %v %v", done, err)
			}
			driver.mu.Lock()
			driver.mode = ""
			driver.mu.Unlock()
			done, err := next.recoverOverwrite(t.Context(), m, records[0])
			if tc.code != 204 {
				if done || err == nil || len(reopened.pending()) != 1 || driver.deletes != 1 {
					t.Fatalf("conflict triggered another delete: %v %v %d", done, err, driver.deletes)
				}
				return
			}
			if !done || err != nil || len(reopened.pending()) != 0 {
				t.Fatalf("cleanup retry: %v %v", done, err)
			}
			if tc.mode == "list" && driver.deletes != 1 {
				t.Fatal("repeated a completed deletion")
			}
			if got := wantDAV(t, srv.URL, "GET", root+"target", "", 200, nil); string(got) != "new" {
				t.Fatalf("target=%q", got)
			}
		})
	}
}
