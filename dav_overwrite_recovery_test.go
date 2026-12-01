package main

import (
	"context"
	"errors"
	"net/http"
	"os"
	"path"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func overwriteFixture(t *testing.T, method, phase string) (*fakeDAVDrive, *davMount, *overwriteJournal, overwriteRecord) {
	t.Helper()
	drive := newFakeDAV(t)
	mount := &davMount{Identity: "fixture", Provider: "wopan", Root: "0", Alias: "original", Writable: true, drive: drive}
	source, err := drive.Mkdir(t.Context(), mount.Root, "source")
	if err != nil {
		t.Fatal(err)
	}
	old, err := drive.Mkdir(t.Context(), mount.Root, "target")
	if err != nil {
		t.Fatal(err)
	}
	r := overwriteRecord{
		Version: 1, ID: randomKey(), Mount: mountForOverwrite(mount), Method: method, Phase: phase,
		Source: overwriteLocation{Path: "/source", Parent: mount.Root},
		Target: overwriteLocation{Path: "/target", Parent: mount.Root},
		From:   overwriteIdentity(source), Original: overwriteIdentity(old),
	}
	r.Backup, r.Partial = overwriteNames(r.ID, r.Target.Path)
	r.BackupTree, err = overwriteTreeVersion(t.Context(), mount.drive, old.ID)
	if err != nil {
		t.Fatal(err)
	}
	if err := drive.Move(t.Context(), old, "", r.Backup); err != nil {
		t.Fatal(err)
	}
	j := openOverwriteJournal(filepath.Join(t.TempDir(), "webdav-overwrites"))
	return drive, mount, j, r
}

func TestDAVOverwriteRecoveryFromDurablePhases(t *testing.T) {
	for _, test := range []struct {
		name, method, phase, change string
		wantTarget                  string
		wantPartial, keepRecord     bool
	}{
		{name: "backup-before-ack", method: "COPY", phase: overwritePrepared, wantTarget: "original"},
		{name: "partial-directory", method: "COPY", phase: overwriteBackedUp, change: "partial", wantTarget: "original", wantPartial: true},
		{name: "after-isolating-directory", method: "COPY", phase: overwriteRestoring, change: "isolated", wantTarget: "original", wantPartial: true},
		{name: "created-temporary-before-saving-id", method: "COPY", phase: overwriteBackedUp, change: "unrecorded-stage", wantTarget: "original", wantPartial: true},
		{name: "published-before-ack", method: "COPY", phase: overwritePublishing, change: "partial", wantTarget: "original", wantPartial: true},
		{name: "copy-committed", method: "COPY", phase: overwriteCommitted, change: "done", wantTarget: "new"},
		{name: "backup-deleted-before-ack", method: "COPY", phase: overwriteCommitted, change: "cleaned", wantTarget: "new"},
		{name: "move-before-final-ack", method: "MOVE", phase: overwriteMoving, change: "moved", wantTarget: "new"},
		{name: "move-unknown", method: "MOVE", phase: overwriteMoving, keepRecord: true},
		{name: "unknown-copy-object", method: "COPY", phase: overwriteBackedUp, change: "external", wantTarget: "new", keepRecord: true},
		{name: "changed-committed-object", method: "COPY", phase: overwriteCommitted, change: "changed", wantTarget: "new", keepRecord: true},
		{name: "changed-backup-child", method: "COPY", phase: overwriteCommitted, change: "backup-child", wantTarget: "new", keepRecord: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			ctx := t.Context()
			drive, m, store, record := overwriteFixture(t, test.method, test.phase)
			var result davEntry
			switch test.change {
			case "moved":
				source := drive.entries[record.From.ID]
				if err := drive.Move(ctx, source, "", "target"); err != nil {
					t.Fatal(err)
				}
				result = drive.entries[source.ID]
			case "partial", "isolated", "unrecorded-stage", "done", "cleaned", "external", "changed", "backup-child":
				name := "target"
				if test.change == "isolated" || test.change == "unrecorded-stage" {
					name = record.Partial
				}
				var err error
				result, err = drive.Mkdir(ctx, m.Root, name)
				if err != nil {
					t.Fatal(err)
				}
				if _, err := drive.Mkdir(ctx, result.ID, "child"); err != nil {
					t.Fatal(err)
				}
				if test.change != "external" && test.change != "unrecorded-stage" {
					record.Result = overwriteIdentity(result)
				}
				if test.change == "cleaned" {
					if err := drive.Remove(ctx, drive.entries[record.Original.ID]); err != nil {
						t.Fatal(err)
					}
				}
				if test.change == "changed" {
					entry := drive.entries[result.ID]
					entry.Modified = entry.Modified.Add(time.Minute)
					drive.entries[result.ID] = entry
				}
				if test.change == "backup-child" {
					if _, err := drive.Mkdir(ctx, record.Original.ID, "external-child"); err != nil {
						t.Fatal(err)
					}
				}
			}
			if err := store.save(record, true); err != nil {
				t.Fatal(err)
			}
			// A new mount alias reuses the same cloud account and root.
			m.Alias = "renamed"
			fs := &davFS{mounts: []*davMount{m}, overwrites: openOverwriteJournal(store.dir)}
			if fs.overwrites.loadErr != nil {
				t.Fatal(fs.overwrites.loadErr)
			}
			_, err := fs.reserve(ctx, "/renamed/target/child")
			var status *davStatusError
			if !errors.As(err, &status) || status.Code != http.StatusLocked {
				t.Fatalf("overlap was not blocked: %v", err)
			}
			release, err := fs.reserve(ctx, "/renamed/unrelated")
			if err != nil {
				t.Fatal(err)
			}
			release()
			done, err := fs.recoverOverwrite(ctx, m, record)
			if test.keepRecord && (done || err == nil) || !test.keepRecord && (!done || err != nil) {
				t.Fatalf("recovery done=%v err=%v", done, err)
			}
			o := &davOverwrite{mount: m, record: record}
			s, err := o.snapshot(ctx)
			if err != nil {
				t.Fatal(err)
			}
			targetID := ""
			switch test.wantTarget {
			case "original":
				targetID = record.Original.ID
			case "new":
				targetID = result.ID
			}
			if targetID == "" && s.target != nil || targetID != "" && (s.target == nil || s.target.ID != targetID) {
				t.Fatalf("target %+v, want ID %q", s.target, targetID)
			}
			if (s.backup != nil) != test.keepRecord || (s.partial != nil) != test.wantPartial {
				t.Fatalf("backup=%+v partial=%+v", s.backup, s.partial)
			}
			if s.partial != nil {
				children, err := drive.List(ctx, s.partial.ID)
				if err != nil || len(children) != 1 || children[0].Name != "child" {
					t.Fatalf("partial tree was not preserved: %v %v", children, err)
				}
			}
			reopened := openOverwriteJournal(store.dir)
			if _, ok := reopened.current(record.ID); reopened.loadErr != nil || ok != test.keepRecord {
				t.Fatalf("persisted record was not finalized as expected: present=%v err=%v", ok, reopened.loadErr)
			}
			if !test.keepRecord {
				if done, err := fs.recoverOverwrite(ctx, m, record); done || err != nil {
					t.Fatalf("recovery repeated a finished mutation: done=%v err=%v", done, err)
				}
			}
		})
	}
}

func TestDAVOverwriteRecoveryStartsWhenMountReturns(t *testing.T) {
	fixture, mount, stored, r := overwriteFixture(t, "COPY", overwritePrepared)
	d, in := asyncFixture(t)
	addAsyncAccount(d, "recovered")
	account := d.app.accounts["recovered"]
	mount.Identity, mount.Alias = davIdentity(account), "recovered"
	r.Mount = mountForOverwrite(mount)
	stored.dir = filepath.Join(d.app.data, "webdav-overwrites")
	if err := stored.save(r, true); err != nil {
		t.Fatal(err)
	}
	in.Mounts = []davMountInput{{Account: "recovered", Alias: mount.Alias, Root: mount.Root, Writable: true}}
	d.mountLoader = func(context.Context, davMountInput, guiAccount) (*davMount, error) { return mount, nil }
	if _, err := d.Start(t.Context(), in); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(12 * time.Second)
	for time.Now().Before(deadline) {
		if _, ok := d.overwrites.current(r.ID); !ok {
			list, err := fixture.List(t.Context(), mount.Root)
			target, lookupErr := uniqueNamedEntry(list, path.Base(r.Target.Path))
			if err != nil || lookupErr != nil || !r.Original.matches(target) {
				t.Fatalf("automatic recovery did not restore the original: %v, %v, %+v", err, lookupErr, target)
			}
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatal("no automatic recovery", d.Status()["account_loads"])
}

func TestDAVOverwriteRecoveryCoordinatesRenamedMountAcrossListeners(t *testing.T) {
	_, mount, journal, r := overwriteFixture(t, "COPY", overwritePrepared)
	old := &davFS{mounts: []*davMount{mount}, overwrites: journal}
	renamed := &davMount{Alias: "renamed", Identity: mount.Identity, Provider: mount.Provider, Root: mount.Root, Writable: true, drive: mount.drive}
	next := &davFS{mounts: []*davMount{renamed}, overwrites: journal}
	release, err := old.reserve(t.Context(), "/original/source", "/original/target")
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	if err := journal.save(r, true); err != nil {
		t.Fatal(err)
	}
	if done, err := next.recoverOverwrite(t.Context(), renamed, r); done || err != nil {
		t.Fatalf("new listener competed with the active old transaction: done=%v err=%v", done, err)
	}
	release()
	if done, err := next.recoverOverwrite(t.Context(), renamed, r); !done || err != nil {
		t.Fatalf("released paths could not be recovered: done=%v err=%v", done, err)
	}
}

func TestDAVCorruptOverwriteJournalDisablesMutations(t *testing.T) {
	server, _, fs := testDAVService(t, true)
	dir := filepath.Join(t.TempDir(), "webdav-overwrites")
	if err := os.Mkdir(dir, 0700); err != nil {
		t.Fatal(err)
	}
	name := filepath.Join(dir, randomKey()+".json")
	if err := os.WriteFile(name, []byte("{"), 0600); err != nil {
		t.Fatal(err)
	}
	fs.overwrites = openOverwriteJournal(dir)
	wantDAV(t, server.URL, "PROPFIND", "/", "", 207, map[string]string{"Depth": "0"})
	message := wantDAV(t, server.URL, "PUT", "/联通云盘-1/blocked", "test", 503, nil)
	if !strings.Contains(string(message), "覆盖恢复记录") {
		t.Fatalf("missing recovery diagnostic: %s", message)
	}
	if data, err := os.ReadFile(name); err != nil || string(data) != "{" {
		t.Fatalf("damaged record was modified: %v", err)
	}
}

func TestDAVDirectoryCopyOverwriteCommitsAfterChildren(t *testing.T) {
	server, drive, fs := testDAVService(t, true)
	const root = "/联通云盘-1"
	wantDAV(t, server.URL, "MKCOL", root+"/source", "", http.StatusCreated, nil)
	wantDAV(t, server.URL, "PUT", root+"/source/child", "new", http.StatusCreated, nil)
	wantDAV(t, server.URL, "MKCOL", root+"/target", "", http.StatusCreated, nil)
	wantDAV(t, server.URL, "PUT", root+"/target/old", "old", http.StatusCreated, nil)
	drive.failUpload = true
	headers := map[string]string{"Destination": "/dav" + root + "/target", "Depth": "infinity"}
	wantDAV(t, server.URL, "COPY", root+"/source", "", http.StatusBadGateway, headers)
	wantDAV(t, server.URL, "GET", root+"/target/old", "", http.StatusOK, nil)
	drive.failUpload = false
	wantDAV(t, server.URL, "COPY", root+"/source", "", http.StatusNoContent, headers)
	if got := string(wantDAV(t, server.URL, "GET", root+"/target/child", "", http.StatusOK, nil)); got != "new" {
		t.Fatalf("copied child content %q", got)
	}
	wantDAV(t, server.URL, "GET", root+"/target/old", "", http.StatusNotFound, nil)
	if records := fs.overwrites.pending(); len(records) != 0 {
		t.Fatalf("finished COPY left unresolved records: %+v", records)
	}
}

type removedCopyChildDrive struct {
	*fakeDAVDrive
	child, parent string
}

func (d *removedCopyChildDrive) Move(ctx context.Context, entry davEntry, parent, name string) error {
	if err := d.fakeDAVDrive.Move(ctx, entry, parent, name); err != nil {
		return err
	}
	if name == "child" {
		d.child, d.parent = entry.ID, d.parents[entry.ID]
	}
	return nil
}

func (d *removedCopyChildDrive) List(ctx context.Context, parent string) ([]davEntry, error) {
	entries, err := d.fakeDAVDrive.List(ctx, parent)
	if d.child != "" && parent == d.parent {
		// Let the file's own confirmation observe the child once. The
		// directory-wide check must still detect its subsequent removal.
		if err := d.fakeDAVDrive.Remove(ctx, davEntry{Item: Item{ID: d.child}}); err != nil {
			return nil, err
		}
		d.child = ""
	}
	return entries, err
}

func TestDAVDirectoryCopyPreservesOldTreeWhenStagedChildDisappears(t *testing.T) {
	server, drive, fs := testDAVService(t, true)
	const root = "/联通云盘-1"
	wantDAV(t, server.URL, "MKCOL", root+"/source", "", 201, nil)
	wantDAV(t, server.URL, "PUT", root+"/source/child", "new", 201, nil)
	wantDAV(t, server.URL, "MKCOL", root+"/target", "", 201, nil)
	wantDAV(t, server.URL, "PUT", root+"/target/old", "old", 201, nil)
	fs.mounts[0].drive = &removedCopyChildDrive{fakeDAVDrive: drive}
	wantDAV(t, server.URL, "COPY", root+"/source", "", 409, map[string]string{"Destination": "/dav" + root + "/target", "Depth": "infinity"})
	if body := string(wantDAV(t, server.URL, "GET", root+"/target/old", "", 200, nil)); body != "old" {
		t.Fatalf("unexpected old target contents: %q", body)
	}
	wantDAV(t, server.URL, "GET", root+"/target/child", "", 404, nil)
	if records := fs.overwrites.pending(); len(records) != 0 {
		t.Fatalf("the original tree was restored, but still pending: %+v", records)
	}
}
