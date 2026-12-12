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
		name, method, phase, change               string
		wantTarget                                string
		wantPartial, keepRecord, backupTagChanged bool
	}{
		{name: "backup-before-ack", method: "COPY", phase: overwritePrepared, wantTarget: "original"},
		{name: "partial-directory", method: "COPY", phase: overwriteBackedUp, change: "partial", wantTarget: "original", wantPartial: true},
		{name: "after-isolating-directory", method: "COPY", phase: overwriteRestoring, change: "isolated", wantTarget: "original", wantPartial: true},
		{name: "created-temporary-before-saving-id", method: "COPY", phase: overwriteBackedUp, change: "unrecorded-stage", wantTarget: "original", wantPartial: true},
		{name: "published-before-ack", method: "COPY", phase: overwritePublishing, change: "partial", wantTarget: "original", wantPartial: true},
		{name: "copy-committed", method: "COPY", phase: overwriteCommitted, change: "done", wantTarget: "new"},
		{name: "copy-committed-after-backup-rename", method: "COPY", phase: overwriteCommitted, change: "done", wantTarget: "new", backupTagChanged: true},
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
			if test.backupTagChanged {
				(&renameTimestampDrive{fakeDAVDrive: drive}).advanceTimestamp(record.Original.ID)
			}
			var result davEntry
			switch test.change {
			case "moved":
				source := drive.entries[record.From.ID]
				tree, err := overwriteTreeVersion(ctx, drive, source.ID)
				if err != nil {
					t.Fatal(err)
				}
				record.SourceTree = tree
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
					if record.Phase == overwriteCommitted {
						record.ResultTree, err = overwriteTreeVersion(ctx, drive, result.ID)
						if err != nil {
							t.Fatal(err)
						}
					}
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
	timestampDrive := &renameTimestampDrive{fakeDAVDrive: fixture}
	timestampDrive.advanceTimestamp(r.Original.ID)
	mount.drive = timestampDrive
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
			if err != nil || lookupErr != nil || !r.Original.identifies(target) || r.Original.matches(target) {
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

type renameTimestampDrive struct {
	*fakeDAVDrive
	afterRename func(context.Context, davEntry, string) error
}

func (d *renameTimestampDrive) Move(ctx context.Context, entry davEntry, parent, name string) error {
	if err := d.fakeDAVDrive.Move(ctx, entry, parent, name); err != nil {
		return err
	}
	if entry.Directory {
		d.advanceTimestamp(entry.ID)
	}
	if d.afterRename != nil {
		return d.afterRename(ctx, entry, name)
	}
	return nil
}

func (d *renameTimestampDrive) advanceTimestamp(id string) {
	d.mu.Lock()
	defer d.mu.Unlock()
	entry := d.entries[id]
	entry.Modified = entry.Modified.Add(time.Minute)
	d.entries[id] = entry
}

func TestDAVDirectoryOverwriteAcceptsRenameTimestamp(t *testing.T) {
	const root = "/联通云盘-1"
	headers := map[string]string{"Destination": "/dav" + root + "/target", "Depth": "infinity"}
	for _, tc := range []struct {
		name, method string
		loseMoveAck  bool
		denyUpload   bool
		changeBackup bool
		changeMoved  bool
	}{
		{name: "copy", method: "COPY"},
		{name: "move with lost acknowledgement", method: "MOVE", loseMoveAck: true},
		{name: "copy rollback", method: "COPY", denyUpload: true},
		{name: "backup child changed", method: "COPY", changeBackup: true},
		{name: "moved child changed", method: "MOVE", changeMoved: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server, drive, fs := testDAVService(t, true)
			wantDAV(t, server.URL, "MKCOL", root+"/source", "", 201, nil)
			wantDAV(t, server.URL, "PUT", root+"/source/child.txt", "new", 201, nil)
			wantDAV(t, server.URL, "MKCOL", root+"/target", "", 201, nil)
			wantDAV(t, server.URL, "PUT", root+"/target/original.txt", "old", 201, nil)
			fs.mounts[0].drive = &renameTimestampDrive{fakeDAVDrive: drive, afterRename: func(ctx context.Context, entry davEntry, name string) error {
				if name == "target" && !tc.denyUpload && !tc.changeBackup {
					pending := fs.overwrites.pending()
					if len(pending) != 1 {
						t.Errorf("expected one durable overwrite, got %d", len(pending))
					} else {
						entries, err := drive.List(ctx, "0")
						backup, lookupErr := uniqueNamedEntry(entries, pending[0].Backup)
						if err != nil || lookupErr != nil || !pending[0].Original.matches(backup) {
							t.Errorf("the backup's observed ETag should be saved before publishing: %v, %v", err, lookupErr)
						}
					}
				}
				if tc.changeBackup && strings.HasPrefix(name, "CloudProbe-backup-") {
					_, err := drive.Mkdir(ctx, entry.ID, "external")
					return err
				}
				if tc.changeMoved && name == "target" {
					_, err := drive.Mkdir(ctx, entry.ID, "external")
					return err
				}
				if tc.loseMoveAck && name == "target" {
					return errors.New("MOVE acknowledgement lost")
				}
				return nil
			}}
			drive.failUpload = tc.denyUpload
			if tc.denyUpload || tc.changeBackup || tc.changeMoved {
				wantDAV(t, server.URL, tc.method, root+"/source", "", 502, headers)
			} else {
				wantDAV(t, server.URL, tc.method, root+"/source", "", 204, headers)
			}
			if tc.changeBackup || tc.changeMoved {
				pending := fs.overwrites.pending()
				if len(pending) != 1 {
					t.Fatalf("changed backup must remain pending, got %+v", pending)
				}
				wantDAV(t, server.URL, "GET", root+"/"+pending[0].Backup+"/original.txt", "", 200, nil)
				externalParent := pending[0].Backup
				if tc.changeMoved {
					externalParent = "target"
				}
				wantDAV(t, server.URL, "PROPFIND", root+"/"+externalParent+"/external", "", 207, map[string]string{"Depth": "0"})
				wantDAV(t, server.URL, "MKCOL", root+"/target", "", 423, nil)
				return
			}
			drive.failUpload = false
			name, content := "child.txt", "new"
			if tc.denyUpload {
				name, content = "original.txt", "old"
			}
			if got := wantDAV(t, server.URL, "GET", root+"/target/"+name, "", 200, nil); string(got) != content {
				t.Fatalf("target content = %q, want %q", got, content)
			}
			wantDAV(t, server.URL, "PUT", root+"/target/later.txt", "later", 201, nil)
			if len(fs.overwrites.pending()) != 0 {
				t.Fatal("verified overwrite left a path reservation")
			}
		})
	}
}

func TestDAVRestoreLegacyDirectoryBackupWithRenameTimestamp(t *testing.T) {
	for _, restored := range []bool{false, true} {
		phase := overwritePrepared
		if restored {
			phase = overwriteRestoring
		}
		t.Run(phase, func(t *testing.T) {
			drive, mount, store, record := overwriteFixture(t, "COPY", phase)
			if err := store.save(record, true); err != nil {
				t.Fatal(err)
			}
			timestampDrive := &renameTimestampDrive{fakeDAVDrive: drive}
			timestampDrive.advanceTimestamp(record.Original.ID)
			if restored {
				entry := drive.entries[record.Original.ID]
				if err := timestampDrive.Move(t.Context(), entry, "", "target"); err != nil {
					t.Fatal(err)
				}
			}
			mount.drive = timestampDrive
			reopened := &davFS{mounts: []*davMount{mount}, overwrites: openOverwriteJournal(store.dir)}
			done, err := reopened.recoverOverwrite(t.Context(), mount, record)
			if !done || err != nil {
				t.Fatalf("legacy v1 recovery did not finish: done=%v err=%v", done, err)
			}
			s := &davOverwrite{mount: mount, record: record}
			current, err := s.snapshot(t.Context())
			if err != nil || current.backup != nil || !record.Original.identifies(current.target) || record.Original.matches(current.target) {
				t.Fatalf("original directory should be restored with a new ETag: %+v, err=%v", current, err)
			}
			if len(reopened.overwrites.pending()) != 0 {
				t.Fatal("legacy record still blocks writes")
			}
		})
	}
}

func TestDAVDirectoryMoveCapturesSourceAfterBackup(t *testing.T) {
	server, drive, fs := testDAVService(t, true)
	const root = "/联通云盘-1"
	wantDAV(t, server.URL, "MKCOL", root+"/source", "", 201, nil)
	wantDAV(t, server.URL, "MKCOL", root+"/target", "", 201, nil)
	fs.mounts[0].drive = &renameTimestampDrive{fakeDAVDrive: drive, afterRename: func(ctx context.Context, _ davEntry, name string) error {
		if !strings.HasPrefix(name, "CloudProbe-backup-") {
			return nil
		}
		entries, err := drive.List(ctx, "0")
		if err != nil {
			return err
		}
		source, err := uniqueNamedEntry(entries, "source")
		if err != nil || source == nil {
			return errors.Join(errors.New("missing source in fixture"), err)
		}
		_, err = drive.Mkdir(ctx, source.ID, "added-while-backing-up")
		return err
	}}
	wantDAV(t, server.URL, "MOVE", root+"/source", "", 204, map[string]string{"Destination": "/dav" + root + "/target"})
	wantDAV(t, server.URL, "PROPFIND", root+"/target/added-while-backing-up", "", 207, map[string]string{"Depth": "0"})
	if len(fs.overwrites.pending()) != 0 {
		t.Fatal("verified move left a path reservation")
	}
}

func TestDAVDirectoryCopyStopsBeforePublishWhenBackupChanges(t *testing.T) {
	server, drive, fs := testDAVService(t, true)
	const root = "/联通云盘-1"
	wantDAV(t, server.URL, "MKCOL", root+"/source", "", 201, nil)
	wantDAV(t, server.URL, "PUT", root+"/source/child.txt", "new", 201, nil)
	wantDAV(t, server.URL, "MKCOL", root+"/target", "", 201, nil)
	wantDAV(t, server.URL, "PUT", root+"/target/original.txt", "old", 201, nil)
	native := &renameTimestampDrive{fakeDAVDrive: drive}
	native.afterRename = func(ctx context.Context, _ davEntry, name string) error {
		if name != "child.txt" {
			return nil
		}
		records := fs.overwrites.pending()
		if len(records) != 1 {
			return errors.New("missing overwrite record in fixture")
		}
		_, err := drive.Mkdir(ctx, records[0].Original.ID, "external-item")
		native.advanceTimestamp(records[0].Original.ID)
		return err
	}
	fs.mounts[0].drive = native
	wantDAV(t, server.URL, "COPY", root+"/source", "", 409, map[string]string{"Destination": "/dav" + root + "/target", "Depth": "infinity"})
	wantDAV(t, server.URL, "GET", root+"/target/child.txt", "", 404, nil)
	records := fs.overwrites.pending()
	if len(records) != 1 || records[0].Phase != overwriteBackedUp {
		t.Fatalf("an altered backup should block publishing: %+v", records)
	}
	wantDAV(t, server.URL, "GET", root+"/"+records[0].Backup+"/original.txt", "", 200, nil)
	wantDAV(t, server.URL, "PROPFIND", root+"/"+records[0].Backup+"/external-item", "", 207, map[string]string{"Depth": "0"})
}

type relistedRenameParentDrive struct {
	davDrive
	fs          *davFS
	mount       *davMount
	afterSource bool
	moveCalls   int
}

func (d *relistedRenameParentDrive) List(_ context.Context, parent string) ([]davEntry, error) {
	switch parent {
	case "0":
		id := "primary-folder"
		if d.afterSource {
			id = "secondary-folder"
		}
		return []davEntry{{Item: Item{ID: id, Name: "folder", Directory: true}}}, nil
	case "primary-folder":
		d.afterSource = true
		d.fs.invalidate(d.mount)
		return []davEntry{{Item: Item{ID: "source", Name: "source.txt"}}}, nil
	default:
		return nil, nil
	}
}

func (d *relistedRenameParentDrive) Move(context.Context, davEntry, string, string) error {
	d.moveCalls++
	return errors.New("unexpected mutation in fixture")
}

func TestDAVSameDirectoryRenameRejectsChangedParentIdentity(t *testing.T) {
	mount := &davMount{Alias: "test", Root: "0", Writable: true}
	fs := &davFS{mounts: []*davMount{mount}}
	drive := &relistedRenameParentDrive{fs: fs, mount: mount}
	mount.drive = drive
	err := fs.Rename(t.Context(), "/test/folder/source.txt", "/test/folder/renamed.txt")
	var status *davStatusError
	if !errors.As(err, &status) || status.Code != http.StatusConflict || drive.moveCalls != 0 {
		t.Fatalf("expected conflict before any move, calls=%d, err=%v", drive.moveCalls, err)
	}
}

type exactRecoveryDrive struct {
	*fakeDAVDrive
	backupID     string
	treeReads    int
	exactRemoves int
}

func (d *exactRecoveryDrive) List(ctx context.Context, id string) ([]davEntry, error) {
	if id == d.backupID {
		return nil, errors.New("the ordinary listing can resolve a different channel")
	}
	return d.fakeDAVDrive.List(ctx, id)
}

func (d *exactRecoveryDrive) ListExact(ctx context.Context, id string) ([]davEntry, error) {
	if id == d.backupID {
		d.treeReads++
	}
	return d.fakeDAVDrive.List(ctx, id)
}

func (d *exactRecoveryDrive) Remove(context.Context, davEntry) error {
	return errors.New("the ordinary delete can resolve a different channel")
}

func (d *exactRecoveryDrive) RemoveExact(ctx context.Context, entry davEntry) error {
	d.exactRemoves++
	return d.fakeDAVDrive.Remove(ctx, entry)
}

func TestDAVOverwriteRecoveryChecksAndRemovesBackupOnOwningChannel(t *testing.T) {
	base, mount, store, record := overwriteFixture(t, "COPY", overwriteCommitted)
	target, err := base.Mkdir(t.Context(), mount.Root, "target")
	if err != nil {
		t.Fatal(err)
	}
	record.Result = overwriteIdentity(target)
	record.ResultTree, err = overwriteTreeVersion(t.Context(), base, target.ID)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.save(record, true); err != nil {
		t.Fatal(err)
	}
	native := &exactRecoveryDrive{fakeDAVDrive: base, backupID: record.Original.ID}
	mount.drive = &backupDAVDrive{primary: native}
	fs := &davFS{mounts: []*davMount{mount}, overwrites: store}
	done, err := fs.recoverOverwrite(t.Context(), mount, record)
	// Both backup scans, before and after checking the published tree,
	// must use the same native channel as the eventual removal.
	if !done || err != nil || native.treeReads != 2 || native.exactRemoves != 1 {
		t.Fatalf("recovery done=%v, reads=%d, removes=%d, err=%v", done, native.treeReads, native.exactRemoves, err)
	}
}
