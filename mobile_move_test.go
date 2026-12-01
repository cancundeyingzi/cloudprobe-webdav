package main

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"sync/atomic"
	"testing"
	"time"
)

type mobileMoveFixture struct {
	*fakeDAVDrive
	wantTarget      string
	moveErr         error
	removeErr       error
	listUnavailable atomic.Bool
	moves           atomic.Int32
	removes         atomic.Int32
}

func (d *mobileMoveFixture) List(ctx context.Context, parent string) ([]davEntry, error) {
	if d.listUnavailable.Load() {
		return nil, errors.New("listing unavailable")
	}
	return d.fakeDAVDrive.List(ctx, parent)
}

func (d *mobileMoveFixture) Move(ctx context.Context, e davEntry, parent, name string) error {
	d.moves.Add(1)
	d.mu.Lock()
	original := d.parents[e.ID]
	d.mu.Unlock()
	if original == "" || original != e.Parent || parent != d.wantTarget {
		return fmt.Errorf("invalid move: ID=%q original=%q entry parent=%q target=%q", e.ID, original, e.Parent, parent)
	}
	if d.moveErr != nil {
		return d.moveErr
	}
	return d.fakeDAVDrive.Move(ctx, e, parent, name)
}

func (d *mobileMoveFixture) Remove(ctx context.Context, e davEntry) error {
	d.removes.Add(1)
	d.mu.Lock()
	original := d.parents[e.ID]
	d.mu.Unlock()
	if original == "" || original != e.Parent {
		return fmt.Errorf("invalid removal: ID=%q original=%q entry parent=%q", e.ID, original, e.Parent)
	}
	if d.removeErr != nil {
		return d.removeErr
	}
	return d.fakeDAVDrive.Remove(ctx, e)
}

func seedMobileMoveFixture(d *fakeDAVDrive, channel, root string, overwrite bool) {
	folder := channel + "-folder"
	d.entries[folder] = davEntry{Item: Item{ID: folder, Name: "folder", Directory: true}}
	d.parents[folder] = root
	source := channel + "-source"
	d.entries[source] = davEntry{Item: Item{ID: source, Name: "source.txt", Size: 6}, ContentVersion: "source-version"}
	d.parents[source] = folder
	d.contents[source] = []byte("source")
	if overwrite {
		target := channel + "-target"
		d.entries[target] = davEntry{Item: Item{ID: target, Name: "target.txt", Size: 3}, ContentVersion: "target-version"}
		d.parents[target] = folder
		d.contents[target] = []byte("old")
	}
}

func listedMobileEntry(t *testing.T, d davDrive, parent, name string) davEntry {
	t.Helper()
	entries, err := d.List(t.Context(), parent)
	if err != nil {
		t.Fatal(err)
	}
	e, err := uniqueNamedEntry(entries, name)
	if err != nil || e == nil {
		t.Fatalf("find %q in %q: %+v, %v", name, parent, entries, err)
	}
	return *e
}

func TestMobileChannelRenameStaysWithListedNativeID(t *testing.T) {
	rejected := &apiHTTPError{Code: http.StatusForbidden, Err: errors.New("rename rejected")}
	unknown := &davMutationError{Phase: "rename", Err: errors.New("response lost")}
	for _, tc := range []struct {
		name         string
		failure      error
		directory    bool
		replaced     bool
		wantAttempts int32
	}{
		{name: "same-content file after rejection", failure: rejected, wantAttempts: 1},
		{name: "same-path directory after rejection", failure: rejected, directory: true, wantAttempts: 1},
		{name: "uncertain rename", failure: unknown, wantAttempts: 1},
		{name: "source replaced since listing", replaced: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			primary := &mobileMoveFixture{fakeDAVDrive: newFakeDAV(t), moveErr: tc.failure}
			backup := &mobileMoveFixture{fakeDAVDrive: newFakeDAV(t)}
			seedMobileMoveFixture(primary.fakeDAVDrive, "web", "/", false)
			seedMobileMoveFixture(backup.fakeDAVDrive, "bound", "root", false)
			d := &cloudChannelDrive{channels: []cloudChannel{{"web", "/", primary, mobileWebChannel}, {"bound", "root", backup, mobileBoundChannel}}, nodes: map[string]cloudChannelNode{}}
			source := listedMobileEntry(t, d, "/", "folder")
			if !tc.directory {
				source = listedMobileEntry(t, d, source.ID, "source.txt")
			}
			if tc.replaced {
				primary.mu.Lock()
				replacement := primary.entries["web-source"]
				replacement.ID = "web-replacement"
				primary.entries[replacement.ID] = replacement
				primary.parents[replacement.ID] = "web-folder"
				delete(primary.entries, "web-source")
				primary.mu.Unlock()
			}

			err := d.Move(t.Context(), source, "", "renamed")
			if primary.moves.Load() != tc.wantAttempts || backup.moves.Load() != 0 {
				t.Fatalf("wrong rename attempts: web=%d bound=%d, %v", primary.moves.Load(), backup.moves.Load(), err)
			}
			if err == nil || tc.failure != nil && !errors.Is(err, tc.failure) || channelMayRetry(err) != (tc.failure != unknown) {
				t.Fatalf("wrong rename result: %v", err)
			}
		})
	}
}

func TestMobileChannelRenameRejectsStaleOriginalParent(t *testing.T) {
	primary := &mobileMoveFixture{fakeDAVDrive: newFakeDAV(t)}
	backup := &mobileMoveFixture{fakeDAVDrive: newFakeDAV(t)}
	seedMobileMoveFixture(primary.fakeDAVDrive, "web", "/", false)
	other, err := primary.Mkdir(t.Context(), "/", "other")
	if err != nil {
		t.Fatal(err)
	}
	d := &cloudChannelDrive{channels: []cloudChannel{{"web", "/", primary, mobileWebChannel}, {"bound", "root", backup, mobileBoundChannel}}, nodes: map[string]cloudChannelNode{}}
	original := listedMobileEntry(t, d, "/", "folder")
	stale := listedMobileEntry(t, d, original.ID, "source.txt")
	otherFolder := listedMobileEntry(t, d, "/", "other")
	if err := primary.fakeDAVDrive.Move(t.Context(), davEntry{Item: Item{ID: "web-source"}}, other.ID, stale.Name); err != nil {
		t.Fatal(err)
	}
	fresh := listedMobileEntry(t, d, otherFolder.ID, stale.Name)
	if fresh.ID != stale.ID || fresh.ContentVersion != stale.ContentVersion || fresh.Parent == stale.Parent {
		t.Fatalf("fixture did not preserve identity and version while changing parent: old=%+v new=%+v", stale, fresh)
	}

	err = d.Move(t.Context(), stale, "", "renamed.txt")
	var notExecuted *davNotExecuted
	if !errors.As(err, &notExecuted) || primary.moves.Load() != 0 || backup.moves.Load() != 0 {
		t.Fatalf("stale entry reached a write: web=%d bound=%d, %v", primary.moves.Load(), backup.moves.Load(), err)
	}
	if err := d.Move(t.Context(), fresh, "", "renamed.txt"); err != nil || primary.moves.Load() != 1 || backup.moves.Load() != 0 {
		t.Fatalf("fresh entry could not be renamed: web=%d bound=%d, %v", primary.moves.Load(), backup.moves.Load(), err)
	}
}

func TestMobileChannelRenameRejectsReplacedParentAtOriginalPath(t *testing.T) {
	primary := &mobileMoveFixture{fakeDAVDrive: newFakeDAV(t)}
	backup := &mobileMoveFixture{fakeDAVDrive: newFakeDAV(t)}
	seedMobileMoveFixture(primary.fakeDAVDrive, "web", "/", false)
	d := &cloudChannelDrive{channels: []cloudChannel{{"web", "/", primary, mobileWebChannel}, {"bound", "root", backup, mobileBoundChannel}}, nodes: map[string]cloudChannelNode{}}
	folder := listedMobileEntry(t, d, "/", "folder")
	stale := listedMobileEntry(t, d, folder.ID, "source.txt")
	if err := primary.fakeDAVDrive.Move(t.Context(), davEntry{Item: Item{ID: "web-folder"}}, "", "relocated"); err != nil {
		t.Fatal(err)
	}
	if _, err := primary.Mkdir(t.Context(), "/", "folder"); err != nil {
		t.Fatal(err)
	}

	err := d.Move(t.Context(), stale, "", "renamed.txt")
	var notExecuted *davNotExecuted
	if !errors.As(err, &notExecuted) || primary.moves.Load() != 0 || backup.moves.Load() != 0 {
		t.Fatalf("replacement directory did not block rename: web=%d bound=%d, %v", primary.moves.Load(), backup.moves.Load(), err)
	}
	if err := d.RemoveExact(t.Context(), stale); !errors.As(err, &notExecuted) || primary.removes.Load() != 0 || backup.removes.Load() != 0 {
		t.Fatalf("replacement directory did not block removal: web=%d bound=%d, %v", primary.removes.Load(), backup.removes.Load(), err)
	}
	oldObject := listedMobileEntry(t, primary, "web-folder", "source.txt")
	if oldObject.ID != "web-source" {
		t.Fatalf("original object changed: %+v", oldObject)
	}
}

func TestWebDAVMobileRenameRejectsChannelPathOutsideCachedDAVParent(t *testing.T) {
	primary := &mobileMoveFixture{fakeDAVDrive: newFakeDAV(t)}
	seedMobileMoveFixture(primary.fakeDAVDrive, "web", "/", false)
	drive := &cloudChannelDrive{channels: []cloudChannel{{"web", "/", primary, mobileWebChannel}}, nodes: map[string]cloudChannelNode{}}
	mount := &davMount{Alias: "mobile", Root: "/", Provider: "mobile", Writable: true, drive: drive}
	fs := &davFS{mounts: []*davMount{mount}}
	const source = "/mobile/folder/source.txt"
	folder, _, err := fs.parent(t.Context(), source)
	if err != nil {
		t.Fatal(err)
	}
	if err := primary.fakeDAVDrive.Move(t.Context(), davEntry{Item: Item{ID: "web-folder"}}, "", "relocated"); err != nil {
		t.Fatal(err)
	}
	if _, err := primary.Mkdir(t.Context(), "/", "folder"); err != nil {
		t.Fatal(err)
	}
	// An uncached native listing can update the channel's path index while
	// the filesystem still has the old name-to-ID mapping for the parent.
	if _, err := drive.List(t.Context(), "/"); err != nil {
		t.Fatal(err)
	}
	err = fs.Rename(t.Context(), source, "/mobile/folder/renamed.txt")
	var status *davStatusError
	if !errors.As(err, &status) || status.Code != http.StatusConflict || primary.moves.Load() != 0 {
		t.Fatalf("cached parent %q allowed a rename in a different directory: moves=%d, err=%v", folder.entry.ID, primary.moves.Load(), err)
	}
}

func TestWebDAVMobileRenameInMountedSubdirectory(t *testing.T) {
	primary := &mobileMoveFixture{fakeDAVDrive: newFakeDAV(t)}
	seedMobileMoveFixture(primary.fakeDAVDrive, "web", "/", false)
	drive := &cloudChannelDrive{channels: []cloudChannel{{"web", "/", primary, mobileWebChannel}}, nodes: map[string]cloudChannelNode{}}
	folder := listedMobileEntry(t, drive, "/", "folder")
	mount := &davMount{Alias: "mobile", Root: folder.ID, Provider: "mobile", Writable: true, drive: drive}
	fs := &davFS{mounts: []*davMount{mount}}
	if err := fs.Rename(t.Context(), "/mobile/source.txt", "/mobile/renamed.txt"); err != nil || primary.moves.Load() != 1 {
		t.Fatalf("valid rewrite inside directory mount: moves=%d, err=%v", primary.moves.Load(), err)
	}
}

func TestMobileChannelListExactUsesListedDirectoryChannel(t *testing.T) {
	primary := &mobileMoveFixture{fakeDAVDrive: newFakeDAV(t)}
	backup := &mobileMoveFixture{fakeDAVDrive: newFakeDAV(t)}
	seedMobileMoveFixture(primary.fakeDAVDrive, "web", "/", false)
	seedMobileMoveFixture(backup.fakeDAVDrive, "bound", "root", false)
	d := &cloudChannelDrive{channels: []cloudChannel{{"web", "/", primary, mobileWebChannel}, {"bound", "root", backup, mobileBoundChannel}}, nodes: map[string]cloudChannelNode{}}
	webFolder := listedMobileEntry(t, d, "/", "folder")
	primary.listUnavailable.Store(true)
	if entries, err := d.ListExact(t.Context(), webFolder.ID); err == nil {
		t.Fatalf("website directory listing switched channels: %+v", entries)
	}
	folders, err := d.ListExact(t.Context(), "/")
	if err != nil || len(folders) != 1 || folders[0].ID != cloudChannelKey(1, "bound-folder") {
		t.Fatalf("root listing did not use the available channel: %+v, %v", folders, err)
	}
	primary.listUnavailable.Store(false)
	entries, err := d.ListExact(t.Context(), folders[0].ID)
	if err != nil || len(entries) != 1 || entries[0].ID != cloudChannelKey(1, "bound-source") || entries[0].Parent != folders[0].ID {
		t.Fatalf("bound listing switched channels after website recovery: %+v, %v", entries, err)
	}
	if source := listedMobileEntry(t, d, folders[0].ID, "source.txt"); source.ID != cloudChannelKey(0, "web-source") {
		t.Fatalf("ordinary listing lost website priority: %+v", source)
	}
}

func TestMobileChannelRemoveExactDoesNotReplayRejectedWrite(t *testing.T) {
	rejected := &apiHTTPError{Code: http.StatusForbidden, Err: errors.New("remove rejected")}
	primary := &mobileMoveFixture{fakeDAVDrive: newFakeDAV(t), removeErr: rejected}
	backup := &mobileMoveFixture{fakeDAVDrive: newFakeDAV(t)}
	seedMobileMoveFixture(primary.fakeDAVDrive, "web", "/", false)
	seedMobileMoveFixture(backup.fakeDAVDrive, "bound", "root", false)
	d := &cloudChannelDrive{channels: []cloudChannel{{"web", "/", primary, mobileWebChannel}, {"bound", "root", backup, mobileBoundChannel}}, nodes: map[string]cloudChannelNode{}}
	folder := listedMobileEntry(t, d, "/", "folder")
	source := listedMobileEntry(t, d, folder.ID, "source.txt")
	if err := d.RemoveExact(t.Context(), source); !errors.Is(err, rejected) || primary.removes.Load() != 1 || backup.removes.Load() != 0 {
		t.Fatalf("unexpected exact removal result: web=%d bound=%d, %v", primary.removes.Load(), backup.removes.Load(), err)
	}
	if err := d.Remove(t.Context(), source); err != nil || primary.removes.Load() != 2 || backup.removes.Load() != 1 {
		t.Fatalf("ordinary removal did not use verified fallback: web=%d bound=%d, %v", primary.removes.Load(), backup.removes.Load(), err)
	}
}

func TestMobileChannelRemoveExactChecksCurrentETag(t *testing.T) {
	primary := &mobileMoveFixture{fakeDAVDrive: newFakeDAV(t)}
	backup := &mobileMoveFixture{fakeDAVDrive: newFakeDAV(t)}
	seedMobileMoveFixture(primary.fakeDAVDrive, "web", "/", false)
	d := &cloudChannelDrive{channels: []cloudChannel{{"web", "/", primary, mobileWebChannel}, {"bound", "root", backup, mobileBoundChannel}}, nodes: map[string]cloudChannelNode{}}
	folder := listedMobileEntry(t, d, "/", "folder")
	primary.mu.Lock()
	changed := primary.entries["web-folder"]
	changed.Modified = time.Unix(123456, 0)
	primary.entries[changed.ID] = changed
	primary.mu.Unlock()

	err := d.RemoveExact(t.Context(), folder)
	var notExecuted *davNotExecuted
	if !errors.As(err, &notExecuted) || primary.removes.Load() != 0 || backup.removes.Load() != 0 {
		t.Fatalf("changed directory reached removal: web=%d bound=%d, %v", primary.removes.Load(), backup.removes.Load(), err)
	}
	if fresh := listedMobileEntry(t, d, "/", "folder"); fresh.ID != folder.ID {
		t.Fatalf("replacement directory reached the test: %+v", fresh)
	}
}

func TestWebDAVMobileSameDirectoryMutations(t *testing.T) {
	for _, channel := range []string{"web", "bound"} {
		for _, tc := range []struct {
			name, method string
			overwrite    bool
			status       int
			moves        int32
		}{
			{"overwrite COPY", "COPY", true, http.StatusNoContent, 2},
			{"overwrite MOVE", "MOVE", true, http.StatusNoContent, 2},
			{"plain MOVE", "MOVE", false, http.StatusCreated, 1},
		} {
			t.Run(channel+"/"+tc.name, func(t *testing.T) {
				server, base, fs := testDAVService(t, true)
				seedMobileMoveFixture(base, "web", "/", tc.overwrite)
				primary := &mobileMoveFixture{fakeDAVDrive: base}
				backup := &mobileMoveFixture{fakeDAVDrive: newFakeDAV(t)}
				seedMobileMoveFixture(backup.fakeDAVDrive, "bound", "root", tc.overwrite)
				active, idle := primary, backup
				if channel == "bound" {
					primary.listUnavailable.Store(true)
					active, idle = backup, primary
				}
				mount := fs.mounts[0]
				mount.Alias, mount.Root, mount.Provider = "mobile", "/", "mobile"
				mount.drive = &cloudChannelDrive{channels: []cloudChannel{{"web", "/", primary, mobileWebChannel}, {"bound", "root", backup, mobileBoundChannel}}, nodes: map[string]cloudChannelNode{}}

				const src, dst = "/mobile/folder/source.txt", "/mobile/folder/target.txt"
				wantDAV(t, server.URL, tc.method, src, "", tc.status, map[string]string{"Destination": "/dav" + dst})
				if got := string(wantDAV(t, server.URL, "GET", dst, "", http.StatusOK, nil)); got != "source" {
					t.Fatalf("target content = %q", got)
				}
				if tc.method == "MOVE" {
					wantDAV(t, server.URL, "GET", src, "", http.StatusNotFound, nil)
				} else if got := string(wantDAV(t, server.URL, "GET", src, "", http.StatusOK, nil)); got != "source" {
					t.Fatalf("source content = %q", got)
				}
				entries, err := active.List(t.Context(), channel+"-folder")
				if err != nil {
					t.Fatal(err)
				}
				target, err := uniqueNamedEntry(entries, "target.txt")
				if err != nil || target == nil || tc.method == "MOVE" && target.ID != channel+"-source" || tc.method == "COPY" && target.ID == channel+"-target" {
					t.Fatalf("wrong target identity: %+v, %v", target, err)
				}
				expectedEntries := 1
				if tc.method == "COPY" {
					expectedEntries = 2
				}
				if len(entries) != expectedEntries || len(fs.overwrites.pending()) != 0 {
					t.Fatalf("unexpected remaining entries %+v or overwrite records %+v", entries, fs.overwrites.pending())
				}
				if active.moves.Load() != tc.moves || idle.moves.Load() != 0 {
					t.Fatalf("unexpected move attempts: web=%d bound=%d", primary.moves.Load(), backup.moves.Load())
				}
			})
		}
	}
}

func TestMobileChannelExplicitMoveUsesNativeParents(t *testing.T) {
	rejected := &apiHTTPError{Code: http.StatusForbidden, Err: errors.New("rename rejected")}
	unknown := &davMutationError{Phase: "rename", Err: errors.New("response lost")}
	for _, tc := range []struct {
		name           string
		primaryErr     error
		backupErr      error
		missingVersion bool
		tryBackup      bool
	}{
		{name: "known rejection then success", primaryErr: rejected, tryBackup: true},
		{name: "both reject", primaryErr: rejected, backupErr: rejected, tryBackup: true},
		{name: "uncertain backup result", primaryErr: rejected, backupErr: unknown, tryBackup: true},
		{name: "uncertain primary result", primaryErr: unknown},
		{name: "unverified file version", primaryErr: rejected, missingVersion: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			primary := &mobileMoveFixture{fakeDAVDrive: newFakeDAV(t), wantTarget: "web-destination", moveErr: tc.primaryErr}
			backup := &mobileMoveFixture{fakeDAVDrive: newFakeDAV(t), wantTarget: "bound-destination", moveErr: tc.backupErr}
			seedMobileMoveFixture(primary.fakeDAVDrive, "web", "/", false)
			seedMobileMoveFixture(backup.fakeDAVDrive, "bound", "root", false)
			if tc.missingVersion {
				entry := backup.entries["bound-source"]
				entry.ContentVersion = ""
				backup.entries[entry.ID] = entry
			}
			for _, c := range []struct {
				drive *mobileMoveFixture
				root  string
			}{{primary, "/"}, {backup, "root"}} {
				id := c.drive.wantTarget
				c.drive.entries[id] = davEntry{Item: Item{ID: id, Name: "destination", Directory: true}}
				c.drive.parents[id] = c.root
			}
			d := &cloudChannelDrive{channels: []cloudChannel{{"web", "/", primary, mobileWebChannel}, {"bound", "root", backup, mobileBoundChannel}}, nodes: map[string]cloudChannelNode{}}
			folder := listedMobileEntry(t, d, "/", "folder")
			source := listedMobileEntry(t, d, folder.ID, "source.txt")
			target := listedMobileEntry(t, d, "/", "destination")

			err := d.Move(t.Context(), source, target.ID, "target.txt")
			if primary.moves.Load() != 1 {
				t.Fatalf("primary not called once: %d, %v", primary.moves.Load(), err)
			}
			if tc.tryBackup {
				if backup.moves.Load() != 1 || !errors.Is(err, tc.backupErr) {
					t.Fatalf("unexpected backup result: attempts=%d, %v", backup.moves.Load(), err)
				}
				if tc.backupErr != nil {
					if channelMayRetry(err) != (tc.backupErr == rejected) {
						t.Fatalf("backup result was misclassified: %v", err)
					}
					return
				}
				original, ok := d.node(source.ID)
				if !ok || original.source != 0 || original.entry.Parent != "web-folder" {
					t.Fatalf("source ID was rebound to another channel: %+v", original)
				}
				primary.listUnavailable.Store(true)
				moved := listedMobileEntry(t, d, target.ID, "target.txt")
				node, ok := d.node(moved.ID)
				if moved.ID == source.ID || !ok || node.source != 1 || node.entry.Parent != "bound-destination" {
					t.Fatalf("wrong native mapping after move: %+v", node)
				}
				return
			}
			if err == nil || backup.moves.Load() != 0 || tc.primaryErr == unknown && !errors.Is(err, unknown) {
				t.Fatalf("unexpected fallback: %d, %v", backup.moves.Load(), err)
			}
		})
	}
}
