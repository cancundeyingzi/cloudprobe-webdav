package main

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync/atomic"
	"testing"
)

// The two simulated APIs see one namespace but issue different object IDs.
type mirroredOverwriteDrive struct {
	*fakeDAVDrive
	root, prefix string
	unavailable  atomic.Bool
	writes       atomic.Int32
	reads        atomic.Int32
	afterBackup  func()
}

func (d *mirroredOverwriteDrive) nativeID(id string) (string, error) {
	if id == d.root {
		return "0", nil
	}
	raw, ok := strings.CutPrefix(id, d.prefix)
	if !ok || raw == "" {
		return "", errors.New("wrong channel ID in fixture")
	}
	return raw, nil
}

func (d *mirroredOverwriteDrive) nativeEntry(entry davEntry) (davEntry, error) {
	id, err := d.nativeID(entry.ID)
	entry.ID = id
	return entry, err
}

func (d *mirroredOverwriteDrive) List(ctx context.Context, parent string) ([]davEntry, error) {
	if d.unavailable.Load() {
		return nil, errors.New("channel unavailable in fixture")
	}
	id, err := d.nativeID(parent)
	if err != nil {
		return nil, err
	}
	entries, err := d.fakeDAVDrive.List(ctx, id)
	for i := range entries {
		entries[i].ID = d.prefix + entries[i].ID
	}
	return entries, err
}

func (d *mirroredOverwriteDrive) Mkdir(ctx context.Context, parent, name string) (davEntry, error) {
	d.writes.Add(1)
	id, err := d.nativeID(parent)
	if err != nil {
		return davEntry{}, err
	}
	entry, err := d.fakeDAVDrive.Mkdir(ctx, id, name)
	entry.ID = d.prefix + entry.ID
	return entry, err
}

func (d *mirroredOverwriteDrive) Upload(ctx context.Context, parent, name string, file *os.File) (davEntry, error) {
	d.writes.Add(1)
	id, err := d.nativeID(parent)
	if err != nil {
		return davEntry{}, err
	}
	entry, err := d.fakeDAVDrive.Upload(ctx, id, name, file)
	entry.ID = d.prefix + entry.ID
	return entry, err
}

func (d *mirroredOverwriteDrive) Move(ctx context.Context, entry davEntry, parent, name string) error {
	d.writes.Add(1)
	native, err := d.nativeEntry(entry)
	if err != nil {
		return err
	}
	if parent != "" {
		parent, err = d.nativeID(parent)
		if err != nil {
			return err
		}
	}
	if err := d.fakeDAVDrive.Move(ctx, native, parent, name); err != nil {
		return err
	}
	if strings.HasPrefix(name, "CloudProbe-backup-") && d.afterBackup != nil {
		d.afterBackup()
	}
	return nil
}

func (d *mirroredOverwriteDrive) Remove(ctx context.Context, entry davEntry) error {
	d.writes.Add(1)
	native, err := d.nativeEntry(entry)
	if err != nil {
		return err
	}
	return d.fakeDAVDrive.Remove(ctx, native)
}

func (d *mirroredOverwriteDrive) URL(ctx context.Context, entry davEntry) (string, error) {
	d.reads.Add(1)
	native, err := d.nativeEntry(entry)
	if err != nil {
		return "", err
	}
	return d.fakeDAVDrive.URL(ctx, native)
}

func newMirroredOverwriteChannels(web, bound *mirroredOverwriteDrive) *cloudChannelDrive {
	return &cloudChannelDrive{
		channels: []cloudChannel{{"web", "/", web, mobileWebChannel}, {"bound", "root", bound, mobileBoundChannel}},
		nodes:    make(map[string]cloudChannelNode),
	}
}

func mobileOverwriteFixture(t *testing.T, parent string, directory bool) (*httptest.Server, *davFS, *mirroredOverwriteDrive, *mirroredOverwriteDrive) {
	t.Helper()
	server, base, fs := testDAVService(t, true)
	oldRoot := "/联通云盘-1"
	if parent != "" {
		wantDAV(t, server.URL, "MKCOL", oldRoot+parent, "", 201, nil)
	}
	if directory {
		wantDAV(t, server.URL, "MKCOL", oldRoot+parent+"/source", "", 201, nil)
		wantDAV(t, server.URL, "PUT", oldRoot+parent+"/source/child.txt", "new", 201, nil)
		wantDAV(t, server.URL, "MKCOL", oldRoot+parent+"/target", "", 201, nil)
		wantDAV(t, server.URL, "PUT", oldRoot+parent+"/target/original.txt", "old", 201, nil)
	} else {
		wantDAV(t, server.URL, "PUT", oldRoot+parent+"/source", "new", 201, nil)
		wantDAV(t, server.URL, "PUT", oldRoot+parent+"/target", "old", 201, nil)
	}
	web := &mirroredOverwriteDrive{fakeDAVDrive: base, root: "/", prefix: "web:"}
	bound := &mirroredOverwriteDrive{fakeDAVDrive: base, root: "root", prefix: "bound:"}
	web.unavailable.Store(true)
	mount := fs.mounts[0]
	mount.Alias, mount.Root, mount.Provider = "mobile", "/", "mobile"
	mount.drive = newMirroredOverwriteChannels(web, bound)
	return server, fs, web, bound
}

func TestDAVOverwriteKeepsChannelWhenPrimaryRecovers(t *testing.T) {
	for _, parent := range []string{"", "/parent"} {
		for _, method := range []string{"COPY", "MOVE"} {
			t.Run(parent+"/"+method, func(t *testing.T) {
				server, fs, web, bound := mobileOverwriteFixture(t, parent, true)
				bound.afterBackup = func() { web.unavailable.Store(false) }
				root := "/mobile" + parent
				headers := map[string]string{"Destination": "/dav" + root + "/target", "Depth": "infinity"}
				code, body, _ := davRequest(t, server.URL, method, root+"/source", nil, headers)
				if code != http.StatusNoContent {
					get, _, _ := davRequest(t, server.URL, "GET", root+"/target/original.txt", nil, nil)
					put, _, _ := davRequest(t, server.URL, "PUT", root+"/target/later.txt", strings.NewReader("later"), nil)
					t.Fatalf("%s returned %d, old target GET %d, next PUT %d: %s", method, code, get, put, body)
				}
				if got := string(wantDAV(t, server.URL, "GET", root+"/target/child.txt", "", 200, nil)); got != "new" {
					t.Fatalf("overwritten target contents = %q", got)
				}
				if len(fs.overwrites.pending()) != 0 || web.writes.Load() != 0 || bound.writes.Load() < 3 {
					t.Fatalf("pending=%+v, web writes=%d, bound writes=%d", fs.overwrites.pending(), web.writes.Load(), bound.writes.Load())
				}
			})
		}
	}
}

func TestDAVOverwriteFileReadsFromBoundChannel(t *testing.T) {
	server, fs, web, bound := mobileOverwriteFixture(t, "", false)
	bound.afterBackup = func() { web.unavailable.Store(false) }
	wantDAV(t, server.URL, "COPY", "/mobile/source", "", 204, map[string]string{"Destination": "/dav/mobile/target"})
	if web.reads.Load() != 0 || bound.reads.Load() == 0 || web.writes.Load() != 0 || len(fs.overwrites.pending()) != 0 {
		t.Fatalf("overwrite left the bound channel: web reads=%d, bound reads=%d, web writes=%d", web.reads.Load(), bound.reads.Load(), web.writes.Load())
	}
	if contents := string(wantDAV(t, server.URL, "GET", "/mobile/target", "", 200, nil)); contents != "new" {
		t.Fatalf("copied content = %q", contents)
	}
}

func abortAfterMobileBackup(t *testing.T, server *httptest.Server, fs *davFS, web, bound *mirroredOverwriteDrive, root string) overwriteRecord {
	t.Helper()
	bound.afterBackup = func() {
		web.unavailable.Store(false)
		panic(http.ErrAbortHandler)
	}
	req, err := http.NewRequestWithContext(t.Context(), "COPY", server.URL+"/dav"+root+"/source", nil)
	if err != nil {
		t.Fatal(err)
	}
	req.SetBasicAuth("tester", "test-password-123")
	req.Header.Set("Destination", "/dav"+root+"/target")
	if response, err := server.Client().Do(req); err == nil {
		response.Body.Close()
		t.Fatalf("COPY returned %d instead of being interrupted", response.StatusCode)
	}
	server.Close()
	pending := fs.overwrites.pending()
	if len(pending) != 1 || pending[0].Phase != overwritePrepared || pending[0].Channel != mobileBoundChannel {
		t.Fatalf("expected the backup channel to be saved before its acknowledgement: %+v", pending)
	}
	return pending[0]
}

func TestDAVOverwriteRecoversOriginalChannelAfterRestart(t *testing.T) {
	for _, tc := range []struct {
		name, parent string
		legacy       bool
	}{
		{name: "mount root"},
		{name: "nested parent", parent: "/parent"},
		{name: "legacy root record", legacy: true},
		{name: "legacy nested record", parent: "/parent", legacy: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server, oldFS, web, bound := mobileOverwriteFixture(t, tc.parent, true)
			root := "/mobile" + tc.parent
			record := abortAfterMobileBackup(t, server, oldFS, web, bound, root)
			if tc.legacy {
				record.Channel = ""
				if err := oldFS.overwrites.save(record, false); err != nil {
					t.Fatal(err)
				}
			}
			mount := &davMount{Alias: "mobile", Provider: "mobile", Identity: oldFS.mounts[0].Identity, Root: "/", Writable: true, drive: newMirroredOverwriteChannels(web, bound)}
			reopened := &davFS{mounts: []*davMount{mount}, overwrites: openOverwriteJournal(oldFS.overwrites.dir)}
			if loaded, ok := reopened.overwrites.current(record.ID); !ok || loaded.Channel != record.Channel {
				t.Fatalf("wrong persisted channel: %+v", loaded)
			}

			// The website can list the same names with different IDs. While
			// the recorded channel is down, recovery must wait for it.
			bound.unavailable.Store(true)
			done, err := reopened.recoverOverwrite(t.Context(), mount, record)
			_, reserveErr := reopened.reserve(t.Context(), root+"/target/later.txt")
			var status *davStatusError
			if done || err == nil || !errors.As(reserveErr, &status) || status.Code != 423 ||
				web.writes.Load() != 0 || bound.writes.Load() != 1 {
				t.Fatalf("offline recovery: done=%v, error=%v, reserve=%v, web=%d, bound=%d", done, err, reserveErr, web.writes.Load(), bound.writes.Load())
			}
			unrelated, err := reopened.reserve(t.Context(), root+"/unrelated")
			if err != nil {
				t.Fatal("offline recovery blocked an unrelated path", err)
			}
			unrelated()

			bound.unavailable.Store(false)
			done, err = reopened.recoverOverwrite(t.Context(), mount, record)
			if !done || err != nil || len(reopened.overwrites.pending()) != 0 || web.writes.Load() != 0 || bound.writes.Load() != 2 {
				t.Fatalf("recovery: done=%v, error=%v, pending=%+v, web=%d, bound=%d", done, err, reopened.overwrites.pending(), web.writes.Load(), bound.writes.Load())
			}
			release, err := reopened.reserve(t.Context(), root+"/target/later.txt")
			if err != nil {
				t.Fatal("restored target still locked", err)
			}
			release()
			f, err := reopened.OpenFile(t.Context(), root+"/target/original.txt", os.O_RDONLY, 0)
			if err != nil {
				t.Fatal("restored target not readable", err)
			}
			defer f.Close()
			body, err := io.ReadAll(f)
			if err != nil || string(body) != "old" {
				t.Fatalf("restored content = %q, %v", body, err)
			}
		})
	}
}

func TestDAVOverwriteRecoveryRejectsAChannelThatDisagreesWithRecordedID(t *testing.T) {
	server, oldFS, web, bound := mobileOverwriteFixture(t, "", true)
	record := abortAfterMobileBackup(t, server, oldFS, web, bound, "/mobile")
	record.Channel = mobileWebChannel
	if err := oldFS.overwrites.save(record, false); err != nil {
		t.Fatal(err)
	}
	mount := &davMount{Alias: "mobile", Provider: "mobile", Identity: oldFS.mounts[0].Identity, Root: "/", Writable: true, drive: newMirroredOverwriteChannels(web, bound)}
	reopened := &davFS{mounts: []*davMount{mount}, overwrites: openOverwriteJournal(oldFS.overwrites.dir)}
	done, err := reopened.recoverOverwrite(t.Context(), mount, record)
	if done || err == nil || len(reopened.overwrites.pending()) != 1 || web.writes.Load() != 0 || bound.writes.Load() != 1 {
		t.Fatalf("inconsistent record dispatched a new operation: done=%v err=%v web=%d bound=%d", done, err, web.writes.Load(), bound.writes.Load())
	}
}

func TestDAVOverwriteChannelUsesPrivateListings(t *testing.T) {
	_, fs, web, _ := mobileOverwriteFixture(t, "", true)
	web.unavailable.Store(false)
	m := fs.mounts[0]
	drive := m.drive.(*cloudChannelDrive)
	state := &davRequestState{method: "COPY", overwrite: &davOverwrite{mount: m, channel: &cloudChannelBinding{drive: drive, source: 1}}}
	bound := context.WithValue(t.Context(), davRequestKey{}, state)
	lookup := func(ctx context.Context, want int) {
		t.Helper()
		found, err := fs.lookup(ctx, "/mobile/target")
		index, ok := cloudChannelIndex(found.entry.ID)
		if err != nil || !ok || index != want {
			t.Fatalf("got target ID %q, want channel %d: %v", found.entry.ID, want, err)
		}
	}
	lookup(t.Context(), 0)
	lookup(bound, 1)
	fs.invalidate(m)
	lookup(bound, 1)
	lookup(t.Context(), 0)
}

func TestDAVOverwriteRollsBackOnBoundChannelAfterPrimaryRecovers(t *testing.T) {
	server, fs, web, bound := mobileOverwriteFixture(t, "", true)
	bound.failUpload = true
	bound.afterBackup = func() { web.unavailable.Store(false) }
	wantDAV(t, server.URL, "COPY", "/mobile/source", "", 502, map[string]string{"Destination": "/dav/mobile/target"})
	if got := string(wantDAV(t, server.URL, "GET", "/mobile/target/original.txt", "", 200, nil)); got != "old" {
		t.Fatalf("restored content = %q", got)
	}
	if len(fs.overwrites.pending()) != 0 || web.writes.Load() != 0 {
		t.Fatalf("rollback did not resolve the record on the original channel: %+v, web writes=%d", fs.overwrites.pending(), web.writes.Load())
	}
	wantDAV(t, server.URL, "MKCOL", "/mobile/target/later", "", 201, nil)
}
