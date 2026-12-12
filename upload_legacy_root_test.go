package main

import (
	"context"
	"errors"
	"strings"
	"testing"
)

type interruptedNativeListing struct {
	davDrive
	lists int
}

func (d *interruptedNativeListing) List(ctx context.Context, parent string) ([]davEntry, error) {
	d.lists++
	if d.lists == 2 {
		// The first snapshot found the backup. Fail the last native absence
		// check immediately before restoring its name.
		return nil, errors.New("native listing not available")
	}
	return d.davDrive.List(ctx, parent)
}

func TestWopanLegacyUploadRequiresNativeAbsence(t *testing.T) {
	p := newRecoveryFixture(t)
	c := p.checkpoint(t, "next", false, true)
	backup, _ := newOpenListFixture(t, newFakeDAV(t))
	driver := &interruptedNativeListing{davDrive: p.drive}
	p.mount.drive = &backupDAVDrive{primary: driver, backup: backup, root: "0"}
	p.fs.loadPendingUploads()
	err := p.recoverUpload(t.Context(), p.dir, c.data.Key)
	if err == nil || driver.lists != 2 || p.drive.entries[c.data.Original.ID].Name != c.data.Backup {
		t.Fatal("fallback authorized a native mutation", driver.lists, err)
	}
	if err := p.recoverUpload(t.Context(), p.dir, c.data.Key); err != nil {
		t.Fatal(err)
	}
	if p.drive.entries[c.data.Original.ID].Name != "target" {
		t.Fatal("failed to recover after native listing was restored")
	}
}

// Before MountRoot was persisted the parent ID was the only stable directory
// anchor. Switching the mount to that parent shortens every protected path.
func TestWopanLegacyUploadMountedAtParent(t *testing.T) {
	for _, action := range []string{"recover", "reset"} {
		t.Run(action, func(t *testing.T) {
			p := newRecoveryFixture(t)
			c := p.checkpoint(t, "next", true, true)
			c.data.Target = "/old/dir/target"
			if err := c.saveLocked(); err != nil {
				t.Fatal(err)
			}
			p.mount.Alias = "new"
			p.fs.loadPendingUploads()
			for _, name := range []string{"target", c.data.Stage, c.data.Backup} {
				wantDAV(t, p.srv.URL, "DELETE", "/new/"+name, "", 423, nil)
			}
			wantDAV(t, p.srv.URL, "PUT", "/new/target", "unrelated upload", 423, nil)
			if action == "reset" {
				if resp := lifecycleRequest(p.app, "reset", c.data.Key); resp.Code != 200 {
					t.Fatal(resp.Code, resp.Body.String())
				}
			} else if err := p.recoverUpload(t.Context(), p.dir, c.data.Key); err != nil {
				t.Fatal(err)
			}
			p.verify(t, "next")
		})
	}
}

func TestWopanLegacyUploadRootNeedsNativeParent(t *testing.T) {
	for _, mode := range []string{"confirmed", "replaced", "independent pending"} {
		t.Run(mode, func(t *testing.T) {
			p := newRecoveryFixture(t)
			c := p.checkpoint(t, "next", true, true)
			d := p.drive.fakeDAVDrive
			ctx := t.Context()
			dir, err := d.Mkdir(ctx, "0", "dir")
			if err != nil {
				t.Fatal(err)
			}
			for _, id := range []string{c.data.Original.ID, c.data.Uploaded.ID} {
				entry := d.entries[id]
				if err := d.Move(ctx, entry, dir.ID, entry.Name); err != nil {
					t.Fatal(err)
				}
			}
			c.data.Target, c.data.Parent = "/old/dir/target", dir.ID
			if err := c.saveLocked(); err != nil {
				t.Fatal(err)
			}
			p.mount.Alias = "new"
			p.fs.loadPendingUploads()
			if mode == "replaced" {
				if err := d.Move(ctx, dir, "", "moved"); err != nil {
					t.Fatal(err)
				}
				if _, err := d.Mkdir(ctx, "0", "dir"); err != nil {
					t.Fatal(err)
				}
				wantDAV(t, p.srv.URL, "DELETE", "/new/moved/"+c.data.Backup, "", 423, nil)
				if err := p.recoverUpload(ctx, p.dir, c.data.Key); err == nil {
					t.Fatal("accepted another parent under the same name")
				}
				if item, ok := p.fs.pendingPUT.Load(c.data.Key); !ok || item.(uploadClaim).Root != "" {
					t.Fatal("cached an unverified root")
				}
				return
			}
			if mode == "independent pending" {
				other := c.data
				other.Key, other.Parent, other.Target = strings.Repeat("d", 64), "unavailable", "/old/unavailable/target"
				p.fs.trackUpload(&other)
				wantDAV(t, p.srv.URL, "PUT", "/new/unrelated", "other", 423, nil)
			} else {
				wantDAV(t, p.srv.URL, "PUT", "/new/unrelated", "other", 201, nil)
				if item, ok := p.fs.pendingPUT.Load(c.data.Key); !ok || item.(uploadClaim).Root != "0" {
					t.Fatal("failed to cache verified root")
				}
			}
			wantDAV(t, p.srv.URL, "DELETE", "/new/dir/"+c.data.Backup, "", 423, nil)
			if err := p.recoverUpload(ctx, p.dir, c.data.Key); err != nil {
				t.Fatal(err)
			}
			if list, err := d.List(ctx, dir.ID); err != nil || len(list) != 1 || list[0].ID != c.data.Uploaded.ID {
				t.Fatal("incorrect settlement", list, err)
			}
		})
	}
}
