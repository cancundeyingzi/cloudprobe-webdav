package main

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"golang.org/x/net/webdav"
)

type wopanBackupDeleteDrive struct {
	*wopanFileRenameDrive
	refuse bool
}

func (d *wopanBackupDeleteDrive) Remove(ctx context.Context, it davEntry) error {
	if d.refuse && strings.HasPrefix(it.Name, "CloudProbe-backup-") {
		return errors.New("temporary delete failure")
	}
	return d.fakeDAVDrive.Remove(ctx, it)
}

func TestWopanPUTReconcilesRenameBoundary(t *testing.T) {
	for _, phase := range []string{"backup", "published", "pending cleanup", "backup replaced", "target changed", "changed after pin", "other account", "retry exhausted"} {
		t.Run(phase, func(t *testing.T) {
			ctx := t.Context()
			srv, base, fs := testDAVService(t, true)
			s := srv.Config.Handler.(*davService)
			m := fs.mounts[0]
			d := &wopanBackupDeleteDrive{wopanFileRenameDrive: &wopanFileRenameDrive{fakeDAVDrive: base}}
			m.drive = d
			const target = "/联通云盘-1/target"
			wantDAV(t, srv.URL, "PUT", target, "old", 201, nil)
			original, err := fs.lookup(ctx, target)
			if err != nil {
				t.Fatal(err)
			}
			const stage = "CloudProbe-upload-fixture"
			body, err := os.CreateTemp(t.TempDir(), "upload")
			if err != nil {
				t.Fatal(err)
			}
			defer body.Close()
			if _, err := body.WriteString("new"); err != nil {
				t.Fatal(err)
			}
			uploaded, err := base.Upload(ctx, "0", stage, body)
			if err != nil {
				t.Fatal(err)
			}
			dir := filepath.Join(fs.spool, "resume")
			key := uploadCheckpointKeyFor(m, "0", "target", "memory:3")
			c := &uploadCheckpoint{file: filepath.Join(dir, key+".bin"), data: uploadCheckpointData{
				Version: 1, Key: key, Account: m.Identity, Provider: m.Provider, Parent: "0", Stage: stage, Target: target, TargetName: "target",
				Original: &original.entry, Uploaded: &uploaded, Size: 3, Mode: "memory", Parts: map[int64]string{}, Hashes: map[int64]string{},
			}}
			if err := c.saveLocked(); err != nil {
				t.Fatal(err)
			}
			if phase == "retry exhausted" {
				m.drive = &rejectedBackupDrive{fakeDAVDrive: base, mode: "always"}
				df := &davFile{ctx: context.WithValue(ctx, uploadCheckpointKey{}, c), fs: fs, name: target, node: davNode{mount: m, parent: "0", entry: davEntry{Item: Item{Name: "target"}}}}
				if err := df.commitUpload(uploaded, 3, &original.entry); err == nil {
					t.Fatal("rejected rename reported success")
				}
				saved, err := readUploadCheckpoint(c.file)
				if err != nil || saved.data.Backup != "" || saved.data.Uploaded == nil {
					t.Fatalf("incorrect failed rename checkpoint %v", err)
				}
				if release, err := fs.reserve(ctx, target); err != nil {
					t.Fatal(err)
				} else {
					release()
				}
				return
			}
			if phase == "backup" || phase == "published" {
				c.data.Backup = "CloudProbe-backup-fixture"
				if err := c.saveLocked(); err != nil {
					t.Fatal(err)
				}
				if err := d.Move(ctx, original.entry, "", c.data.Backup); err != nil {
					t.Fatal(err)
				}
				if phase == "published" {
					if err := d.Move(ctx, uploaded, "", "target"); err != nil {
						t.Fatal(err)
					}
				}
			} else {
				d.refuse = true
				df := &davFile{ctx: context.WithValue(ctx, uploadCheckpointKey{}, c), fs: fs, name: target, node: davNode{mount: m, parent: "0", entry: davEntry{Item: Item{Name: "target"}}}}
				if err := df.commitUpload(uploaded, 3, &original.entry); err != nil || !df.cleanupPending || !c.data.committedBackup() || c.data.BackupETag == "" {
					t.Fatalf("did not defer cleanup: %v", err)
				}
				d.refuse = false
				base.mu.Lock()
				switch phase {
				case "target changed", "backup replaced", "changed after pin":
					id := original.entry.ID
					if phase == "target changed" {
						id = uploaded.ID
					}
					it := base.entries[id]
					if phase != "changed after pin" {
						it.FID = "replacement"
					}
					it.Modified = it.Modified.Add(time.Minute)
					base.entries[id] = it
				case "other account":
					m.Identity = "foreign"
				}
				base.mu.Unlock()
			}
			fs.invalidate(m)
			if phase == "pending cleanup" {
				fs.pendingPUT.Clear()
				fs.loadPendingUploads()
				for _, content := range []string{"abc", "different size"} {
					wantDAV(t, srv.URL, "PUT", target, content, 423, nil)
				}
				wantDAV(t, srv.URL, "DELETE", "/"+m.Alias+"/"+c.data.Backup, "", 423, nil)
				c.data.Paused = true
				if err := c.saveLocked(); err != nil {
					t.Fatal(err)
				}
				if err := s.recoverUpload(ctx, dir, key); err == nil {
					t.Fatal("paused cleanup executed")
				}
				wantDAV(t, srv.URL, "PUT", target, "abc", 423, nil)
				c.data.Paused = false
				if err := c.saveLocked(); err != nil {
					t.Fatal(err)
				}
				token, err := s.handler.LockSystem.Create(time.Now(), webdav.LockDetails{Root: "/" + m.Alias + "/" + c.data.Backup, Duration: time.Minute, ZeroDepth: true})
				if err != nil {
					t.Fatal(err)
				}
				if err := s.recoverUpload(ctx, dir, key); err == nil {
					t.Fatal("recovery ignored a client lock on backup")
				}
				if err := s.handler.LockSystem.Unlock(time.Now(), token); err != nil {
					t.Fatal(err)
				}
			}
			err = s.recoverUpload(ctx, dir, key)
			if phase == "backup replaced" || phase == "target changed" || phase == "changed after pin" || phase == "other account" {
				if err == nil {
					t.Fatal("unverified recovery succeeded")
				}
				entries, _ := base.List(ctx, "0")
				if len(entries) != 2 {
					t.Fatal("deleted an object without evidence")
				}
				if _, err := os.Stat(c.file); err != nil {
					t.Fatal("receipt lost", err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if phase == "backup" {
				if got := string(wantDAV(t, srv.URL, "GET", target, "", 200, nil)); got != "old" {
					t.Fatal(got)
				}
				cp, err := readUploadCheckpoint(c.file)
				if err != nil || cp.data.Backup != "" || cp.data.Original.Modified.Equal(original.entry.Modified) {
					t.Fatal("old target proof not refreshed", err)
				}
				if err = s.recoverUpload(ctx, dir, key); err != nil {
					t.Fatal(err)
				}
				return
			}
			if got := string(wantDAV(t, srv.URL, "GET", target, "", 200, nil)); got != "new" {
				t.Fatal(got)
			}
			if _, err := os.Stat(c.file); !os.IsNotExist(err) {
				t.Fatal("pending receipt left")
			}
			if all, _ := base.List(ctx, "0"); len(all) != 1 {
				t.Fatalf("extra cloud objects %v", all)
			}
			if phase == "pending cleanup" {
				wantDAV(t, srv.URL, "PUT", target, "abc", 201, nil)
				wantDAV(t, srv.URL, "PUT", target, "different size", 201, nil)
			}
		})
	}
}

func TestWopanLegacyManualReview(t *testing.T) {
	for _, change := range []string{"restore", "changed", "occupied", "wrong account", "intact", "restored before exit"} {
		t.Run(change, func(t *testing.T) {
			ctx := t.Context()
			srv, d, fs := testDAVService(t, true)
			s := srv.Config.Handler.(*davService)
			m := fs.mounts[0]
			m.drive = &wopanFileRenameDrive{fakeDAVDrive: d}
			base := "/" + m.Alias + "/"
			wantDAV(t, srv.URL, "PUT", base+"source", "new", 201, nil)
			wantDAV(t, srv.URL, "PUT", base+"target", "old", 201, nil)
			a, _ := fs.lookup(ctx, base+"source")
			b, _ := fs.lookup(ctx, base+"target")
			r := overwriteRecord{Version: 1, ID: randomKey(), Mount: mountForOverwrite(m), Method: "COPY", Phase: overwritePrepared,
				Source: overwriteLocation{Path: "/source", Parent: "0"}, Target: overwriteLocation{Path: "/target", Parent: "0"}, From: overwriteIdentity(a.entry), Original: overwriteIdentity(b.entry)}
			r.Original.Proof = renameProof{}
			if change == "restored before exit" {
				r.Phase = overwriteRestoring
			}
			r.Backup, r.Partial = overwriteNames(r.ID, r.Target.Path)
			if err := fs.overwrites.save(r, true); err != nil {
				t.Fatal(err)
			}
			if change != "intact" {
				if err := m.drive.Move(ctx, b.entry, "", r.Backup); err != nil {
					t.Fatal(err)
				}
				if change == "restored before exit" {
					if err := m.drive.Move(ctx, b.entry, "", "target"); err != nil {
						t.Fatal(err)
					}
				}
			}
			info, err := s.reviewBackup(ctx, r.ID, "")
			if err != nil || info.Size != 3 || info.ETag == "" || info.Backup != r.Backup {
				t.Fatal(info, err)
			}
			switch change {
			case "wrong account":
				m.Identity = "other"
			case "occupied":
				if _, err := d.Mkdir(ctx, "0", "target"); err != nil {
					t.Fatal(err)
				}
			case "changed":
				d.mu.Lock()
				e := d.entries[b.entry.ID]
				e.FID = "different"
				d.entries[b.entry.ID] = e
				d.mu.Unlock()
			}
			_, err = s.reviewBackup(ctx, r.ID, info.ETag)
			if change != "restore" && change != "intact" && change != "restored before exit" {
				if err == nil || len(fs.overwrites.pending()) != 1 {
					t.Fatal("stale or unsafe approval accepted")
				}
				return
			}
			if err != nil || len(fs.overwrites.pending()) != 0 {
				t.Fatal("legacy restore failed", err)
			}
			if got := string(wantDAV(t, srv.URL, "GET", base+"target", "", 200, nil)); got != "old" {
				t.Fatal(got)
			}
		})
	}
}
