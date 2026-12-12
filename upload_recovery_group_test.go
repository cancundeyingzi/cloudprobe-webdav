package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

type recoveryFixture struct {
	*davService
	srv      *httptest.Server
	app      *guiApp
	drive    *wopanFileRenameDrive
	mount    *davMount
	dir      string
	original davEntry
}

func (p *recoveryFixture) add(t *testing.T, name, value string) davEntry {
	t.Helper()
	f, err := os.CreateTemp(t.TempDir(), "body")
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	if _, err = f.WriteString(value); err != nil {
		t.Fatal(err)
	}
	e, err := p.drive.fakeDAVDrive.Upload(t.Context(), "0", name, f)
	if err != nil {
		t.Fatal(err)
	}
	return e
}

func newRecoveryFixture(t *testing.T) *recoveryFixture {
	t.Helper()
	srv, base, fs := testDAVService(t, true)
	g := &guiApp{data: t.TempDir(), host: "localhost", nonce: "fixture"}
	g.dav = &davManager{app: g, fs: fs, run: &davServerRun{server: srv.Config}, mounts: fs.mounts}
	fs.spool = filepath.Join(g.data, "webdav-spool")
	m := fs.mounts[0]
	d := &wopanFileRenameDrive{fakeDAVDrive: base}
	m.drive = d
	p := &recoveryFixture{davService: srv.Config.Handler.(*davService), srv: srv, app: g, drive: d, mount: m, dir: filepath.Join(fs.spool, "resume")}
	p.original = p.add(t, "target", "old")
	return p
}

func (p *recoveryFixture) target() string { return "/" + p.mount.Alias + "/target" }

func (p *recoveryFixture) checkpoint(t *testing.T, value string, committed, legacy bool) *uploadCheckpoint {
	t.Helper()
	ctx := t.Context()
	original := p.original
	stage := p.add(t, "CloudProbe-upload-"+value, value)
	key := uploadCheckpointKeyFor(p.mount, "0", "target", fmt.Sprintf("memory:%d", len(value)))
	cp := &uploadCheckpoint{file: filepath.Join(p.dir, key+".bin"), data: uploadCheckpointData{
		Version: 1, Key: key, Provider: "wopan", Account: p.mount.Identity, Parent: "0", Target: p.target(), TargetName: "target", Stage: stage.Name,
		Original: &original, Uploaded: &stage, Size: stage.Size, Mode: "memory", Parts: map[int64]string{1: stage.FID}, Hashes: map[int64]string{1: "fixture"}, Backup: "CloudProbe-backup-" + value,
	}}
	if err := p.drive.Move(ctx, original, "", cp.data.Backup); err != nil {
		t.Fatal(err)
	}
	if !legacy {
		cp.data.MountRoot = "0"
		cp.data.BackupETag, _ = (davInfo{p.drive.entries[original.ID]}).ETag(ctx)
	}
	if committed {
		if err := p.drive.Move(ctx, stage, "", "target"); err != nil {
			t.Fatal(err)
		}
		current := p.drive.entries[stage.ID]
		cp.data.Uploaded = &current
		p.original = current
	}
	if err := cp.saveLocked(); err != nil {
		t.Fatal(err)
	}
	if legacy {
		if err := cp.dropUploadClaim(); err != nil {
			t.Fatal(err)
		}
	}
	return cp
}

func (p *recoveryFixture) verify(t *testing.T, content string) {
	t.Helper()
	names, err := p.drive.List(t.Context(), "0")
	if err != nil || len(names) != 1 || names[0].Name != "target" {
		t.Fatal(names, err)
	}
	if got := string(wantDAV(t, p.srv.URL, "GET", p.target(), "", 200, nil)); got != content {
		t.Fatal(got)
	}
	wantDAV(t, p.srv.URL, "PUT", p.target(), "again", 201, nil)
}

func TestWopanPendingUploadGroups(t *testing.T) {
	for _, mode := range []string{"legacy alias", "legacy alias reset", "new alias", "multi", "multi reset", "multi interrupted", "missing stage", "immediate reset"} {
		t.Run(mode, func(t *testing.T) {
			p := newRecoveryFixture(t)
			missing := mode == "missing stage"
			c := p.checkpoint(t, "first", !missing, mode != "new alias" && !missing)
			want := "first"
			if missing {
				if err := p.drive.Remove(t.Context(), *c.data.Uploaded); err != nil {
					t.Fatal(err)
				}
				want = "old"
			}
			if strings.HasPrefix(mode, "multi") {
				last := p.checkpoint(t, "second", true, true)
				p.checkpoint(t, "last", true, true)
				want = "last"
				c = last
				if mode == "multi interrupted" {
					p.mount.drive = &postCommitFaultDrive{wopanFileRenameDrive: p.drive, mode: "remove"}
				}
			}
			p.mount.Alias = "new-alias"
			p.fs.loadPendingUploads()
			wantDAV(t, p.srv.URL, "PUT", p.target(), "protected", 423, nil)
			if mode == "multi interrupted" {
				if err := p.recoverUpload(t.Context(), p.dir, c.data.Key); err == nil {
					t.Fatal("delete fault ignored")
				}
				p.fs.pendingPUT.Clear()
				p.fs.loadPendingUploads()
				p.mount.drive = p.drive
			}
			if strings.Contains(mode, "reset") {
				if w := lifecycleRequest(p.app, "reset", c.data.Key); w.Code != 200 {
					t.Fatal(w.Code, w.Body.String())
				}
				history, err := filepath.Glob(filepath.Join(p.dir, "history", "*.bin"))
				if err != nil || len(history) != 1 {
					t.Fatal("expected one audit receipt", history, err)
				}
				record, err := readCheckpointHistory(history[0])
				if err != nil || record.Data.Key != c.data.Key || strings.Contains(record.State, "待核验") {
					t.Fatal("wrong or stale receipt", record.State, err)
				}
			} else if err := p.recoverUpload(t.Context(), p.dir, c.data.Key); err != nil {
				t.Fatal(err)
			}
			p.verify(t, want)
			for _, suffix := range []string{"*.bin", "*.bin.claim"} {
				if files, _ := filepath.Glob(filepath.Join(p.dir, suffix)); len(files) > 0 {
					t.Fatal("pending files remain", files)
				}
			}
		})
	}
}

func TestWopanPendingDamagedPageLog(t *testing.T) {
	p := newRecoveryFixture(t)
	c := p.checkpoint(t, "next", true, false)
	for i := int64(1); i <= checkpointBatch; i++ {
		c.data.Hashes[i] = "hash"
	}
	if err := c.saveLocked(); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(c.file + ".parts"); err != nil {
		t.Fatal(err)
	}
	p.fs.loadPendingUploads()
	if err := p.recoverUpload(t.Context(), p.dir, c.data.Key); err == nil {
		t.Fatal("incomplete checkpoint reconciled")
	}
	wantDAV(t, p.srv.URL, "PUT", p.target(), "disallowed", 423, nil)
	wantDAV(t, p.srv.URL, "PUT", "/"+p.mount.Alias+"/else", "other", 201, nil)
	read := terminationAPI(p.app, "GET", "upload-resume", nil, true)
	if !strings.Contains(read.Body.String(), "分片日志") || !strings.Contains(read.Body.String(), p.target()) {
		t.Fatal(read.Body.String())
	}
}

func TestWopanForgetRejectsAliasedKey(t *testing.T) {
	p := newRecoveryFixture(t)
	c := p.checkpoint(t, "next", false, false)
	p.fs.loadPendingUploads()
	if w := lifecycleRequest(p.app, "forget", strings.ToUpper(c.data.Key)); w.Code != 400 {
		t.Fatal("non-canonical key accepted", w.Code)
	}
	if w := lifecycleRequest(p.app, "forget", c.data.Key); w.Code != 409 {
		t.Fatal("readable checkpoint no longer protected", w.Code)
	}
	if _, err := readUploadCheckpoint(c.file); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(c.file + ".claim"); err != nil {
		t.Fatal(err)
	}
	wantDAV(t, p.srv.URL, "PUT", p.target(), "disallowed", 423, nil)
}

func TestWopanPendingCorruptClaims(t *testing.T) {
	for _, legacy := range []bool{false, true} {
		p := newRecoveryFixture(t)
		c := p.checkpoint(t, "next", false, legacy)
		if err := os.WriteFile(c.file, []byte("broken"), 0600); err != nil {
			t.Fatal(err)
		}
		p.fs.loadPendingUploads()
		wantDAV(t, p.srv.URL, "PUT", p.target(), "disallowed", 423, nil)
		otherStatus := 201
		if legacy {
			otherStatus = 423
		}
		wantDAV(t, p.srv.URL, "PUT", "/"+p.mount.Alias+"/else", "other", otherStatus, nil)
		if w := lifecycleRequest(p.app, "forget", c.data.Key); w.Code != 200 {
			t.Fatal(w.Code, w.Body.String())
		}
		if release, err := p.fs.reserve(t.Context(), p.target()); err != nil {
			t.Fatal(err)
		} else {
			release()
		}
	}
}

func TestWopanGroupConflictPreservesAllVersions(t *testing.T) {
	p := newRecoveryFixture(t)
	c := p.checkpoint(t, "first", true, true)
	last := p.checkpoint(t, "second", true, true)
	p.drive.mu.Lock()
	backup := p.drive.entries[last.data.Original.ID]
	backup.FID = "external"
	p.drive.entries[backup.ID] = backup
	p.drive.mu.Unlock()
	p.fs.loadPendingUploads()
	if err := p.recoverUpload(t.Context(), p.dir, c.data.Key); !errors.Is(err, errUploadConflict) {
		t.Fatal(err)
	}
	if list, err := p.drive.List(t.Context(), "0"); err != nil || len(list) != 3 {
		t.Fatal("removed a backup before validating the chain", err)
	}
	if w := lifecycleRequest(p.app, "reset", last.data.Key); w.Code == 200 {
		t.Fatal("reset ignored conflicting backup")
	}
	read := terminationAPI(p.app, "GET", "upload-resume", nil, true)
	if !strings.Contains(read.Body.String(), "冲突") {
		t.Fatal("missing conflict notice", read.Body.String())
	}
	review := lifecycleRequest(p.app, "review", last.data.Key)
	var signal struct{ Evidence string }
	if err := json.Unmarshal(review.Body.Bytes(), &signal); err != nil || signal.Evidence == "" {
		t.Fatal(review.Body.String(), err)
	}
	p.drive.mu.Lock()
	backup.Modified = backup.Modified.Add(time.Minute)
	p.drive.entries[backup.ID] = backup
	p.drive.mu.Unlock()
	approve := func() int {
		return terminationAPI(p.app, "POST", "upload-resume", map[string]any{"id": last.data.Key, "action": "archive", "evidence": signal.Evidence}, true).Code
	}
	if approve() == 200 {
		t.Fatal("accepted stale review")
	}
	review = lifecycleRequest(p.app, "review", last.data.Key)
	if err := json.Unmarshal(review.Body.Bytes(), &signal); err != nil || approve() != 200 {
		t.Fatal(review.Body.String(), err)
	}
	if list, err := p.drive.List(t.Context(), "0"); err != nil || len(list) != 3 {
		t.Fatal("manual review changed a cloud file")
	}
}

type omittedBackupDrive struct {
	*wopanFileRenameDrive
	misses, removes int
}

func (d *omittedBackupDrive) List(ctx context.Context, parent string) ([]davEntry, error) {
	entries, err := d.wopanFileRenameDrive.List(ctx, parent)
	if d.misses > 0 {
		for i, it := range entries {
			if strings.HasPrefix(it.Name, "CloudProbe-backup-") {
				d.misses--
				return append(entries[:i], entries[i+1:]...), err
			}
		}
	}
	return entries, err
}

func (d *omittedBackupDrive) Remove(ctx context.Context, it davEntry) error {
	d.removes++
	return d.wopanFileRenameDrive.Remove(ctx, it)
}

func TestWopanBackupAbsenceNeedsEvidence(t *testing.T) {
	for _, mode := range []string{"transient", "missing", "delete sent"} {
		t.Run(mode, func(t *testing.T) {
			p := newRecoveryFixture(t)
			c := p.checkpoint(t, "new", true, false)
			d := &omittedBackupDrive{wopanFileRenameDrive: p.drive, misses: 1}
			p.mount.drive = d
			if mode != "transient" {
				if err := p.drive.Remove(t.Context(), *c.data.Original); err != nil {
					t.Fatal(err)
				}
				if mode == "delete sent" {
					c.data.BackupDeleteStarted = true
					if err := c.saveLocked(); err != nil {
						t.Fatal(err)
					}
				}
			}
			dfile := &davFile{ctx: context.WithValue(t.Context(), uploadCheckpointKey{}, c), fs: p.fs, name: p.target(), node: davNode{mount: p.mount, parent: "0", entry: davEntry{Item: Item{Name: "target"}}}, committed: c.data.Uploaded}
			err := dfile.cleanUploadBackup(c.data.Backup, c.data.Original)
			if mode == "missing" {
				if !errors.Is(err, errUploadConflict) || d.removes != 0 {
					t.Fatal("missing backup incorrectly settled", err)
				}
			} else if err != nil || mode == "transient" && d.removes != 1 || mode == "delete sent" && d.removes != 0 {
				t.Fatal(err, d.removes)
			}
		})
	}
}
