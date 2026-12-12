package main

import (
	"context"
	"errors"
	"strings"
	"testing"
)

type putDeleteEvidenceDrive struct {
	*wopanFileRenameDrive
	mode           string
	lists, removes int
}

func (d *putDeleteEvidenceDrive) List(ctx context.Context, parent string) ([]davEntry, error) {
	d.lists++
	if d.mode == "unavailable" && d.lists == 2 {
		return nil, errors.New("listing unavailable before removal")
	}
	entries, err := d.wopanFileRenameDrive.List(ctx, parent)
	visible := entries[:0]
	for _, it := range entries {
		if !strings.HasPrefix(it.Name, "CloudProbe-backup-") {
			visible = append(visible, it)
			continue
		}
		switch {
		case d.mode == "hidden", d.mode == "vanished" && d.lists >= 2, d.mode == "refused" && d.removes > 0:
			continue
		case d.mode == "changed" && d.lists == 2:
			it.FID = "other"
		}
		visible = append(visible, it)
	}
	return visible, err
}

func (d *putDeleteEvidenceDrive) Remove(ctx context.Context, e davEntry) error {
	d.removes++
	if d.mode == "refused" {
		return &davNotExecuted{errors.New("delete rejected")}
	}
	return d.wopanFileRenameDrive.Remove(ctx, e)
}

func TestWopanPUTRevokesUnissuedDelete(t *testing.T) {
	for _, mode := range []string{"unavailable", "vanished", "changed", "refused", "group refusal"} {
		t.Run(mode, func(t *testing.T) {
			p := newRecoveryFixture(t)
			cp := p.checkpoint(t, "new", true, false)
			d := &putDeleteEvidenceDrive{wopanFileRenameDrive: p.drive, mode: mode}
			p.mount.drive = d
			ctx := t.Context()
			var err error
			if mode == "group refusal" {
				last := p.checkpoint(t, "latest", true, false)
				d.mode = "refused"
				p.fs.loadPendingUploads()
				err = p.recoverUpload(ctx, p.dir, last.data.Key)
			} else {
				file := &davFile{
					ctx: context.WithValue(ctx, uploadCheckpointKey{}, cp), fs: p.fs, name: p.target(),
					node:      davNode{mount: p.mount, parent: "0", entry: davEntry{Item: Item{Name: "target"}}},
					committed: cp.data.Uploaded,
				}
				err = file.cleanUploadBackup(cp.data.Backup, cp.data.Original)
			}
			if err == nil || (d.removes > 0) != (d.mode == "refused") {
				t.Fatal("unexpected removal", d.removes, err)
			}
			fresh, err := readUploadCheckpoint(cp.file)
			if err != nil || fresh.data.BackupDeleteStarted {
				t.Fatal("retained a false deletion intent", err)
			}
			// Missing listings on the next boot must not release the path.
			d.mode = "hidden"
			p.fs.pendingPUT.Clear()
			p.fs.loadPendingUploads()
			if err := p.recoverUpload(ctx, p.dir, cp.data.Key); !errors.Is(err, errUploadConflict) {
				t.Fatal("unissued removal treated as settled", err)
			}
			wantDAV(t, p.srv.URL, "PUT", p.target(), "blocked", 423, nil)
			d.mode = ""
			if err := p.recoverUpload(ctx, p.dir, cp.data.Key); err != nil {
				t.Fatal(err)
			}
			want := "new"
			if mode == "group refusal" {
				want = "latest"
			}
			p.verify(t, want)
		})
	}
}

// Keep the first native snapshot stale after a lost rename reply. Simulate
// the delayed remote effect directly, never through another client write.
type latePUTDrive struct {
	*wopanFileRenameDrive
	mode                              string
	submitted                         davEntry
	publishes, observations, restores int
}

func (d *latePUTDrive) Move(ctx context.Context, it davEntry, parent, name string) error {
	if name == "target" {
		if strings.HasPrefix(it.Name, "CloudProbe-backup-") {
			d.restores++
		} else {
			d.publishes++
			d.submitted = it
			if d.mode == "refused" {
				return &davNotExecuted{errors.New("refused")}
			}
			return errors.New("rename acknowledgement lost")
		}
	}
	return d.wopanFileRenameDrive.Move(ctx, it, parent, name)
}

func (d *latePUTDrive) List(ctx context.Context, parent string) ([]davEntry, error) {
	if d.submitted.ID == "" {
		return d.wopanFileRenameDrive.List(ctx, parent)
	}
	d.observations++
	switch {
	case d.mode == "offline" && d.observations == 2:
		return nil, errors.New("listing unavailable")
	case d.mode == "late" && d.observations == 2, d.mode == "later" && d.observations == 3:
		if err := d.wopanFileRenameDrive.Move(ctx, d.submitted, "", "target"); err != nil {
			return nil, err
		}
		d.submitted = davEntry{}
	case d.mode == "ambiguous" && d.observations == 2:
		entries, err := d.wopanFileRenameDrive.List(ctx, parent)
		target := d.submitted
		target.Name = "target"
		return append(entries, target), err
	}
	return d.wopanFileRenameDrive.List(ctx, parent)
}

func TestWopanPUTDelayedCommitAcknowledgement(t *testing.T) {
	for _, tc := range []struct {
		mode                         string
		code, observations, restores int
	}{
		{"late", 201, 2, 0},
		{"later", 201, 3, 0},
		{"offline", 502, 2, 0},
		{"ambiguous", 502, 2, 0},
		{"stable", 502, 3, 1},
		{"refused", 502, 1, 1},
	} {
		t.Run(tc.mode, func(t *testing.T) {
			p := newRecoveryFixture(t)
			d := &latePUTDrive{wopanFileRenameDrive: p.drive, mode: tc.mode}
			p.mount.drive = d
			wantDAV(t, p.srv.URL, "PUT", p.target(), "replace", tc.code, nil)
			if d.publishes != 1 || d.restores != tc.restores || d.observations != tc.observations {
				t.Fatalf("publishes=%d observations=%d restores=%d", d.publishes, d.observations, d.restores)
			}
			list, err := p.drive.List(t.Context(), "0")
			if err != nil {
				t.Fatal(err)
			}
			target, err := uniqueNamedEntry(list, "target")
			if err != nil {
				t.Fatal(err)
			}
			switch {
			case tc.code == 201:
				if target == nil || len(list) != 1 || string(p.drive.contents[target.ID]) != "replace" {
					t.Fatal("late commit not recognized", list)
				}
			case tc.restores != 0:
				if target == nil || target.ID != p.original.ID {
					t.Fatal("original not restored", list)
				}
			default:
				if target != nil || len(list) != 2 || !strings.HasPrefix(p.drive.entries[p.original.ID].Name, "CloudProbe-backup-") {
					t.Fatal("uncertain state changed", list)
				}
			}
		})
	}
}
