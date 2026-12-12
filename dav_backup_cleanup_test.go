package main

import (
	"context"
	"errors"
	"testing"
)

// Simulate external writes without touching the directory's own validator.
type cleanupRaceDrive struct {
	*fakeDAVDrive
	mode                           string
	backupID, targetID, externalID string
	hidden, removes                int
}

func (d *cleanupRaceDrive) List(ctx context.Context, parent string) ([]davEntry, error) {
	if d.externalID == "" {
		switch {
		case d.mode == "backup drift" && parent == d.targetID:
			if err := d.addExternal(ctx, d.backupID); err != nil {
				return nil, err
			}
		case d.mode == "target drift" && parent == d.backupID:
			if err := d.addExternal(ctx, d.targetID); err != nil {
				return nil, err
			}
		}
	}
	if d.mode == "lost acknowledgement" && d.removes != 0 {
		return nil, errors.New("listing unavailable after dispatch")
	}
	list, err := d.fakeDAVDrive.List(ctx, parent)
	if d.hidden > 0 {
		for i, e := range list {
			if e.ID == d.backupID {
				d.hidden--
				return append(list[:i], list[i+1:]...), err
			}
		}
	}
	return list, err
}

func (d *cleanupRaceDrive) addExternal(ctx context.Context, parent string) error {
	entry, err := d.Mkdir(ctx, parent, "external")
	d.externalID = entry.ID
	return err
}

func (d *cleanupRaceDrive) Remove(ctx context.Context, e davEntry) error {
	d.removes++
	switch d.mode {
	case "refusal":
		d.hidden = 1
		return &davNotExecuted{errors.New("delete refused")}
	case "unknown":
		d.hidden = 1
		return errors.New("delete acknowledgement lost")
	case "invisible success":
		d.hidden = 1
		return nil
	case "backup conflict":
		d.hidden = 1
		return d.addExternal(ctx, d.backupID)
	case "target conflict":
		d.hidden = 1
		return d.addExternal(ctx, d.targetID)
	case "lost acknowledgement":
		if err := d.fakeDAVDrive.Remove(ctx, e); err != nil {
			return err
		}
		return errors.New("delete acknowledgement lost")
	}
	return d.fakeDAVDrive.Remove(ctx, e)
}

func TestDAVBackupCleanupEvidence(t *testing.T) {
	for _, tc := range []struct {
		mode     string
		state    string
		removes  int
		pending  bool
		conflict bool
	}{
		{"backup drift", backupDeletePending, 0, false, true},
		{"target drift", backupDeletePending, 0, false, true},
		{"not dispatched", backupDeletePending, 0, false, false},
		{"refusal", backupDeletePending, 1, true, false},
		{"unknown", backupDeleteIntent, 1, true, false},
		{"invisible success", backupDeleteIntent, 1, true, false},
		{"backup conflict", backupDeleteIntent, 1, false, true},
		{"target conflict", backupDeleteIntent, 1, false, true},
		{"lost acknowledgement", backupDeleteIntent, 1, true, false},
	} {
		t.Run(tc.mode, func(t *testing.T) {
			ctx := t.Context()
			base, m, store, r := overwriteFixture(t, "COPY", overwriteBackedUp)
			dst, err := base.Mkdir(ctx, m.Root, "target")
			if err != nil {
				t.Fatal(err)
			}
			r.ResultTree, err = overwriteTreeVersion(ctx, base, dst.ID)
			if err != nil {
				t.Fatal(err)
			}
			r.Result = overwriteIdentity(dst)
			if err = store.save(r, true); err != nil {
				t.Fatal(err)
			}
			o := &davOverwrite{mount: m, journal: store, record: r}
			backup := base.entries[r.Original.ID]
			if err = o.recordCommit(overwriteSnapshot{target: &dst, backup: &backup}); err != nil {
				t.Fatal(err)
			}
			d := &cleanupRaceDrive{fakeDAVDrive: base, mode: tc.mode, backupID: backup.ID, targetID: dst.ID}
			if tc.mode == "not dispatched" {
				d.hidden = 3
			}
			m.drive = d
			recoverOnce := func() (bool, error) {
				fs := &davFS{mounts: []*davMount{m}, overwrites: openOverwriteJournal(store.dir)}
				record, ok := fs.overwrites.current(r.ID)
				if !ok {
					t.Fatal("missing committed journal", fs.overwrites.loadErr)
				}
				return fs.recoverOverwrite(ctx, m, record)
			}
			done, err := recoverOnce()
			if done || err == nil || d.removes != tc.removes || errors.Is(err, errOverwriteCleanupPending) != tc.pending {
				t.Fatalf("reconciliation: done=%v removes=%d err=%v", done, d.removes, err)
			}
			record, ok := openOverwriteJournal(store.dir).current(r.ID)
			if !ok || record.BackupDelete != tc.state {
				t.Fatal("incorrect persisted delete evidence", record.BackupDelete)
			}
			if tc.conflict {
				if d.externalID == "" || base.entries[d.externalID].Name != "external" || base.entries[backup.ID].Name != r.Backup {
					t.Fatal("lost protected backup or external edit")
				}
				return
			}
			if tc.mode == "refusal" {
				// A confirmed rejection is not a lost deletion reply, even
				// when the next process sees several consecutive omissions.
				d.hidden = 3
				if done, err := recoverOnce(); done || err == nil || d.removes != 1 {
					t.Fatal("settled a rejected removal", err)
				}
			}
			d.mode = ""
			if done, err := recoverOnce(); !done || err != nil {
				t.Fatal("retry", err)
			}
			if _, ok := base.entries[backup.ID]; ok || len(openOverwriteJournal(store.dir).pending()) != 0 {
				t.Fatal("backup left behind")
			}
			if tc.mode == "lost acknowledgement" && d.removes != 1 {
				t.Fatal("repeated a successful delete")
			}
		})
	}
}
