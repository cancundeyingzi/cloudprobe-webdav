package main

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"path"
	"strings"
	"testing"
)

func TestReviewCommittedFileDoesNotDeleteCloudObjects(t *testing.T) {
	ctx := t.Context()
	p := newRecoveryFixture(t)
	before := p.original
	source := p.add(t, "source", "next")
	if err := p.drive.Move(ctx, before, "", "external"); err != nil {
		t.Fatal(err)
	}
	target := p.add(t, "target", "next")
	r := overwriteRecord{Version: 1, ID: randomKey(), Method: "COPY", Phase: overwriteCommitted,
		Mount: mountForOverwrite(p.mount), BackupDelete: backupDeletePending,
		Source: overwriteLocation{Path: "/source", Parent: "0"},
		Target: overwriteLocation{Path: "/target", Parent: "0"},
		From:   overwriteIdentity(source), Original: overwriteIdentity(before), Result: overwriteIdentity(target)}
	r.Backup, r.Partial = overwriteNames(r.ID, r.Target.Path)
	backup := p.drive.entries[before.ID]
	if err := p.fs.overwrites.save(r, true); err != nil {
		t.Fatal(err)
	}
	row, err := p.reviewBackup(ctx, r.ID, "")
	if err != nil || row.Action != "retain-missing" {
		t.Fatal(row, err)
	}
	if err = p.drive.Move(ctx, backup, "", r.Backup); err != nil {
		t.Fatal(err)
	}
	if _, err = p.reviewBackup(ctx, r.ID, row.ETag); err == nil {
		t.Fatal("accepted stale evidence after backup reappeared")
	}
	row, err = p.reviewBackup(ctx, r.ID, "")
	if err != nil || row.Action != "retain" {
		t.Fatal(row, err)
	}
	if _, err = p.reviewBackup(ctx, r.ID, row.ETag); err != nil {
		t.Fatal(err)
	}
	if len(p.fs.overwrites.pending()) != 0 || p.drive.entries[before.ID].Name != r.Backup ||
		p.drive.entries[target.ID].Name != "target" {
		t.Fatal("manual review must end only the local transaction")
	}
}

type dispatchFaultDrive struct {
	*fakeDAVDrive
	mode string
}

// A client-side EOF after ErrAbortHandler is not a synchronization point
// with the HTTP handler. Join it before replacing the drive or journal.
func restartDispatchFixture(t *testing.T, old *httptest.Server, base *fakeDAVDrive) *httptest.Server {
	t.Helper()
	old.Close()
	service := old.Config.Handler.(*davService)
	fs := service.fs
	m := fs.mounts[0]
	m.drive = base
	fs.invalidate(m)
	fs.overwrites = openOverwriteJournal(fs.overwrites.dir)
	next := httptest.NewServer(service)
	t.Cleanup(next.Close)
	return next
}

func (d *dispatchFaultDrive) Move(ctx context.Context, it davEntry, parent, name string) error {
	if name == "target" && !strings.HasPrefix(it.Name, "CloudProbe-backup-") {
		switch d.mode {
		case "interrupt":
			panic(http.ErrAbortHandler)
		case "reject":
			return mutationFailure(&apiBusinessError{Code: "4444", Message: "name refused"}, "RenameFileOrDirectory", false)
		case "unknown":
			return errors.New("missing acknowledgement")
		case "ack":
			// A successful submission can precede its visible effects.
			return nil
		case "drop", "replace", "extra":
			if it.Directory {
				kids, err := d.List(ctx, it.ID)
				if err != nil || len(kids) != 1 {
					return errors.New("fixture missing child")
				}
				if d.mode == "drop" {
					if err := d.fakeDAVDrive.Remove(ctx, kids[0]); err != nil {
						return err
					}
				}
				if d.mode == "replace" {
					d.mu.Lock()
					child := kids[0]
					child.FID = "foreign"
					d.entries[child.ID] = child
					d.contents[child.ID] = []byte("ext")
					d.mu.Unlock()
				}
				if d.mode == "extra" {
					if _, err := d.Mkdir(ctx, it.ID, "external"); err != nil {
						return err
					}
				}
			}
		case "intermediate crash", "intermediate unknown", "intermediate reject":
			if parent != "" {
				if d.mode == "intermediate crash" {
					panic(http.ErrAbortHandler)
				}
				if d.mode == "intermediate reject" {
					return &davNotExecuted{errors.New("refused")}
				}
				return errors.New("lost MoveFile reply")
			}
		}
	}
	return d.fakeDAVDrive.Move(ctx, it, parent, name)
}

func TestRecoveryBeforeFinalDispatch(t *testing.T) {
	const root = "/联通云盘-1/"
	for _, method := range []string{"COPY", "MOVE"} {
		for _, mode := range []string{"interrupt", "reject", "unknown", "ack"} {
			for _, dir := range []bool{false, true} {
				kind := "file"
				if dir {
					kind = "directory"
				}
				t.Run(method+"/"+mode+"/"+kind, func(t *testing.T) {
					srv, base, fs := testDAVService(t, true)
					m := fs.mounts[0]
					suffix := ""
					if dir {
						wantDAV(t, srv.URL, "MKCOL", root+"source", "", 201, nil)
						wantDAV(t, srv.URL, "MKCOL", root+"target", "", 201, nil)
						suffix = "/child"
					}
					wantDAV(t, srv.URL, "PUT", root+"source"+suffix, "new", 201, nil)
					wantDAV(t, srv.URL, "PUT", root+"target"+suffix, "old", 201, nil)
					m.drive = &dispatchFaultDrive{fakeDAVDrive: base, mode: mode}
					req, err := http.NewRequestWithContext(t.Context(), method, srv.URL+"/dav"+root+"source", nil)
					if err != nil {
						t.Fatal(err)
					}
					req.SetBasicAuth("tester", "test-password-123")
					req.Header.Set("Destination", "/dav"+root+"target")
					req.Header.Set("Overwrite", "T")
					req.Header.Set("Depth", "infinity")
					res, err := http.DefaultClient.Do(req)
					if err == nil {
						res.Body.Close()
						if mode == "interrupt" || res.StatusCode < 400 {
							t.Fatal("unexpected successful dispatch", res.StatusCode)
						}
					} else if mode != "interrupt" {
						t.Fatal(err)
					}
					srv = restartDispatchFixture(t, srv, base)
					records := fs.overwrites.pending()
					if mode == "reject" {
						if len(records) != 0 {
							t.Fatal("confirmed rejection left a lock")
						}
					} else {
						if len(records) != 1 {
							t.Fatal("expected one pending record", records)
						}
						r := records[0]
						done, err := fs.recoverOverwrite(t.Context(), m, r)
						if mode == "interrupt" {
							if err != nil || !done {
								t.Fatal("resume", err)
							}
						} else {
							if done || err == nil {
								t.Fatal("uncertain operation silently replayed")
							}
							wantDAV(t, srv.URL, "DELETE", root+"target", "", 423, nil)
							svc := srv.Config.Handler.(*davService)
							info, err := svc.reviewBackup(t.Context(), r.ID, "")
							if err != nil || info.Action != "rollback" {
								t.Fatal(info, err)
							}
							if _, err := svc.reviewBackup(t.Context(), r.ID, "stale"); err == nil {
								t.Fatal("stale approval accepted")
							}
							if _, err := svc.reviewBackup(t.Context(), r.ID, info.ETag); err != nil {
								t.Fatal(err)
							}
						}
						if done, err := fs.recoverOverwrite(t.Context(), m, r); done || err != nil {
							t.Fatal("repeated mutation", done, err)
						}
					}
					if len(fs.overwrites.pending()) > 0 {
						t.Fatal("dangling record")
					}
					for n, expected := range map[string]string{"source": "new", "target": "old"} {
						if got := string(wantDAV(t, srv.URL, "GET", root+n+suffix, "", 200, nil)); got != expected {
							t.Fatalf("%s %q", n, got)
						}
					}
					wantDAV(t, srv.URL, "PUT", root+"target"+suffix, "after", 201, nil)
				})
			}
		}
	}
}

func TestDirectoryCopyChecksPublishedChildren(t *testing.T) {
	const root = "/联通云盘-1/"
	for _, mode := range []string{"drop", "replace", "extra"} {
		t.Run(mode, func(t *testing.T) {
			server, base, fs := testDAVService(t, true)
			for _, dir := range []string{"source", "target"} {
				wantDAV(t, server.URL, "MKCOL", root+dir, "", 201, nil)
			}
			wantDAV(t, server.URL, "PUT", root+"source/child", "new", 201, nil)
			wantDAV(t, server.URL, "PUT", root+"target/child", "old", 201, nil)
			fs.mounts[0].drive = &dispatchFaultDrive{fakeDAVDrive: base, mode: mode}
			wantDAV(t, server.URL, "COPY", root+"source", "", 502, map[string]string{"Destination": "/dav" + root + "target", "Depth": "infinity"})
			if got := string(wantDAV(t, server.URL, "GET", root+"target/child", "", 200, nil)); got != "old" {
				t.Fatal("lost original", got)
			}
			if len(fs.overwrites.pending()) != 0 {
				t.Fatal("rollback failed")
			}
			list, _ := base.List(t.Context(), "0")
			kept := false
			for _, e := range list {
				if strings.HasPrefix(e.Name, "CloudProbe-partial-") {
					kept = true
				}
			}
			if !kept {
				t.Fatal("new tree not preserved")
			}
		})
	}
}

func TestWopanMoveIntermediateProtection(t *testing.T) {
	const root = "/联通云盘-1/"
	for _, mode := range []string{"intermediate crash", "intermediate unknown", "intermediate reject", "success", "occupied"} {
		for _, replace := range []bool{false, true} {
			kind := "create"
			if replace {
				kind = "replace"
			}
			t.Run(mode+"/"+kind, func(t *testing.T) {
				srv, base, fs := testDAVService(t, true)
				wantDAV(t, srv.URL, "MKCOL", root+"other", "", 201, nil)
				wantDAV(t, srv.URL, "PUT", root+"source", "new", 201, nil)
				if replace {
					wantDAV(t, srv.URL, "PUT", root+"other/target", "old", 201, nil)
				}
				if mode == "occupied" {
					wantDAV(t, srv.URL, "PUT", root+"target", "foreign", 201, nil)
				}
				m := fs.mounts[0]
				m.drive = &dispatchFaultDrive{fakeDAVDrive: base, mode: mode}
				r, err := http.NewRequestWithContext(t.Context(), "MOVE", srv.URL+"/dav"+root+"source", nil)
				if err != nil {
					t.Fatal(err)
				}
				r.Header.Set("Destination", "/dav"+root+"other/target")
				r.SetBasicAuth("tester", "test-password-123")
				res, err := http.DefaultClient.Do(r)
				if err == nil {
					res.Body.Close()
				} else if mode != "intermediate crash" {
					t.Fatal(err)
				}
				if mode == "success" {
					expected := 201
					if replace {
						expected = 204
					}
					if res.StatusCode != expected {
						t.Fatal(res.StatusCode)
					}
					if got := string(wantDAV(t, srv.URL, "GET", root+"other/target", "", 200, nil)); got != "new" {
						t.Fatal(got)
					}
					wantDAV(t, srv.URL, "GET", root+"source", "", 404, nil)
					wantDAV(t, srv.URL, "GET", root+"target", "", 404, nil)
					if len(fs.overwrites.pending()) != 0 {
						t.Fatal("completed move still pending")
					}
					return
				}
				if err == nil && res.StatusCode < 400 {
					t.Fatal("false success", res.StatusCode)
				}
				if mode == "intermediate crash" || mode == "intermediate unknown" {
					srv = restartDispatchFixture(t, srv, base)
					records := fs.overwrites.pending()
					if len(records) != 1 || records[0].Intermediate.ID == "" {
						t.Fatal(records)
					}
					rec := records[0]
					wantDAV(t, srv.URL, "DELETE", root+"target", "", 423, nil)
					if got := string(wantDAV(t, srv.URL, "GET", root+"target", "", 200, nil)); got != "new" {
						t.Fatal(got)
					}
					done, err := fs.recoverOverwrite(t.Context(), m, rec)
					if mode == "intermediate crash" {
						if !done || err != nil {
							t.Fatal(done, err)
						}
					} else {
						if done || err == nil {
							t.Fatal("unknown move was replayed")
						}
						svc := srv.Config.Handler.(*davService)
						info, err := svc.reviewBackup(t.Context(), rec.ID, "")
						if err != nil || info.Temporary != "target" {
							t.Fatal(info, err)
						}
						if _, err := svc.reviewBackup(t.Context(), rec.ID, info.ETag); err != nil {
							t.Fatal(err)
						}
					}
				}
				if len(fs.overwrites.pending()) != 0 {
					t.Fatal("pending", fs.overwrites.pending())
				}
				if got := string(wantDAV(t, srv.URL, "GET", root+"source", "", 200, nil)); got != "new" {
					t.Fatal("source lost", got)
				}
				if replace {
					if got := string(wantDAV(t, srv.URL, "GET", root+"other/target", "", 200, nil)); got != "old" {
						t.Fatal(got)
					}
				}
				if mode == "occupied" {
					if got := string(wantDAV(t, srv.URL, "GET", root+"target", "", 200, nil)); got != "foreign" {
						t.Fatal(got)
					}
				}
				wantDAV(t, srv.URL, "PUT", root+"target", "after", 201, nil)
			})
		}
	}
}

func TestDAVLegacyDispatchRequiresReview(t *testing.T) {
	for method, phase := range map[string]string{"MOVE": overwriteMoving, "COPY": overwritePublishing} {
		t.Run(method, func(t *testing.T) {
			ctx := t.Context()
			d, m, store, r := overwriteFixture(t, method, phase)
			dir := d.entries[r.From.ID]
			if method == "COPY" {
				var err error
				dir, err = d.Mkdir(ctx, m.Root, r.Partial)
				if err != nil {
					t.Fatal(err)
				}
				r.Result = overwriteIdentity(dir)
			}
			if err := store.save(r, true); err != nil {
				t.Fatal(err)
			}
			fs := &davFS{mounts: []*davMount{m}, overwrites: openOverwriteJournal(store.dir)}
			if done, err := fs.recoverOverwrite(ctx, m, r); err == nil || done {
				t.Fatal("legacy record automatically accepted")
			}
			svc := &davService{fs: fs}
			info, err := svc.reviewBackup(ctx, r.ID, "")
			if err != nil || info.Action != "restore-only" {
				t.Fatal(info, err)
			}
			if _, err := d.Mkdir(ctx, dir.ID, "new-content"); err != nil {
				t.Fatal(err)
			}
			if _, err := svc.reviewBackup(ctx, r.ID, info.ETag); err == nil {
				t.Fatal("accepted stale review")
			}
			info, err = svc.reviewBackup(ctx, r.ID, "")
			if err != nil {
				t.Fatal(err)
			}
			if _, err := svc.reviewBackup(ctx, r.ID, info.ETag); err != nil {
				t.Fatal(err)
			}
			children, err := d.List(ctx, dir.ID)
			if err != nil || len(children) != 1 || d.entries[dir.ID].Name != dir.Name ||
				d.entries[r.Original.ID].Name != "target" || len(fs.overwrites.pending()) != 0 {
				t.Fatal("incorrect manual rollback", err)
			}
		})
	}
}

func TestWopanMoveDirectoryRecovery(t *testing.T) {
	for _, mode := range []string{"before-save", "before-return", "after-return", "stale-source", "changed-child", "changed-backup", "occupied"} {
		t.Run(mode, func(t *testing.T) {
			ctx := t.Context()
			d, m, store, r := overwriteFixture(t, "MOVE", overwriteMoving)
			dst, err := d.Mkdir(ctx, m.Root, "other")
			if err != nil {
				t.Fatal(err)
			}
			r.Target = overwriteLocation{Path: "/other/target", Parent: dst.ID}
			if err := d.Move(ctx, d.entries[r.Original.ID], dst.ID, r.Backup); err != nil {
				t.Fatal(err)
			}
			if _, err := d.Mkdir(ctx, r.From.ID, "child"); err != nil {
				t.Fatal(err)
			}
			r.SourceTree, err = overwriteTreeVersion(ctx, d, r.From.ID)
			if err != nil {
				t.Fatal(err)
			}
			renamer := &renameTimestampDrive{fakeDAVDrive: d}
			m.drive = renamer
			source := d.entries[r.From.ID]
			if err := renamer.Move(ctx, source, "", "target"); err != nil {
				t.Fatal(err)
			}
			mid := d.entries[source.ID]
			r.Intermediate = overwriteIdentity(mid)
			conflict := false
			switch mode {
			case "before-save":
				r.Intermediate = overwriteObject{}
			case "before-return":
				r.Phase = overwriteReturning
			case "after-return":
				r.Phase = overwriteReturning
				if err := renamer.Move(ctx, mid, "", "source"); err != nil {
					t.Fatal(err)
				}
			case "stale-source":
				conflict = true
				d.entries[source.ID] = source
			case "changed-child", "changed-backup", "occupied":
				conflict = true
				parent, name := source.ID, "external"
				if mode == "changed-backup" {
					parent = r.Original.ID
				} else if mode == "occupied" {
					parent, name = m.Root, "source"
				}
				if _, err := d.Mkdir(ctx, parent, name); err != nil {
					t.Fatal(err)
				}
			}
			if err := store.save(r, true); err != nil {
				t.Fatal(err)
			}
			fs := &davFS{mounts: []*davMount{m}, overwrites: openOverwriteJournal(store.dir)}
			before := d.entries[source.ID]
			done, err := fs.recoverOverwrite(ctx, m, r)
			if conflict {
				if done || err == nil || len(fs.overwrites.pending()) != 1 || d.entries[source.ID].Name != before.Name ||
					d.entries[r.Original.ID].Name != r.Backup {
					t.Fatal("unexpected rollback", done, err)
				}
				return
			}
			if !done || err != nil || len(fs.overwrites.pending()) != 0 || d.entries[source.ID].Name != "source" ||
				d.entries[r.Original.ID].Name != "target" || d.parents[r.Original.ID] != dst.ID {
				t.Fatal("directory not restored", done, err)
			}
		})
	}
}

type hiddenBackupDrive struct {
	*fakeDAVDrive
	hidden bool
}

func (d *hiddenBackupDrive) List(ctx context.Context, parent string) ([]davEntry, error) {
	items, err := d.fakeDAVDrive.List(ctx, parent)
	if d.hidden {
		for i, entry := range items {
			if strings.HasPrefix(entry.Name, "CloudProbe-backup-") {
				d.hidden = false
				return append(items[:i], items[i+1:]...), err
			}
		}
	}
	return items, err
}

func TestDAVOverwriteBackupInitiallyMissing(t *testing.T) {
	ctx := t.Context()
	d, m, store, r := overwriteFixture(t, "COPY", overwriteCommitted)
	target, err := d.Mkdir(ctx, m.Root, "target")
	if err != nil {
		t.Fatal(err)
	}
	r.Result = overwriteIdentity(target)
	r.ResultTree, err = overwriteTreeVersion(ctx, d, target.ID)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.save(r, true); err != nil {
		t.Fatal(err)
	}
	m.drive = &hiddenBackupDrive{fakeDAVDrive: d, hidden: true}
	fs := &davFS{mounts: []*davMount{m}, overwrites: openOverwriteJournal(store.dir)}
	done, err := fs.recoverOverwrite(ctx, m, r)
	if _, exists := d.entries[r.Original.ID]; exists || err != nil || !done {
		t.Fatal("backup orphaned on transiently empty listing", err)
	}
}

func TestDirectoryCleanupAfterRestartChecksPublishedTree(t *testing.T) {
	for _, mode := range []string{"legacy", "removed", "external", "same"} {
		t.Run(mode, func(t *testing.T) {
			ctx := t.Context()
			drive, m, store, r := overwriteFixture(t, "COPY", overwriteCommitted)
			target, err := drive.Mkdir(ctx, m.Root, "target")
			if err != nil {
				t.Fatal(err)
			}
			child, err := drive.Mkdir(ctx, target.ID, "child")
			if err != nil {
				t.Fatal(err)
			}
			r.Result = overwriteIdentity(target)
			if mode != "legacy" {
				r.ResultTree, err = overwriteTreeVersion(ctx, drive, target.ID)
				if err != nil {
					t.Fatal(err)
				}
			}
			if err = store.save(r, true); err != nil {
				t.Fatal(err)
			}
			switch mode {
			case "removed":
				if err = drive.Remove(ctx, child); err != nil {
					t.Fatal(err)
				}
			case "external":
				if _, err = drive.Mkdir(ctx, target.ID, "other"); err != nil {
					t.Fatal(err)
				}
			}
			fs := &davFS{mounts: []*davMount{m}, overwrites: openOverwriteJournal(store.dir)}
			done, err := fs.recoverOverwrite(ctx, m, r)
			if mode == "same" {
				if !done || err != nil {
					t.Fatal(done, err)
				}
				return
			}
			if done || err == nil || len(fs.overwrites.pending()) != 1 {
				t.Fatal("invalid commit accepted", done, err)
			}
			if mode == "legacy" {
				svc := &davService{fs: fs}
				info, err := svc.reviewBackup(ctx, r.ID, "")
				if err != nil || info.Action != "retain" {
					t.Fatal(info, err)
				}
				if _, err = drive.Mkdir(ctx, target.ID, "late"); err != nil {
					t.Fatal(err)
				}
				if _, err = svc.reviewBackup(ctx, r.ID, info.ETag); err == nil {
					t.Fatal("stale confirmation")
				}
				info, err = svc.reviewBackup(ctx, r.ID, "")
				if err != nil {
					t.Fatal(err)
				}
				if _, err = svc.reviewBackup(ctx, r.ID, info.ETag); err != nil {
					t.Fatal(err)
				}
			}
			if drive.entries[r.Original.ID].Name != path.Base(r.Backup) {
				t.Fatal("original lost")
			}
		})
	}
}
