package main

import (
	"context"
	"errors"
	"strings"
	"testing"
)

type rejectedBackupDrive struct {
	*fakeDAVDrive
	mode  string
	tried []string
}

func (d *rejectedBackupDrive) Move(ctx context.Context, it davEntry, parent, name string) error {
	if !strings.HasPrefix(name, "CloudProbe-backup-") {
		return d.fakeDAVDrive.Move(ctx, it, parent, name)
	}
	d.tried = append(d.tried, name)
	if len(d.tried) == 1 || d.mode == "always" {
		switch d.mode {
		case "unknown":
			return errors.New("no reply")
		case "changed":
			d.mu.Lock()
			next := d.entries[it.ID]
			next.FID = "different bytes"
			d.entries[it.ID] = next
			d.mu.Unlock()
		case "already renamed":
			if err := d.fakeDAVDrive.Move(ctx, it, parent, name); err != nil {
				return err
			}
		}
		return mutationFailure(&apiBusinessError{Code: "4444", Message: "name rejected"}, "RenameFileOrDirectory", false)
	}
	return d.fakeDAVDrive.Move(ctx, it, parent, name)
}
func TestWopanGeneratedBackupNameRejection(t *testing.T) {
	for _, method := range []string{"PUT", "COPY", "MOVE"} {
		for _, mode := range []string{"once", "always", "unknown", "changed", "already renamed"} {
			t.Run(method+"/"+mode, func(t *testing.T) {
				srv, base, fs := testDAVService(t, true)
				const root = "/联通云盘-1/"
				wantDAV(t, srv.URL, "PUT", root+"source", "new", 201, nil)
				wantDAV(t, srv.URL, "PUT", root+"target", "old", 201, nil)
				d := &rejectedBackupDrive{fakeDAVDrive: base, mode: mode}
				fs.mounts[0].drive = d
				name, headers, want := root+"source", map[string]string{"Destination": "/dav" + root + "target", "Overwrite": "T"}, 204
				if method == "PUT" {
					name, headers, want = root+"target", nil, 201
				}
				if mode != "once" && mode != "already renamed" {
					want = 502
				}
				wantDAV(t, srv.URL, method, name, "new", want, headers)
				attempts := 1
				if mode == "once" || mode == "always" {
					attempts = 2
				}
				if len(d.tried) != attempts || attempts == 2 && d.tried[0] == d.tried[1] {
					t.Fatal("unexpected rename attempts", d.tried)
				}
				expected := "new"
				if want == 502 {
					expected = "old"
				}
				if got := string(wantDAV(t, srv.URL, "GET", root+"target", "", 200, nil)); got != expected {
					t.Fatalf("target %q", got)
				}
				if mode == "always" && len(fs.overwrites.pending()) != 0 {
					t.Fatal("confirmed rejection left path locked")
				}
			})
		}
	}
}
