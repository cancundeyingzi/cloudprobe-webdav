package main

import (
	"strings"
	"testing"
)

func TestPendingUploadProtectsRenamedMountAndForeignRoot(t *testing.T) {
	srv, _, fs := testDAVService(t, true)
	m := fs.mounts[0]
	v := uploadCheckpointData{Provider: "wopan", Account: m.Identity, MountRoot: m.Root, Parent: "0", Target: "/old/target", TargetName: "target",
		Stage: "CloudProbe-upload-123", Backup: "CloudProbe-backup-456", Original: &davEntry{}, Uploaded: &davEntry{}, Key: strings.Repeat("a", 64)}
	fs.trackUpload(&v)
	for _, entry := range []string{"target", v.Backup, v.Stage} {
		wantDAV(t, srv.URL, "PUT", "/"+m.Alias+"/"+entry, "other", 423, nil)
	}
	wantDAV(t, srv.URL, "PUT", "/"+m.Alias+"/unrelated", "body", 201, nil)
	other := &davMount{Provider: m.Provider, Identity: m.Identity, Root: "another-root", Alias: "new"}
	if err := fs.checkPendingUploads(t.Context(), []*davMount{other}, []string{"/new/object"}); err == nil {
		t.Fatal("remount bypassed unresolved transaction")
	}
	other.Identity = "unrelated"
	if err := fs.checkPendingUploads(t.Context(), []*davMount{other}, []string{"/new/target"}); err != nil {
		t.Fatal(err)
	}
}

func TestWopanPUTRejectsReplacedParentBeforePublication(t *testing.T) {
	srv, d, fs := testDAVService(t, true)
	const folder = "/联通云盘-1/dir"
	wantDAV(t, srv.URL, "MKCOL", folder, "", 201, nil)
	wantDAV(t, srv.URL, "PUT", folder+"/target", "old", 201, nil)
	node, err := fs.lookup(t.Context(), folder)
	if err != nil {
		t.Fatal(err)
	}
	driver := &wopanFileRenameDrive{fakeDAVDrive: d}
	fs.mounts[0].drive = driver
	driver.after = func(_ davEntry, name string) error {
		if strings.HasPrefix(name, "CloudProbe-backup-") {
			if err := d.Move(t.Context(), node.entry, "", "moved"); err != nil {
				return err
			}
			_, err := d.Mkdir(t.Context(), "0", "dir")
			return err
		}
		return nil
	}
	wantDAV(t, srv.URL, "PUT", folder+"/target", "next", 502, nil)
	all, err := d.List(t.Context(), node.entry.ID)
	if err != nil || len(all) != 2 {
		t.Fatal("lost backup or staged file", all, err)
	}
	for _, it := range all {
		if it.Name == "target" {
			t.Fatal("published into moved folder")
		}
	}
}
