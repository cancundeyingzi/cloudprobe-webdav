package main

import (
	"os"
	"testing"
)

func TestMobileUploadCheckpointLeaseAndIdentityAcrossRootSpellings(t *testing.T) {
	cloud := newMobileResumeCloud(t)
	root, err := cloud.Mkdir(t.Context(), "root", "published")
	if err != nil {
		t.Fatal(err)
	}
	child, err := cloud.Mkdir(t.Context(), root.ID, "child")
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	body, err := os.CreateTemp(dir, "upload-*")
	if err != nil {
		t.Fatal(err)
	}
	defer body.Close()
	makeFile := func(configured, account, path string) *davFile {
		t.Helper()
		m := &davMount{Alias: "mobile", Identity: account, Provider: "mobile", Root: configured, Writable: true, drive: cloud.boundDrive(t)}
		if _, err := prepareMobileSubmount(t.Context(), m, nil); err != nil {
			t.Fatal(err)
		}
		fs := &davFS{mounts: []*davMount{m}, spool: dir}
		parent, name, err := fs.parent(t.Context(), path)
		if err != nil {
			t.Fatal(err)
		}
		return &davFile{fs: fs, name: path, ctx: t.Context(), tmp: body, node: davNode{mount: m, parent: parent.entry.ID, entry: davEntry{Item: Item{Name: name}}}}
	}
	const target = "/mobile/child/file"
	raw := makeFile(root.ID, "account", target)
	prefixed := makeFile("channel1:"+root.ID, "account", target)
	const signature = "body-A"
	c, release, err := raw.openCheckpointFor(signature, 9, "disk")
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	if c.data.Parent != child.ID {
		t.Fatalf("disk parent = %q, want native %q", c.data.Parent, child.ID)
	}
	c.data.Channel = "" // An existing mobile V1 checkpoint predates the marker.
	if err := c.setSession(mobileCheckpointSession{Kind: "mobile", PartSize: 5 << 20}); err != nil {
		t.Fatal(err)
	}
	if err := c.confirm(1, "confirmed"); err != nil {
		t.Fatal(err)
	}
	if _, unlock, err := prefixed.openCheckpointFor(signature, 9, "disk"); err == nil {
		unlock()
		t.Fatal("the same task acquired a second lease under a different spelling")
	}
	release()
	resumed, unlock, err := prefixed.openCheckpointFor(signature, 9, "disk")
	if err != nil {
		t.Fatal(err)
	}
	defer unlock()
	if resumed.file != c.file || resumed.data.Stage != c.data.Stage || resumed.data.Parts[1] != "confirmed" || resumed.data.Channel != mobileBoundChannel {
		t.Fatal("the second spelling did not reuse the legacy checkpoint")
	}
	for _, tc := range []struct{ account, path, signature string }{
		{"other-account", target, signature}, {"account", "/mobile/file", signature},
		{"account", "/mobile/child/other", signature}, {"account", target, "body-B"},
	} {
		other := makeFile("channel1:"+root.ID, tc.account, tc.path)
		fresh, closeOther, err := other.openCheckpointFor(tc.signature, 9, "disk")
		if err != nil {
			t.Fatal(err)
		}
		closeOther()
		if fresh.file == resumed.file || len(fresh.data.Parts) != 0 {
			t.Fatalf("unrelated task reused native progress: %+v", tc)
		}
	}
}

func TestMobileCheckpointStoresNativeIDsForPrefixedEntries(t *testing.T) {
	p := legacyMobileCheckpoint(t, false)
	fs := p.gui.dav.run.server.Handler.(*davService).fs
	m := fs.mounts[0]
	old, err := fs.lookup(t.Context(), "/mobile/inner/"+p.record.data.Backup)
	if err != nil {
		t.Fatal(err)
	}
	uploaded, err := fs.lookup(t.Context(), "/mobile/inner/"+p.record.data.Stage)
	if err != nil {
		t.Fatal(err)
	}
	tmp, err := os.CreateTemp(t.TempDir(), "upload-*")
	if err != nil {
		t.Fatal(err)
	}
	defer tmp.Close()
	d := &davFile{fs: fs, name: "/mobile/inner/new.bin", ctx: t.Context(), tmp: tmp, original: &old.entry,
		node: davNode{mount: m, parent: old.parent, entry: davEntry{Item: Item{Name: "new.bin"}}}}
	c, closeFile, err := d.openCheckpointFor("different-body", 9, "disk")
	if err != nil {
		t.Fatal(err)
	}
	defer closeFile()
	if err := c.saveUploaded(&uploaded.entry); err != nil {
		t.Fatal(err)
	}
	closeFile()
	saved, err := readUploadCheckpoint(c.file)
	if err != nil {
		t.Fatal(err)
	}
	if saved.data.Parent != "inner" || saved.data.Original.ID != p.record.data.Original.ID ||
		saved.data.Uploaded.ID != p.record.data.Uploaded.ID || saved.data.Channel != mobileBoundChannel {
		t.Fatalf("unexpected persisted parent or objects: parent=%s old=%s uploaded=%s channel=%s",
			saved.data.Parent, saved.data.Original.ID, saved.data.Uploaded.ID, saved.data.Channel)
	}
}
