package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"slices"
	"strings"
	"testing"
)

type mobileMountTestDrive struct {
	*fakeDAVDrive
	lists   []string
	listErr error
	urls    int
	writes  int
}

func (d *mobileMountTestDrive) List(ctx context.Context, id string) ([]davEntry, error) {
	d.lists = append(d.lists, id)
	if d.listErr != nil {
		return nil, d.listErr
	}
	return d.fakeDAVDrive.List(ctx, id)
}

func (d *mobileMountTestDrive) add(id, parent, name string, directory bool) {
	d.entries[id] = davEntry{Item: Item{ID: id, Name: name, Directory: directory}}
	d.parents[id] = parent
}

func (d *mobileMountTestDrive) URL(ctx context.Context, entry davEntry) (string, error) {
	d.urls++
	return d.fakeDAVDrive.URL(ctx, entry)
}

func (d *mobileMountTestDrive) Mkdir(ctx context.Context, parent, name string) (davEntry, error) {
	d.writes++
	return d.fakeDAVDrive.Mkdir(ctx, parent, name)
}

func (d *mobileMountTestDrive) Upload(ctx context.Context, parent, name string, f *os.File) (davEntry, error) {
	d.writes++
	return d.fakeDAVDrive.Upload(ctx, parent, name, f)
}

func (d *mobileMountTestDrive) Move(ctx context.Context, entry davEntry, parent, name string) error {
	d.writes++
	return d.fakeDAVDrive.Move(ctx, entry, parent, name)
}

func (d *mobileMountTestDrive) Remove(ctx context.Context, entry davEntry) error {
	d.writes++
	return d.fakeDAVDrive.Remove(ctx, entry)
}

func mobileMountTestChannels(t *testing.T) (*cloudChannelDrive, *mobileMountTestDrive, *mobileMountTestDrive) {
	t.Helper()
	web := &mobileMountTestDrive{fakeDAVDrive: newFakeDAV(t)}
	bound := &mobileMountTestDrive{fakeDAVDrive: newFakeDAV(t)}
	drive := &cloudChannelDrive{channels: []cloudChannel{
		{"官网", "/", web, mobileWebChannel}, {"绑定", "root", bound, mobileBoundChannel},
	}, nodes: make(map[string]cloudChannelNode)}
	return drive, web, bound
}

func TestMobileMountRootFromNativeListing(t *testing.T) {
	for _, root := range []string{"channel1:target", "target"} {
		t.Run(root, func(t *testing.T) {
			d, web, bound := mobileMountTestChannels(t)
			web.add("different", "/", "folder", true)
			if root != "target" {
				web.listErr = errors.New("offline")
			}
			bound.add("outer", "root", "folder", true)
			bound.add("target", "outer", "挂载目录", true)
			bound.add("doc", "target", "read.txt", false)
			proof, err := d.bindMountRoot(t.Context(), root, nil, "")
			if err != nil || proof.Channel != mobileBoundChannel || proof.NativeID != "target" ||
				!slices.Equal(proof.Path, []string{"folder", "挂载目录"}) {
				t.Fatalf("proof=%+v err=%v", proof, err)
			}
			if root != "target" && len(web.lists) != 0 || root == "target" && !slices.Equal(web.lists, []string{"/", "different"}) {
				t.Fatalf("unexpected web discovery %v", web.lists)
			}
			web.lists = nil
			doc := listedMobileEntry(t, d, root, "read.txt")
			if doc.Parent != root || doc.ID != "channel1:doc" || !d.matchesRenameParent(root, "/", doc.channelParent) {
				t.Fatalf("invalid DAV parent or entry %+v", doc)
			}
			routes := d.ReadRoutes(t.Context(), doc)
			if len(routes) != 1 || routes[0].Name != "绑定" {
				t.Fatalf("unexpected routes %+v", routes)
			}
			url, err := d.URL(t.Context(), doc)
			if err != nil || url != bound.server.URL+"/doc" {
				t.Fatalf("URL=%q err=%v", url, err)
			}
			if err := d.Move(t.Context(), doc, "", "renamed.txt"); err != nil {
				t.Fatal(err)
			}
			if _, err := d.Mkdir(t.Context(), root, "new"); err != nil {
				t.Fatal(err)
			}
			if _, err := d.ListExact(t.Context(), root); err != nil {
				t.Fatal(err)
			}
			for _, accountRoot := range []string{"/", "root"} {
				if _, err := d.Mkdir(t.Context(), accountRoot, "outside"); err == nil {
					t.Fatalf("allowed account root %q", accountRoot)
				}
			}
			bound.listErr = errors.New("offline")
			if _, err := d.List(t.Context(), root); err == nil || len(web.lists) != 0 {
				t.Fatalf("failed bound request fell back: lists=%v err=%v", web.lists, err)
			}
		})
	}
}

func TestMobileMountRootRejectsUnprovenIdentity(t *testing.T) {
	for _, tc := range []struct {
		name, root string
		setup      func(*mobileMountTestDrive, *mobileMountTestDrive)
	}{
		{"absent in both", "missing", func(web, bound *mobileMountTestDrive) {}},
		{"file instead of directory", "channel0:id", func(web, bound *mobileMountTestDrive) { web.add("id", "/", "file", false) }},
		{"both channels", "id", func(web, bound *mobileMountTestDrive) {
			web.add("id", "/", "first", true)
			bound.add("id", "root", "second", true)
		}},
		{"other channel unavailable", "id", func(web, bound *mobileMountTestDrive) {
			web.add("id", "/", "folder", true)
			bound.listErr = errors.New("offline")
		}},
		{"ambiguous ancestor", "channel0:id", func(web, bound *mobileMountTestDrive) {
			web.add("a", "/", "same", true)
			web.add("b", "/", "same", true)
			web.add("id", "a", "folder", true)
		}},
		{"wrong explicit channel", "channel1:id", func(web, bound *mobileMountTestDrive) { web.add("id", "/", "folder", true) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			d, web, bound := mobileMountTestChannels(t)
			tc.setup(web, bound)
			if _, err := d.bindMountRoot(t.Context(), tc.root, nil, ""); err == nil || d.mountRoot != nil {
				t.Fatalf("unverified root was bound: %+v, %v", d.mountRoot, err)
			}
		})
	}
}

func TestMobileMountRootRechecksSavedPath(t *testing.T) {
	d, web, bound := mobileMountTestChannels(t)
	bound.add("parent", "root", "original", true)
	bound.add("id", "parent", "folder", true)
	saved := &mobileMountRootProof{Channel: mobileBoundChannel, NativeID: "id", Path: []string{"original", "folder"}}
	d.channels[0].drive = nil
	if _, err := d.bindMountRoot(t.Context(), "id", saved, ""); err != nil {
		t.Fatal(err)
	}
	if len(web.lists) != 0 || !slices.Equal(bound.lists, []string{"root", "parent"}) {
		t.Fatalf("saved proof should list only path ancestors: %v %v", web.lists, bound.lists)
	}
	delete(bound.entries, "id")
	bound.add("replacement", "parent", "folder", true)
	fresh := &cloudChannelDrive{channels: d.channels}
	if _, err := fresh.bindMountRoot(t.Context(), "id", saved, ""); err == nil || fresh.mountRoot != nil {
		t.Fatalf("replacement at the same path was bound: %v", err)
	}
	bound.lists = nil
	if _, err := fresh.bindMountRoot(t.Context(), "channel0:id", saved, ""); err == nil || len(bound.lists) != 0 {
		t.Fatalf("wrong saved channel accepted: %v", err)
	}
	for _, root := range []string{"channel0:id", "id"} {
		if _, err := fresh.bindMountRoot(t.Context(), root, nil, ""); err == nil || len(bound.lists) != 0 {
			t.Fatalf("unavailable channel accepted for %q: %v", root, err)
		}
	}
	if _, err := fresh.bindMountRoot(t.Context(), "channel1:replacement", nil, ""); err != nil {
		t.Fatalf("explicit enabled channel rejected: %v", err)
	}
}

func TestMobileMountRootBareIDHasOnlyOneDirectory(t *testing.T) {
	for _, fileOnWeb := range []bool{true, false} {
		d, web, bound := mobileMountTestChannels(t)
		web.add("id", "/", "website", !fileOnWeb)
		bound.add("id", "root", "binding", fileOnWeb)
		proof, err := d.bindMountRoot(t.Context(), "id", nil, "")
		if err != nil || (proof.Channel == mobileBoundChannel) != fileOnWeb {
			t.Fatalf("fileOnWeb=%v proof=%+v err=%v", fileOnWeb, proof, err)
		}
	}
}

func TestMobileMountRootFailedBindingDisablesNativeDriver(t *testing.T) {
	d, web, _ := mobileMountTestChannels(t)
	d.channels[1].drive = nil
	// Even entries cached before a failed bind must be inaccessible.
	web.add("outside", "/", "outside", true)
	outside := listedMobileEntry(t, d, "/", "outside")
	web.lists = nil
	if _, err := d.bindMountRoot(t.Context(), "channel1:id", nil, ""); err == nil {
		t.Fatal("missing native channel was accepted")
	}
	for _, id := range []string{"channel1:id", "/", "root", outside.ID} {
		if _, err := d.List(t.Context(), id); err == nil {
			t.Fatalf("listed %q", id)
		}
		if _, err := d.ListExact(t.Context(), id); err == nil {
			t.Fatalf("listed exact %q", id)
		}
		if _, err := d.Mkdir(t.Context(), id, "unexpected"); err == nil {
			t.Fatalf("created folder in %q", id)
		}
	}
	if err := d.RemoveExact(t.Context(), outside); err == nil || len(web.lists) != 0 {
		t.Fatalf("used native driver after failed bind: lists=%v err=%v", web.lists, err)
	}
}

func TestMobileMountRootRejectsCachedObjectsMovedOutside(t *testing.T) {
	d, web, bound := mobileMountTestChannels(t)
	const root = "channel0:mount"
	web.add("mount", "/", "published", true)
	web.add("nested", "mount", "nested", true)
	web.add("doc", "nested", "held.txt", false)
	web.add("live", "mount", "live.txt", false)
	if _, err := d.bindMountRoot(t.Context(), root, nil, ""); err != nil {
		t.Fatal(err)
	}
	dir := listedMobileEntry(t, d, root, "nested")
	doc := listedMobileEntry(t, d, dir.ID, "held.txt")
	live := listedMobileEntry(t, d, root, "live.txt")
	routes := d.ReadRoutes(t.Context(), doc)
	// The former absolute path still returns the same native parent and file
	// IDs, but it now starts at a different mounted directory.
	web.add("mount", "/", "relocated", true)
	web.add("replacement", "/", "published", true)
	web.add("nested", "replacement", "nested", true)
	web.lists = nil
	f, err := os.CreateTemp(t.TempDir(), "upload")
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	ctx := t.Context()
	operations := map[string]func() error{
		"list":         func() error { _, err := d.List(ctx, dir.ID); return err },
		"exact list":   func() error { _, err := d.ListExact(ctx, dir.ID); return err },
		"resolve URL":  func() error { _, err := routes[0].Resolve(ctx); return err },
		"mkdir":        func() error { _, err := d.Mkdir(ctx, dir.ID, "new"); return err },
		"upload":       func() error { _, err := d.Upload(ctx, dir.ID, "file", f); return err },
		"remove":       func() error { return d.Remove(ctx, doc) },
		"exact remove": func() error { return d.RemoveExact(ctx, doc) },
		"rename":       func() error { return d.Move(ctx, doc, "", "renamed.txt") },
		"move source":  func() error { return d.Move(ctx, doc, root, "moved.txt") },
		"move target":  func() error { return d.Move(ctx, live, dir.ID, "moved.txt") },
	}
	for _, replaced := range []bool{false, true} {
		if replaced {
			web.add("new-nested", "mount", "nested", true)
			web.add("new-doc", "new-nested", "held.txt", false)
		}
		for name, op := range operations {
			if err := op(); err == nil {
				t.Fatalf("%s used a moved or replaced object, replacement=%v", name, replaced)
			}
		}
	}
	for _, id := range web.lists {
		if id != "mount" && id != "new-nested" {
			t.Fatalf("outside directory listed: %v", web.lists)
		}
	}
	if web.urls != 0 || web.writes != 0 || len(bound.lists) != 0 {
		t.Fatalf("outside native calls: urls=%d writes=%d other channel=%v", web.urls, web.writes, bound.lists)
	}
}

func TestMobileMountRootDiscoveryIsBoundedAndCancelable(t *testing.T) {
	d, web, bound := mobileMountTestChannels(t)
	for i := range mobileMountSearchLimit + 5 {
		id := fmt.Sprint(i)
		web.add(id, "/", id, true)
	}
	bound.add("target", "root", "folder", true)
	if _, err := d.bindMountRoot(t.Context(), "target", nil, ""); err == nil || !strings.Contains(err.Error(), "上限") || len(web.lists) != mobileMountSearchLimit {
		t.Fatalf("incomplete search: calls=%d err=%v", len(web.lists), err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := d.bindMountRoot(ctx, "target", nil, ""); !errors.Is(err, context.Canceled) || len(web.lists) != mobileMountSearchLimit {
		t.Fatalf("cancellation ignored: calls=%d err=%v", len(web.lists), err)
	}
}
