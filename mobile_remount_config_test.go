package main

import (
	"context"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

func TestMobileRemountRetainsVerifiedChannelAndPath(t *testing.T) {
	for _, oldRoot := range []string{"dir", "channel1:dir"} {
		t.Run(oldRoot, func(t *testing.T) {
			nextRoot := "dir"
			if oldRoot == "dir" {
				nextRoot = "channel1:dir"
			}
			d, web, bound := mobileMountTestChannels(t)
			web.add("dir", "/", "website copy", true)
			bound.add("dir", "root", "original", true)
			prior := &mobileMountRootProof{Channel: mobileBoundChannel, NativeID: "dir", Path: []string{"original"}, NativeIDs: oldRoot == "dir"}
			old := davSavedMount{Identity: "account", Alias: "sub", Root: oldRoot, MobileRoot: prior}
			next := davSavedMount{Identity: old.Identity, Alias: old.Alias, Root: nextRoot}
			p, err := previousMobileRoot([]davSavedMount{old}, next)
			if err != nil || p == nil || p.NativeIDs || p.Channel != prior.Channel || !slices.Equal(p.Path, prior.Path) || prior.NativeIDs != (oldRoot == "dir") {
				t.Fatalf("old=%+v next=%+v err=%v", prior, p, err)
			}
			if _, err := d.bindMountRoot(t.Context(), next.Root, p, ""); err != nil || len(web.lists) != 0 {
				t.Fatalf("lost original channel: other lists=%v err=%v", web.lists, err)
			}
			bound.add("dir", "root", "moved", true)
			fresh := &cloudChannelDrive{channels: d.channels}
			if _, err := fresh.bindMountRoot(t.Context(), next.Root, p, ""); err == nil || fresh.mountRoot != nil {
				t.Fatal("accepted an ID that moved away from the verified path")
			}
			fresh.channels[1].drive = nil
			if _, err := fresh.bindMountRoot(t.Context(), next.Root, p, mobileWebChannel); err == nil || len(web.lists) != 0 {
				t.Fatal("switched to the other channel when the original login disappeared")
			}
		})
	}
}

func TestMobileRemountSelectsOnlyMatchingHistory(t *testing.T) {
	bound := davSavedMount{Identity: "account", Alias: "bound", Root: "channel1:dir", MobileRoot: &mobileMountRootProof{Channel: mobileBoundChannel, NativeID: "dir", Path: []string{"bound"}}}
	web := davSavedMount{Identity: "account", Alias: "web", Root: "channel0:dir", MobileRoot: &mobileMountRootProof{Channel: mobileWebChannel, NativeID: "dir", Path: []string{"web"}}}
	for _, tc := range []struct {
		next      davSavedMount
		want      cloudChannelID
		ambiguous bool
	}{
		{davSavedMount{Identity: "account", Alias: "bound", Root: "dir"}, mobileBoundChannel, false},
		{davSavedMount{Identity: "account", Alias: "new", Root: "dir"}, "", true},
		{davSavedMount{Identity: "account", Alias: "bound", Root: "channel0:dir"}, mobileWebChannel, false},
		{davSavedMount{Identity: "other", Alias: "bound", Root: "dir"}, "", false},
		{davSavedMount{Identity: "account", Alias: "bound", Root: "another"}, "", false},
	} {
		proof, err := previousMobileRoot([]davSavedMount{web, bound}, tc.next)
		if (err != nil) != tc.ambiguous || tc.want == "" && proof != nil || tc.want != "" && (proof == nil || proof.Channel != tc.want) {
			t.Fatalf("next=%+v proof=%+v err=%v", tc.next, proof, err)
		}
	}
}

func TestPendingMobileOverwritePreservesMountSettings(t *testing.T) {
	for _, method := range []string{"COPY", "MOVE"} {
		t.Run(method, func(t *testing.T) {
			d, in := asyncFixture(t)
			a := guiAccount{Key: "mobile", Provider: "mobile", credentials: map[string]any{"user_id": "fixture"}}
			d.app.accounts[a.Key] = a
			oldRoot, nextRoot := "dir", "channel1:dir"
			if method == "MOVE" {
				oldRoot, nextRoot = nextRoot, oldRoot
			}
			original := davSavedMount{Identity: davIdentity(a), Alias: "sub", Root: oldRoot, Writable: true, MobileRoot: &mobileMountRootProof{
				NativeID: "dir", Channel: mobileBoundChannel, Path: []string{"folder"}, NativeIDs: oldRoot == "dir",
			}}
			file := filepath.Join(d.app.data, "webdav.json")
			before := davSavedConfig{Mounts: []davSavedMount{original}}
			if err := writeDAVConfig(file, before); err != nil {
				t.Fatal(err)
			}
			_, _, _, r := overwriteFixture(t, method, overwriteBackedUp)
			r.Mount = overwriteMount{Provider: "mobile", Account: original.Identity, Root: original.Root}
			r.Channel = mobileBoundChannel
			journal := openOverwriteJournal(filepath.Join(d.app.data, "webdav-overwrites"))
			if err := journal.save(r, true); err != nil {
				t.Fatal(err)
			}
			in.Mounts = []davMountInput{{Account: a.Key, Alias: original.Alias, Root: nextRoot, Writable: true}}
			if _, err := d.Start(t.Context(), in); err == nil || !strings.Contains(err.Error(), r.ID) || !strings.Contains(err.Error(), oldRoot) {
				t.Fatalf("switch should identify the pending record and original root: %v", err)
			}
			after, err := readDAVConfig(file)
			if err != nil || !sameDAVConfig(before, after) || d.run != nil {
				t.Fatalf("rejected settings were published: cfg=%+v run=%v err=%v", after, d.run, err)
			}
			// Only the obsolete overwrite journal requires the old root spelling.
			if err := d.overwrites.remove(r.ID); err != nil {
				t.Fatal(err)
			}
			put := &uploadCheckpoint{file: filepath.Join(d.app.data, "webdav-spool", "resume", "put.bin"),
				data: uploadCheckpointData{Version: 1, Key: "put", Account: original.Identity, Provider: "mobile", Parent: "dir", Parts: map[int64]string{1: ""}}}
			if err := put.saveLocked(); err != nil {
				t.Fatal(err)
			}
			d.mountLoader = func(_ context.Context, sel davMountInput, _ guiAccount) (*davMount, error) {
				return &davMount{Alias: sel.Alias, Identity: original.Identity, Root: sel.Root, Provider: "mobile"}, nil
			}
			if _, err := d.Start(t.Context(), in); err != nil {
				t.Fatal(err)
			}
			after, err = readDAVConfig(file)
			if err != nil || len(after.Mounts) != 1 || after.Mounts[0].Root != nextRoot || after.Mounts[0].MobileRoot == nil || after.Mounts[0].MobileRoot.Channel != mobileBoundChannel {
				t.Fatalf("switch after recovery: cfg=%+v err=%v", after, err)
			}
		})
	}
}

func TestMobileRemountIgnoresUnrelatedOverwrites(t *testing.T) {
	prior := davSavedMount{Identity: "account", Root: "dir", MobileRoot: &mobileMountRootProof{NativeID: "dir", Channel: mobileBoundChannel, Path: []string{"folder"}, NativeIDs: true}}
	original := overwriteMount{Provider: "mobile", Account: prior.Identity, Root: prior.Root}
	for _, tc := range []struct {
		mount   overwriteMount
		channel cloudChannelID
		newRoot string
	}{
		{overwriteMount{Provider: "mobile", Account: "another", Root: "dir"}, mobileBoundChannel, "channel1:dir"},
		{overwriteMount{Provider: "mobile", Account: "account", Root: "elsewhere"}, mobileBoundChannel, "channel1:dir"},
		{overwriteMount{Provider: "wopan", Account: "account", Root: "dir"}, "", "channel1:dir"},
		{original, mobileWebChannel, "channel1:dir"},
		{original, mobileBoundChannel, "channel0:dir"},
		{original, mobileBoundChannel, "channel1:other"},
		{original, mobileBoundChannel, "dir"},
	} {
		record := overwriteRecord{Method: "COPY", Mount: tc.mount, Channel: tc.channel}
		next := davSavedMount{Identity: prior.Identity, Root: tc.newRoot}
		if err := checkMobileOverwriteRootChanges([]davSavedMount{prior}, []davSavedMount{next}, []overwriteRecord{record}); err != nil {
			t.Fatalf("record=%+v newRoot=%s: %v", record, tc.newRoot, err)
		}
	}
}
