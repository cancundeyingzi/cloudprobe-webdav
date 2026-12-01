package main

import (
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

const mobileStagedBody = "verified-file-content"

type pendingMobileCheckpoint struct {
	gui    *guiApp
	server *httptest.Server
	cloud  *mobileResumeCloud
	record *uploadCheckpoint
}

// Seed the disk format produced by a bare-ID mount before checkpoints recorded
// a channel. Both retries and management actions must find and use these IDs.
func legacyMobileCheckpoint(t *testing.T, committed bool) pendingMobileCheckpoint {
	t.Helper()
	cloud := newMobileResumeCloud(t)
	original := davEntry{Item: Item{ID: "original", Name: "file.bin", Size: 3}}
	uploaded := davEntry{Item: Item{ID: "uploaded", Name: "CloudProbe-upload-fixture.bin", Size: int64(len(mobileStagedBody))}}
	const backup = "CloudProbe-backup-fixture.bin"
	cloud.entries["mount"] = davEntry{Item: Item{ID: "mount", Name: "published", Directory: true}}
	cloud.entries["inner"] = davEntry{Item: Item{ID: "inner", Name: "inner", Directory: true}}
	cloud.parents["mount"], cloud.parents["inner"] = "root", "mount"
	cloud.entries[original.ID], cloud.entries[uploaded.ID] = original, uploaded
	cloud.parents[original.ID], cloud.parents[uploaded.ID] = "inner", "inner"
	cloud.contents[original.ID], cloud.contents[uploaded.ID] = []byte("old"), []byte(mobileStagedBody)
	if err := cloud.Move(t.Context(), original, "", backup); err != nil {
		t.Fatal(err)
	}
	if committed {
		if err := cloud.Move(t.Context(), uploaded, "", original.Name); err != nil {
			t.Fatal(err)
		}
	}
	g := &guiApp{data: t.TempDir(), host: "localhost", nonce: "mobile-retirement"}
	server, _, fs := testDAVService(t, true)
	fs.spool = filepath.Join(g.data, "webdav-spool")
	m := fs.mounts[0]
	m.Alias, m.Provider, m.Root, m.drive = "mobile", "mobile", "channel1:mount", cloud.boundDrive(t)
	if _, err := prepareMobileSubmount(t.Context(), m, nil); err != nil {
		t.Fatal(err)
	}
	g.dav = &davManager{run: &davServerRun{server: server.Config}, mounts: fs.mounts}
	signature := fmt.Sprintf("%x", sha256.Sum256([]byte(mobileStagedBody)))
	keyData, _ := json.Marshal([]string{"mobile", m.Identity, "inner", original.Name, signature})
	key := fmt.Sprintf("%x", sha256.Sum256(keyData))
	c := &uploadCheckpoint{file: filepath.Join(fs.spool, "resume", key+".bin"), data: uploadCheckpointData{
		Version: 1, Key: key, Mode: "disk", Size: uploaded.Size, Parts: map[int64]string{},
		Stage: uploaded.Name, Original: &original, Uploaded: &uploaded, Backup: backup,
		Target: "/mobile/inner/file.bin", Account: m.Identity, Provider: "mobile", Parent: "inner", TargetName: original.Name,
	}}
	if err := c.saveLocked(); err != nil {
		t.Fatal(err)
	}
	return pendingMobileCheckpoint{g, server, cloud, c}
}

func TestMobileLegacyUploadedAndBackupAfterRemount(t *testing.T) {
	for _, action := range []string{"PUT", "reset"} {
		for _, phase := range []string{"staged", "committed", "backup-cleaned"} {
			t.Run(action+"/"+phase, func(t *testing.T) {
				p := legacyMobileCheckpoint(t, phase != "staged")
				c := p.record
				if phase == "backup-cleaned" {
					if err := p.cloud.Remove(t.Context(), *c.data.Original); err != nil {
						t.Fatal(err)
					}
				}
				wantID, wantBody := c.data.Uploaded.ID, mobileStagedBody
				if action == "PUT" {
					wantDAV(t, p.server.URL, "PUT", c.data.Target, mobileStagedBody, 201, nil)
				} else {
					if w := lifecycleRequest(p.gui, "reset", c.data.Key); w.Code != 200 {
						t.Fatalf("reset: %d %s", w.Code, w.Body.String())
					}
					if phase == "staged" {
						wantID, wantBody = c.data.Original.ID, "old"
					}
				}
				entries, err := p.cloud.List(t.Context(), c.data.Parent)
				if err != nil || len(entries) != 1 || entries[0].ID != wantID || entries[0].Name != c.data.TargetName {
					t.Fatalf("unexpected final objects: %+v, %v", entries, err)
				}
				if got := string(wantDAV(t, p.server.URL, "GET", c.data.Target, "", 200, nil)); got != wantBody {
					t.Fatalf("final content %q, want %q", got, wantBody)
				}
				if len(p.cloud.tasks) != 0 {
					t.Fatal("replayed an already uploaded body")
				}
				if _, err := os.Stat(c.file); !os.IsNotExist(err) {
					t.Fatalf("old active record survived completed recovery: %v", err)
				}
			})
		}
	}
}

func TestMobileCommittedPUTPreservesConflictingBackup(t *testing.T) {
	for _, change := range []string{"replacement", "changed-size"} {
		t.Run(change, func(t *testing.T) {
			p := legacyMobileCheckpoint(t, true)
			c := p.record
			backup := p.cloud.entries[c.data.Original.ID]
			body := "new" // The replacement has the same name and size as the old backup.
			if change == "replacement" {
				if err := p.cloud.Remove(t.Context(), backup); err != nil {
					t.Fatal(err)
				}
				backup.ID = "unrelated"
			} else {
				body = "changed-backup"
			}
			backup.Size = int64(len(body))
			p.cloud.entries[backup.ID], p.cloud.parents[backup.ID], p.cloud.contents[backup.ID] = backup, c.data.Parent, []byte(body)

			code, msg, _ := davRequest(t, p.server.URL, "PUT", c.data.Target, strings.NewReader(mobileStagedBody), nil)
			if code < 400 {
				t.Errorf("PUT accepted a conflicting backup: %d %s", code, msg)
			}
			saved, err := readUploadCheckpoint(c.file)
			if err != nil || saved.data.Original == nil || saved.data.Uploaded == nil || saved.data.Original.ID != c.data.Original.ID ||
				saved.data.Uploaded.ID != c.data.Uploaded.ID || saved.data.Backup != c.data.Backup {
				t.Fatalf("lost recovery record or its object identities: %v", err)
			}
			if p.cloud.entries[backup.ID].Name != c.data.Backup || string(p.cloud.contents[backup.ID]) != body ||
				p.cloud.entries[c.data.Uploaded.ID].Name != c.data.TargetName || string(p.cloud.contents[c.data.Uploaded.ID]) != mobileStagedBody {
				t.Fatal("PUT changed the conflicting backup or the committed target")
			}
			if len(p.cloud.tasks) != 0 {
				t.Fatal("PUT replayed an already uploaded body")
			}
		})
	}
}

func TestMobileRetirementRejectsUnrelatedIdentity(t *testing.T) {
	for _, kind := range []string{"account", "parent", "channel-marker", "website-mount", "target", "backup-version"} {
		t.Run(kind, func(t *testing.T) {
			p := legacyMobileCheckpoint(t, false)
			c := p.record
			switch kind {
			case "account":
				p.gui.dav.mounts[0].Identity = "different-account"
			case "parent":
				c.data.Parent = "different-parent"
			case "channel-marker":
				c.data.Channel = mobileWebChannel
			case "website-mount":
				// Give the website channel the same paths, native IDs and contents.
				// An unmarked legacy mobile record still belongs to the binding API.
				web := &mobileMountTestDrive{fakeDAVDrive: p.cloud.fakeDAVDrive}
				p.cloud.parents["mount"] = "/"
				m := p.gui.dav.mounts[0]
				m.Root, m.drive = "channel0:mount", &cloudChannelDrive{channels: mobileChannels(web, p.cloud.boundDrive(t))}
				if _, err := prepareMobileSubmount(t.Context(), m, nil); err != nil {
					t.Fatal(err)
				}
			case "target":
				entry := *c.data.Uploaded
				entry.ID, entry.Name = "unrelated", c.data.TargetName
				p.cloud.entries[entry.ID], p.cloud.parents[entry.ID] = entry, c.data.Parent
			case "backup-version":
				item := p.cloud.entries[c.data.Original.ID]
				item.Size++
				p.cloud.entries[item.ID] = item
			}
			if err := c.saveLocked(); err != nil {
				t.Fatal(err)
			}
			if w := lifecycleRequest(p.gui, "reset", c.data.Key); w.Code < 400 {
				t.Fatalf("unsafe reset succeeded: %s", w.Body.String())
			}
			if _, err := os.Stat(c.file); err != nil {
				t.Fatal("lost original recovery record", err)
			}
			if p.cloud.entries[c.data.Original.ID].Name != c.data.Backup || p.cloud.entries[c.data.Uploaded.ID].Name != c.data.Stage {
				t.Fatal("reset changed the original backup or staged file")
			}
			if kind == "target" && p.cloud.entries["unrelated"].Name != c.data.TargetName {
				t.Fatal("changed an unrelated file with the same name and size")
			}
		})
	}
}
