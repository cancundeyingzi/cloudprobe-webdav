package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func batchFixture(dir string, n int) *uploadCheckpoint {
	key := fmt.Sprintf("%064x", n)
	return &uploadCheckpoint{file: filepath.Join(dir, key+".bin"), data: uploadCheckpointData{
		Version: 1, Key: key, Provider: "wopan", Stage: "CloudProbe-upload-" + key[:24],
		Mode: "memory", Hashes: map[int64]string{}, Parts: map[int64]string{},
	}}
}

func TestCheckpointLargeFilePages(t *testing.T) {
	const part = 5 << 20
	for _, gib := range []int64{1, 10, 100, 256, 512, 1024} {
		size := gib << 30
		if err := validateCheckpointLayout(size, part); err != nil {
			t.Fatalf("rejected %d GiB: %v", gib, err)
		}
	}
	var status *davStatusError
	if err := validateCheckpointLayout(1<<40, 512<<10); !errors.As(err, &status) || status.Code != 413 {
		t.Fatal("unsupported part count admitted", err)
	}
	// The former monolithic record exceeded 4 MiB even with every FID
	// omitted. Simulate metadata only, never upload the claimed payload.
	for _, gib := range []int64{256, 1024} {
		t.Run(fmt.Sprint(gib), func(t *testing.T) {
			c := batchFixture(t.TempDir(), 1)
			c.data.Size = gib << 30
			c.data.Session = json.RawMessage(`{"Kind":"wopan","PartSize":5242880}`)
			n := (c.data.Size + part - 1) / part
			hash := strings.Repeat("a", 64)
			for i := int64(1); i <= n; i++ {
				c.data.Parts[i] = ""
				c.data.Hashes[i] = hash
			}
			if err := c.saveLocked(); err != nil {
				t.Fatal(err)
			}
			size, err := os.Stat(c.file)
			if err != nil || size.Size() > 128<<10 {
				t.Fatal("oversized or missing manifest", err)
			}
			index, err := readUploadHeader(c.file)
			if err != nil || index.pages == nil || len(index.data.Hashes) >= checkpointBatch {
				t.Fatal("header unnecessarily loaded all fingerprints", err)
			}
			loaded, err := readUploadCheckpoint(c.file)
			if err != nil {
				t.Fatal(err)
			}
			if int64(len(loaded.data.Parts)) != n || int64(len(loaded.data.Hashes)) != n {
				t.Fatal("lost progress")
			}
			for i := int64(1); i <= n; i++ {
				if loaded.data.Hashes[i] != hash {
					t.Fatalf("lost fingerprint %d", i)
				}
				if _, ok := loaded.data.Parts[i]; !ok {
					t.Fatalf("lost acknowledgement %d", i)
				}
			}
			t.Logf("GiB=%d parts=%d manifest=%d log=%d", gib, n, size.Size(), loaded.pages.ref.Length)
			if err := loaded.complete(); err != nil {
				t.Fatal(err)
			}
			if _, err := os.Stat(c.file + ".parts"); !os.IsNotExist(err) {
				t.Fatal("retired pages left")
			}
		})
	}
}

func TestCheckpointSealedIncrementAndCrashTail(t *testing.T) {
	c := batchFixture(t.TempDir(), 2)
	c.data.Size = 1 << 33
	for i := int64(1); i <= checkpointBatch/2; i++ {
		c.data.Hashes[i] = fmt.Sprintf("%064x", i)
		c.data.Parts[i] = fmt.Sprint(i)
	}
	// A legacy v1 checkpoint at the migration boundary remains readable.
	b, err := json.Marshal(c.data)
	if err != nil {
		t.Fatal(err)
	}
	sealed, err := protectLocal(b)
	if err != nil {
		t.Fatal(err)
	}
	if err := writePrivateBytes(c.file, sealed); err != nil {
		t.Fatal(err)
	}
	cp, err := readUploadCheckpoint(c.file)
	if err != nil || cp.pages != nil {
		t.Fatal(err)
	}
	if err := cp.saveLocked(); err != nil {
		t.Fatal(err)
	}
	path := cp.file + ".parts"
	before, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	// A suffix appended but not committed by the manifest must be ignored.
	if err := os.WriteFile(path, append(bytes.Clone(before), []byte("torn suffix")...), 0600); err != nil {
		t.Fatal(err)
	}
	cp, err = readUploadCheckpoint(cp.file)
	if err != nil {
		t.Fatal(err)
	}
	for i := int64(checkpointBatch/2 + 1); i <= checkpointBatch; i++ {
		cp.data.Hashes[i] = fmt.Sprintf("%064x", i)
		if err := cp.savePartLocked(i, true); err != nil {
			t.Fatal(err)
		}
		if err := cp.confirm(i, fmt.Sprint(i)); err != nil {
			t.Fatal(err)
		}
	}
	after, err := os.ReadFile(path)
	if err != nil || !bytes.HasPrefix(after, before) || len(after) <= len(before) {
		t.Fatalf("not an incremental append: %v", err)
	}
	cp, err = readUploadCheckpoint(cp.file)
	if err != nil || len(cp.data.Parts) != checkpointBatch {
		t.Fatal("replayed wrong generation", err)
	}
	for _, bad := range [][]byte{after[:len(after)-1], bytes.Clone(after)} {
		if len(bad) == len(after) {
			bad[10] ^= 0x20
		}
		if err := os.WriteFile(path, bad, 0600); err != nil {
			t.Fatal(err)
		}
		if _, err := readUploadCheckpoint(cp.file); err == nil {
			t.Fatal("accepted damaged page")
		}
		if _, err := readUploadHeader(cp.file); err != nil {
			t.Fatal("missing path ownership after damage", err)
		}
	}
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	if _, err := readUploadCheckpoint(cp.file); err == nil || errors.Is(err, os.ErrNotExist) {
		t.Fatal("missing log treated as a missing manifest", err)
	}
	if _, err := readUploadHeader(cp.file); err != nil {
		t.Fatal("lost path protection after log removal", err)
	}
	denied := &os.PathError{Op: "open", Path: path, Err: os.ErrPermission}
	if checkpointPageError(denied) != denied {
		t.Fatal("temporary I/O failure treated as a corrupt page log")
	}
	if err := os.WriteFile(path, after, 0600); err != nil {
		t.Fatal(err)
	}
	cp.data.Stage = "CloudProbe-upload-replacement"
	cp.data.Hashes, cp.data.Parts = map[int64]string{}, map[int64]string{}
	if err := cp.saveLocked(); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(path); !os.IsNotExist(err) {
		t.Fatal("obsolete generation retained")
	}
	cp, err = readUploadCheckpoint(cp.file)
	if err != nil || cp.hasProgress() {
		t.Fatal("new generation uses prior parts", err)
	}
}

func TestEmptyCheckpointReclamationKeepsEvidence(t *testing.T) {
	dir := t.TempDir()
	for i := range 256 {
		cp := batchFixture(dir, i)
		switch i {
		case 0:
			cp.data.Paused = true
		case 1:
			cp.data.Parts[2] = "ack"
		case 2:
			cp.data.Hashes[3] = "fingerprint"
		case 3:
			cp.data.Uploaded = &davEntry{}
		case 4:
			cp.data.Backup = "CloudProbe-backup-old"
		case 5:
			cp.data.Invalid = true
		case 6:
			cp.data.Provider = "quark"
			cp.data.Session = json.RawMessage(`{"Kind":"quark","CompleteFID":"already-created"}`)
		case 7:
			cp.data.Session = json.RawMessage(`{"Kind":"unknown"}`)
		case 8:
			cp.data.Mode = "disk"
		}
		if err := cp.saveLocked(); err != nil {
			t.Fatal(err)
		}
	}
	lease, err := acquireKeyLease(t.Context(), dir, batchFixture(dir, 9).data.Key)
	if err != nil {
		t.Fatal(err)
	}
	defer lease.Close()
	cp := batchFixture(dir, 257)
	cp.provisional = true
	if err := cp.publish(t.Context()); err != nil {
		t.Fatal(err)
	}
	for i := range 256 {
		_, err := os.Stat(batchFixture(dir, i).file)
		if (err == nil) != (i < 10) {
			t.Fatalf("unexpected retained task %d: %v", i, err)
		}
	}
	_ = lease.Close()
	reapEmptyCheckpoints(context.Background(), dir, "")
	if _, err := os.Stat(cp.file); !os.IsNotExist(err) {
		t.Fatal("startup did not reclaim obsolete checkpoint")
	}
}
