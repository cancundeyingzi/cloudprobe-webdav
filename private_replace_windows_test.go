package main

import (
	"os"
	"path/filepath"
	"testing"
	"time"
)

// A second reader without FILE_SHARE_DELETE can temporarily prevent Windows
// from replacing a checkpoint even though we hold the task lease.
func TestPrivateReplaceWhileDestinationIsOpen(t *testing.T) {
	for _, tc := range []string{"transient", "persistent"} {
		t.Run(tc, func(t *testing.T) {
			dir := t.TempDir()
			file := filepath.Join(dir, "active.bin")
			if err := writePrivateBytes(file, []byte("old")); err != nil {
				t.Fatal(err)
			}
			lock, err := tryLockFile(file)
			if err != nil {
				t.Fatal(err)
			}
			defer lock.Close()
			if tc == "transient" {
				timer := time.AfterFunc(55*time.Millisecond, func() { lock.Close() })
				defer timer.Stop()
			}
			err = writePrivateBytes(file, []byte("new"))
			lock.Close()
			want := "new"
			if tc == "persistent" {
				if err == nil {
					t.Fatal("permanent lock ignored")
				}
				want = "old"
			} else if err != nil {
				t.Fatal(err)
			}
			got, err := os.ReadFile(file)
			if err != nil || string(got) != want {
				t.Fatalf("got %q want %q: %v", got, want, err)
			}
			if entries, err := os.ReadDir(dir); err != nil || len(entries) != 1 {
				t.Fatalf("temporary files left %v: %v", entries, err)
			}
		})
	}
}
