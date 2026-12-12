package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestWopanInterruptedMemoryUploads(t *testing.T) {
	for _, mode := range []string{"pause", "cancel", "stall", "catalog"} {
		t.Run(mode, func(t *testing.T) {
			d, in, _, _ := warningStartFixture(t, "healthy")
			in.UploadStorageMode = "memory"
			in.MaxUploadMiB = 128
			d.app.host, d.app.nonce = "localhost", "fixture"
			in.UploadMemoryMiB, in.TotalUploadMemoryMiB, in.UploadPartMiB = 5, 5, 5
			in.UploadPrefetchMiB = 1
			in.UploadRecoveryMode = "off"
			in.UploadStallSeconds = 1
			seen := make(chan struct{}, 8)
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				_, _ = io.Copy(io.Discard, r.Body)
				select {
				case seen <- struct{}{}:
				default:
				}
				if mode == "catalog" {
					http.Error(w, "declined", 400)
					return
				}
				http.Error(w, "busy", 503)
			}))
			defer srv.Close()
			setup := d.wopanClientSetup
			d.wopanClientSetup = func(driver *wopanDAVDrive) { setup(driver); driver.w.ZoneURL = srv.URL }
			if _, err := d.Start(t.Context(), in); err != nil {
				t.Fatal(err)
			}
			defer d.Stop()
			awaitLoads(t, d, func(state map[string]davLoadState) bool { return state["a"].State == "mounted" })
			base := fmt.Sprintf("http://127.0.0.1:%d", in.Port)
			fs := d.currentService().fs
			used := func() int64 { return fs.transfers.memory.status()["used_bytes"].(int64) }
			awaitIdle := func(maxWait time.Duration) {
				t.Helper()
				deadline := time.Now().Add(maxWait)
				for time.Now().Before(deadline) {
					if used() == 0 && fs.transfers.uploads.limiter.status()["active"] == 0 {
						return
					}
					time.Sleep(5 * time.Millisecond)
				}
				t.Fatalf("upload did not release resources: memory=%v files=%v", fs.transfers.memory.status(), fs.transfers.uploads.limiter.status())
			}
			switch mode {
			case "pause":
				rd, wr := io.Pipe()
				defer wr.Close()
				result := make(chan int, 1)
				go func() {
					code, _, _ := davRequest(t, base, "PUT", "/盘/stalled.bin", rd, map[string]string{davExpectedLengthHeader: "100000"})
					result <- code
				}()
				if _, err := io.WriteString(wr, "first"); err != nil {
					t.Fatal(err)
				}
				deadline := time.Now().Add(4 * time.Second)
				for used() == 0 {
					if time.Now().After(deadline) {
						t.Fatal("no buffered request")
					}
					time.Sleep(time.Millisecond)
				}
				get := httptest.NewRecorder()
				d.app.checkpointAPI(get, httptest.NewRequest("GET", "/api/upload-resume", nil))
				var response struct{ Tasks []struct{ ID string } }
				if err := json.Unmarshal(get.Body.Bytes(), &response); err != nil || len(response.Tasks) != 1 {
					t.Fatal(err)
				}
				for _, action := range []string{"pause", "resume", "reset"} {
					w := lifecycleRequest(d.app, action, response.Tasks[0].ID)
					if w.Code != 200 {
						t.Fatalf("%s HTTP %d: %s", action, w.Code, w.Body.String())
					}
					if action == "pause" {
						// The sender deliberately does not finish its body.
						awaitIdle(2 * time.Second)
						_ = wr.Close()
						select {
						case status := <-result:
							if status != 423 {
								t.Fatalf("pause returned %d", status)
							}
						case <-time.After(2 * time.Second):
							t.Fatal("pause did not wake reader")
						}
					}
				}
			case "stall":
				// Keep the client connected while the first failed part blocks
				// the producer behind a full file and global buffer.
				code, body, _ := davRequest(t, base, "PUT", "/盘/busy.bin", strings.NewReader(strings.Repeat("x", 6<<20)), nil)
				if code != http.StatusGatewayTimeout || !strings.Contains(string(body), "未确认分片") {
					t.Fatalf("lost stall error under backpressure: HTTP %d %s", code, body)
				}
				awaitIdle(2 * time.Second)
			case "cancel":
				clientCtx, cancelClient := context.WithCancel(t.Context())
				defer cancelClient()
				req, _ := http.NewRequestWithContext(clientCtx, "PUT", base+"/dav/盘/down.bin", io.LimitReader(repeatUploadByte(55), 30<<20))
				req.ContentLength = 30 << 20
				req.SetBasicAuth(in.Username, in.Password)
				clientDone := make(chan error, 1)
				go func() {
					res, err := http.DefaultClient.Do(req)
					if res != nil {
						res.Body.Close()
					}
					clientDone <- err
				}()
				select {
				case <-seen:
				case <-time.After(5 * time.Second):
					t.Fatal("no cloud request")
				}
				cancelClient()
				if err := <-clientDone; err == nil {
					t.Fatal("expected canceled request")
				}
				awaitIdle(4 * time.Second)
				if len(seen) != 0 {
					t.Fatal("sent a retry despite the stall timeout")
				}
				// The next file must be able to use the entire memory pool.
				ctx, cancel := context.WithTimeout(t.Context(), time.Second)
				defer cancel()
				release, err := fs.transfers.memory.acquire(ctx, 5<<20)
				if err != nil {
					t.Fatal(err)
				}
				release()
			case "catalog":
				for i := range 257 {
					code, _, _ := davRequest(t, base, "PUT", fmt.Sprintf("/盘/short-%03d.bin", i), io.NopCloser(strings.NewReader("x")), map[string]string{davExpectedLengthHeader: "10"})
					if code != 400 {
						t.Fatalf("short PUT %d returned %d", i, code)
					}
				}
				entries, err := filepath.Glob(filepath.Join(d.app.data, "webdav-spool", "resume", "*.bin"))
				if err != nil || len(entries) != 0 || len(seen) != 0 {
					t.Fatalf("preflight residue: %v cloud requests=%d err=%v", entries, len(seen), err)
				}
				code, _, _ := davRequest(t, base, "PUT", "/盘/good.bin", strings.NewReader("valid"), nil)
				if len(seen) != 1 {
					t.Fatalf("next normal PUT failed before reaching mock node, HTTP %d", code)
				}
				// Once bytes were dispatched we must retain the fingerprint.
				entries, _ = filepath.Glob(filepath.Join(d.app.data, "webdav-spool", "resume", "*.bin"))
				if len(entries) != 1 {
					t.Fatal("missing sent-part receipt", len(entries))
				}
				if c, err := readUploadCheckpoint(entries[0]); err != nil || !c.hasProgress() {
					t.Fatal("missing part fingerprint", err)
				}
			}
		})
	}
}
