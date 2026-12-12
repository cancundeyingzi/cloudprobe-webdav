package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	wopan "github.com/OpenListTeam/wopan-sdk-go"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
)

func TestWopanStageProofBeforePublish(t *testing.T) {
	for _, mode := range []string{"disk", "memory"} {
		for _, proof := range []string{"rejected", "wrong-fid", "duplicate", "different-bytes", "changed-after-read", "same-bytes", "trusted-fid"} {
			t.Run(mode+"/"+proof, func(t *testing.T) {
				srv, _, fs := testDAVService(t, true)
				cfg := defaultConfig("wopan")
				cfg.Transport = "bridge"
				cfg.Wopan.AccessToken = "synthetic-test-only"
				cl, err := newClient(cfg, "")
				if err != nil {
					t.Fatal(err)
				}
				d := newWopanDAVDrive(cl, nil, "0", nil)
				m := fs.mounts[0]
				m.drive = d
				m.UploadStorageMode = mode
				var mu sync.Mutex
				stage := ""
				moved, read := false, false
				node := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					if r.Method == "GET" {
						mu.Lock()
						read = true
						mu.Unlock()
						if proof == "different-bytes" {
							io.WriteString(w, "xyz")
						} else {
							io.WriteString(w, "abc")
						}
						return
					}
					if err := r.ParseMultipartForm(1 << 20); err != nil {
						t.Error(err)
						return
					}
					defer r.MultipartForm.RemoveAll()
					mu.Lock()
					stage = r.FormValue("fileName")
					mu.Unlock()
					switch proof {
					case "rejected":
						http.Error(w, "rejected", 400)
					case "trusted-fid", "duplicate":
						io.WriteString(w, `{"code":"0000","data":{"fid":"fid-a"}}`)
					case "wrong-fid":
						io.WriteString(w, `{"code":"0000","data":{"fid":"not-ours"}}`)
					default:
						io.WriteString(w, `{"code":"0000","data":{}}`)
					}
				}))
				defer node.Close()
				d.w.ZoneURL = node.URL
				d.w.SetHttpClient(&http.Client{Transport: protocolRoundTripper(func(r *http.Request) (*http.Response, error) {
					var q struct{ Header struct{ Key string } }
					if err := json.NewDecoder(r.Body).Decode(&q); err != nil {
						return nil, err
					}
					mu.Lock()
					defer mu.Unlock()
					data := "{}"
					switch q.Header.Key {
					case wopan.KeyClassifyRule:
					case wopan.KeyRenameFileOrDirectory:
						moved = true
					case wopan.KeyGetDownloadUrlV2:
						data = fmt.Sprintf(`{"list":[{"fid":"fid-a","downloadUrl":%q}]}`, node.URL+"/bytes")
					case wopan.KeyGetDownloadUrl:
						data = fmt.Sprintf(`[{"fid":"fid-a","downloadUrl":%q}]`, node.URL+"/bytes")
					case wopan.KeyQueryAllFiles:
						files := ""
						if stage != "" {
							n := stage
							if moved {
								n = "out"
							}
							fid := "fid-a"
							if read && proof == "changed-after-read" {
								fid = "replaced"
							}
							files = fmt.Sprintf(`{"name":%q,"size":3,"id":"obj","fid":%q,"type":1}`, n, fid)
							if proof == "duplicate" {
								files += "," + fmt.Sprintf(`{"name":%q,"size":3,"id":"other","fid":"fid-b","type":1}`, n)
							}
						}
						data = `{"files":[` + files + `]}`
					default:
						t.Error("unexpected request", q.Header.Key)
					}
					reply := `{"STATUS":"200","RSP":{"RSP_CODE":"0000","DATA":` + data + `}}`
					return &http.Response{StatusCode: 200, Header: http.Header{"Content-Type": {"application/json"}}, Body: io.NopCloser(strings.NewReader(reply)), Request: r}, nil
				})})
				code, b, _ := davRequest(t, srv.URL, "PUT", "/联通云盘-1/out", bytes.NewBufferString("abc"), nil)
				mu.Lock()
				defer mu.Unlock()
				want := proof == "trusted-fid" || proof == "same-bytes"
				if (code == 201) != want || moved != want || (proof == "different-bytes" || proof == "changed-after-read" || proof == "same-bytes") != read {
					t.Fatalf("HTTP=%d moved=%v read=%v: %s", code, moved, read, b)
				}
			})
		}
	}
}

func TestWopanProofUsesRetainedHashesNotReleasedRAM(t *testing.T) {
	c := testCheckpoint(t)
	c.data.Hashes = map[int64]string{}
	for i, v := range []string{"abc", "de"} {
		h := sha256.Sum256([]byte(v))
		c.data.Hashes[int64(i+1)] = hex.EncodeToString(h[:])
	}
	ctx := context.WithValue(t.Context(), uploadCheckpointKey{}, c)
	s := &memoryUploadSource{partSize: 3}
	for _, input := range []string{"abcde", "abcd", "abcdf", "abcdef"} {
		if err := matchWopanUpload(ctx, strings.NewReader(input), s, 5); (err == nil) != (input == "abcde") {
			t.Fatalf("input %q err=%v", input, err)
		}
	}
	delete(c.data.Hashes, 2)
	if err := matchWopanUpload(ctx, strings.NewReader("abcde"), s, 5); err == nil {
		t.Fatal("missing proof accepted")
	}
}
