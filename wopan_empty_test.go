package main

import (
	"encoding/json"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"

	wopan "github.com/OpenListTeam/wopan-sdk-go"
)

func TestWopanRejectsEmptyFilesBeforeCloudMutation(t *testing.T) {
	server, _, fs := testDAVService(t, true)
	cfg := defaultConfig("wopan")
	cfg.Transport = "bridge"
	cfg.Wopan.AccessToken = "empty-upload-fixture"
	cl, err := newClient(cfg, "")
	if err != nil {
		t.Fatal(err)
	}
	drive := newWopanDAVDrive(cl, nil, "0", nil)
	drive.w.SetHttpClient(&http.Client{Transport: protocolRoundTripper(func(r *http.Request) (*http.Response, error) {
		var req struct{ Header struct{ Key string } }
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil || req.Header.Key != wopan.KeyQueryAllFiles {
			t.Errorf("unexpected cloud request %q: %v", req.Header.Key, err)
			return nil, os.ErrPermission
		}
		body := `{"STATUS":"200","RSP":{"RSP_CODE":"0000","DATA":{"files":[
			{"id":"source","name":"empty.bin","size":0,"type":1},
			{"id":"original","name":"old.bin","size":73,"type":1}
		]}}}`
		return &http.Response{StatusCode: 200, Header: http.Header{"Content-Type": {"application/json"}}, Body: io.NopCloser(strings.NewReader(body)), Request: r}, nil
	})})
	m := fs.mounts[0]
	m.drive = drive
	const root = "/联通云盘-1/"
	const old = root + "old.bin"
	const rejected = http.StatusUnprocessableEntity
	for _, mode := range []string{"memory", "auto", "disk"} {
		t.Run(mode, func(t *testing.T) {
			m.UploadStorageMode = mode
			unknown := rejected
			if mode == "memory" {
				unknown = http.StatusLengthRequired
			}
			message := wantDAV(t, server.URL, "PUT", old, "", rejected, nil)
			if !strings.Contains(string(message), "0 字节") {
				t.Fatalf("missing empty file explanation: %s", message)
			}
			wantDAV(t, server.URL, "PUT", old, "", 412, map[string]string{"If-None-Match": "*"})
			for _, tc := range []struct {
				header, body string
				want         int
			}{
				{"0", "", rejected},
				{"0", "x", 400},
				{"", "", unknown},
			} {
				headers := map[string]string{}
				if tc.header != "" {
					headers[davExpectedLengthHeader] = tc.header
				}
				reader := io.NopCloser(strings.NewReader(tc.body))
				code, b, _ := davRequest(t, server.URL, "PUT", root+"new.bin", reader, headers)
				if code != tc.want {
					t.Fatalf("hint %q, body %q: HTTP %d, want %d: %s", tc.header, tc.body, code, tc.want, b)
				}
			}
			assertNoRequestBody(t, fs.spool)
		})
	}
	wantDAV(t, server.URL, "COPY", root+"empty.bin", "", 412, map[string]string{"Destination": "/dav" + old, "Overwrite": "F"})
	wantDAV(t, server.URL, "COPY", root+"empty.bin", "", rejected, map[string]string{"Destination": "/dav" + old})
	wantDAV(t, server.URL, "COPY", root+"empty.bin", "", rejected, map[string]string{"Destination": "/dav" + root + "new.bin"})
	if len(fs.overwrites.pending()) != 0 {
		t.Fatal("empty copy started an overwrite")
	}
	if _, err := os.Stat(filepath.Join(fs.spool, "resume")); !os.IsNotExist(err) {
		t.Fatalf("created resume state: %v", err)
	}
}
