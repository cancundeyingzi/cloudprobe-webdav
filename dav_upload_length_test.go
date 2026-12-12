package main

import (
	"bufio"
	"bytes"
	"encoding/base64"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"
)

func TestDAVUploadSize(t *testing.T) {
	for _, tc := range []struct {
		name   string
		length int64
		values []string
		want   int64
	}{
		{"unknown", -1, nil, -1},
		{"standard", 5, nil, 5},
		{"agree", 5, []string{"005"}, 5},
		{"empty file", -1, []string{"0"}, 0},
		{"large", -1, []string{"4294967296"}, 1 << 32},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := &http.Request{ContentLength: tc.length, Header: http.Header{}}
			for _, v := range tc.values {
				r.Header.Add("x-expected-entity-length", v)
			}
			got, err := davUploadSize(r)
			if err != nil || got != tc.want || r.ContentLength != tc.length {
				t.Fatalf("size=%d, framing=%d, err=%v", got, r.ContentLength, err)
			}
		})
	}
}

func TestDAVUploadLengthRejectedBeforeBody(t *testing.T) {
	srv, d, fs := installMemoryFixture(t)
	for _, tc := range []struct {
		name   string
		size   int64
		values []string
		want   int
	}{
		{"missing", -1, nil, 411},
		{"blank", -1, []string{""}, 400},
		{"negative", -1, []string{"-1"}, 400},
		{"sign", -1, []string{"+1"}, 400},
		{"suffix", -1, []string{"1B"}, 400},
		{"multiple", -1, []string{"1", "1"}, 400},
		{"combined", -1, []string{"1, 2"}, 400},
		{"overflow", -1, []string{"9223372036854775808"}, 400},
		{"conflict", 2, []string{"1"}, 400},
		{"conflict with empty", 0, []string{"1"}, 400},
		{"oversized", -1, []string{strconv.FormatInt(fs.maxUpload+1, 10)}, 413},
	} {
		t.Run(tc.name, func(t *testing.T) {
			body := &failingDAVBody{}
			r := httptest.NewRequest("PUT", "/dav/联通云盘-1/file", body)
			r.ContentLength = tc.size
			r.SetBasicAuth("tester", "test-password-123")
			for _, v := range tc.values {
				r.Header.Add(davExpectedLengthHeader, v)
			}
			w := httptest.NewRecorder()
			srv.Config.Handler.ServeHTTP(w, r)
			if w.Code != tc.want || body.read {
				t.Fatalf("HTTP %d, body read=%v: %s", w.Code, body.read, w.Body.String())
			}
		})
	}
	select {
	case <-d.started:
		t.Fatal("invalid request reached cloud")
	default:
	}
}

func TestDAVChunkedPUTUsesMemory(t *testing.T) {
	for _, mode := range []string{"memory", "auto"} {
		t.Run(mode, func(t *testing.T) {
			srv, _, fs := installMemoryFixture(t)
			fs.mounts[0].UploadStorageMode = mode
			for _, size := range []int{0, 37, (16 << 20) + 17} {
				data := bytes.Repeat([]byte{0x7a}, size)
				path := "/联通云盘-1/" + strconv.Itoa(size)
				// Wrapping the reader forces chunked HTTP even for zero bytes.
				code, msg, _ := davRequest(t, srv.URL, "PUT", path, io.NopCloser(bytes.NewReader(data)), map[string]string{davExpectedLengthHeader: strconv.Itoa(size)})
				if code != 201 {
					t.Fatalf("%d B: HTTP %d: %s", size, code, msg)
				}
				got := wantDAV(t, srv.URL, "GET", path, "", 200, nil)
				if !bytes.Equal(got, data) {
					t.Fatalf("%d B: different contents", size)
				}
			}
			stats := fs.transfers.memory.status()
			if stats["used_bytes"].(int64) != 0 || stats["peak_bytes"].(int64) == 0 || stats["peak_bytes"].(int64) > 10<<20 {
				t.Fatalf("unexpected memory usage: %v", stats)
			}
			if _, err := os.Stat(fs.spool); !os.IsNotExist(err) {
				t.Fatalf("unexpected spool: %v", err)
			}
		})
	}
}

func TestDAVChunkedLengthMismatchKeepsOriginal(t *testing.T) {
	for _, mode := range []string{"memory", "disk"} {
		t.Run(mode, func(t *testing.T) {
			srv, drive, fs := installMemoryFixture(t)
			fs.mounts[0].UploadStorageMode = mode
			const path = "/联通云盘-1/original"
			wantDAV(t, srv.URL, "PUT", path, "original", 201, nil)
			for _, test := range []struct{ declared, actual string }{
				{"3", "xy"}, {"3", "xyzz"}, {"0", "x"}, {"1", ""},
			} {
				code, msg, _ := davRequest(t, srv.URL, "PUT", path, io.NopCloser(strings.NewReader(test.actual)), map[string]string{davExpectedLengthHeader: test.declared})
				if code != 400 {
					t.Fatalf("declared %s, actual %d: HTTP %d: %s", test.declared, len(test.actual), code, msg)
				}
			}
			if got := wantDAV(t, srv.URL, "GET", path, "", 200, nil); string(got) != "original" {
				t.Fatalf("target changed: %q", got)
			}
			if items, err := drive.List(t.Context(), "0"); err != nil || len(items) != 1 {
				t.Fatalf("unexpected cloud entries: %v %v", items, err)
			}
			if fs.transfers.memory.status()["used_bytes"].(int64) != 0 {
				t.Fatal("leaked upload memory")
			}
			assertNoRequestBody(t, fs.spool)
		})
	}
}

func TestDAVChunkedPUTRequiresTerminator(t *testing.T) {
	for _, tc := range []struct {
		name, tail string
		limit      int64
		want       int
	}{
		{"extra chunk", "1\r\nd\r\n0\r\n\r\n", 4, 400},
		{"past file limit", "1\r\nd\r\n0\r\n\r\n", 3, 413},
		{"missing terminator", "", 3, 408},
		{"invalid terminator", "z\r\n", 3, 400},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv, drive, fs := installMemoryFixture(t)
			fs.maxUpload = tc.limit
			srv.Config.Handler.(*davService).bodyIdleTimeout = 100 * time.Millisecond
			c := auditTCP(t, srv.URL)
			auth := base64.StdEncoding.EncodeToString([]byte("tester:test-password-123"))
			fmt.Fprintf(c, "PUT /dav/%s/chunk HTTP/1.1\r\nHost: localhost\r\nAuthorization: Basic %s\r\nTransfer-Encoding: chunked\r\nX-Expected-Entity-Length: 3\r\n\r\n3\r\nabc\r\n%s", url.PathEscape("联通云盘-1"), auth, tc.tail)
			resp, err := http.ReadResponse(bufio.NewReader(c), nil)
			if err != nil {
				t.Fatal(err)
			}
			defer resp.Body.Close()
			if resp.StatusCode != tc.want {
				t.Fatalf("got HTTP %d, want %d", resp.StatusCode, tc.want)
			}
			select {
			case <-drive.started:
				t.Fatal("last block reached cloud before verified EOF")
			default:
			}
			wantDAV(t, srv.URL, "GET", "/联通云盘-1/chunk", "", 404, nil)
		})
	}
}
