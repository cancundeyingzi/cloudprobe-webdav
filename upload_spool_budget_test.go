package main

import (
	"errors"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func requireStorageLimit(t *testing.T, err error) {
	t.Helper()
	var status *davStatusError
	if !errors.As(err, &status) || status.Code != http.StatusInsufficientStorage {
		t.Fatalf("expected storage limit, got %v", err)
	}
}

func TestSpoolBudgetConcurrentReservationsRespectFreeSpace(t *testing.T) {
	budget := &spoolBudget{dir: t.TempDir(), available: func(string) (int64, error) { return 14, nil }}
	if err := budget.configure(20, 3); err != nil {
		t.Fatal(err)
	}
	type result struct {
		r   *spoolReservation
		err error
	}
	results := make(chan result, 2)
	start := make(chan struct{})
	for range 2 {
		go func() {
			<-start
			r, err := budget.reserve(8)
			results <- result{r, err}
		}()
	}
	close(start)
	var held []*spoolReservation
	for range 2 {
		res := <-results
		if res.r != nil {
			held = append(held, res.r)
		} else {
			requireStorageLimit(t, res.err)
		}
	}
	if len(held) != 1 {
		t.Fatalf("concurrent requests received %d reservations, want 1", len(held))
	}
	held[0].release()
	r, err := budget.reserve(11)
	if err != nil {
		t.Fatalf("released capacity was not reusable: %v", err)
	}
	defer r.release()
	requireStorageLimit(t, r.ensure(12))
}

func TestSpoolBudgetAccountsForRetainedBodies(t *testing.T) {
	dir := t.TempDir()
	old := filepath.Join(dir, "upload-old")
	if err := os.WriteFile(old, []byte("123456"), 0600); err != nil {
		t.Fatal(err)
	}
	budget := &spoolBudget{dir: dir, available: func(string) (int64, error) { return 100, nil }}
	if err := budget.configure(10, 1); err != nil {
		t.Fatal(err)
	}
	if budget.retained != 6 {
		t.Fatalf("startup counted %d retained bytes, want 6", budget.retained)
	}
	_, err := budget.reserve(5)
	requireStorageLimit(t, err)
	r, err := budget.reserve(-1)
	if err != nil {
		t.Fatal(err)
	}
	if err := r.ensure(4); err != nil {
		t.Fatal(err)
	}
	requireStorageLimit(t, r.ensure(5))
	r.bind("upload-current")
	if err := os.WriteFile(filepath.Join(dir, r.name), []byte("1234"), 0600); err != nil {
		t.Fatal(err)
	}
	r.wrote(4)
	r.release() // The body still exists, as it would after a failed cleanup.
	if budget.retained != 10 || budget.reserved != 0 || budget.unwritten != 0 {
		t.Fatalf("incorrect accounting after cleanup failure: retained=%d reserved=%d unwritten=%d", budget.retained, budget.reserved, budget.unwritten)
	}
	_, err = budget.reserve(1)
	requireStorageLimit(t, err)
	if err := os.Remove(old); err != nil {
		t.Fatal(err)
	}
	r, err = budget.reserve(6)
	if err != nil {
		t.Fatalf("cleanup did not reclaim known bytes: %v", err)
	}
	r.release()
}

func TestSpoolBudgetHTTPPutAndCopy(t *testing.T) {
	server, _, fs := testDAVService(t, true)
	const root = "/联通云盘-1"
	wantDAV(t, server.URL, "PUT", root+"/source", "123456", 201, nil)
	wantDAV(t, server.URL, "PUT", root+"/previous", "old", 201, nil)
	fs.spoolBudget = &spoolBudget{dir: fs.spool, available: func(string) (int64, error) { return 1 << 40, nil }}
	if err := fs.spoolBudget.configure(5, 1); err != nil {
		t.Fatal(err)
	}
	wantDAV(t, server.URL, "PUT", root+"/known", "123456", 507, nil)
	// The hint must reserve all six bytes before reading even a short body.
	short := io.NopCloser(strings.NewReader("1"))
	if code, msg, _ := davRequest(t, server.URL, "PUT", root+"/hinted", short, map[string]string{davExpectedLengthHeader: "6"}); code != 507 {
		t.Fatalf("expected admission rejection for hinted size, got %d: %s", code, msg)
	}
	// Wrapping the reader leaves its length unknown to net/http.
	body := io.LimitReader(strings.NewReader("123456"), 6)
	if code, message, _ := davRequest(t, server.URL, "PUT", root+"/chunked", body, nil); code != 507 {
		t.Fatalf("chunked PUT got %d: %s", code, message)
	}
	wantDAV(t, server.URL, "GET", root+"/chunked", "", 404, nil)
	wantDAV(t, server.URL, "COPY", root+"/source", "", 507, map[string]string{"Destination": "/dav" + root + "/previous"})
	if got := string(wantDAV(t, server.URL, "GET", root+"/previous", "", 200, nil)); got != "old" {
		t.Fatalf("COPY budget failure changed the previous target: %q", got)
	}
	wantDAV(t, server.URL, "PUT", root+"/fits", "12345", 201, nil)
	if pending := fs.overwrites.pending(); len(pending) != 0 {
		t.Fatalf("COPY budget rejection left an unresolved overwrite: %+v", pending)
	}
}
