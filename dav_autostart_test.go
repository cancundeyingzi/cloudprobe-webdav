package main

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func asyncFixture(t *testing.T) (*davManager, davStartInput) {
	t.Helper()
	g := &guiApp{data: t.TempDir(), accounts: map[string]guiAccount{}}
	d := newDAVManager(g)
	g.dav = d
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	port := l.Addr().(*net.TCPAddr).Port
	l.Close()
	t.Cleanup(d.Stop)
	return d, davStartInput{Port: port, Username: "tester", Password: "test-password-123", transferOptions: transferOptions{UploadStorageMode: "auto"}}
}
func awaitLoads(t *testing.T, d *davManager, predicate func(map[string]davLoadState) bool) {
	t.Helper()
	deadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(deadline) {
		d.mu.Lock()
		s := cloneLoadStates(d.loads)
		d.mu.Unlock()
		if predicate(s) {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("mount load did not finish", d.Status()["account_loads"])
}
func addAsyncAccount(d *davManager, key string) {
	d.app.mu.Lock()
	defer d.app.mu.Unlock()
	d.app.accounts[key] = guiAccount{Key: key, Provider: "wopan", Root: "0", credentials: map[string]any{"user_id": key}}
}
func TestDAVAsyncEmptyAndIndependentLoads(t *testing.T) {
	d, in := asyncFixture(t)
	blocked := make(chan struct{})
	release := make(chan struct{})
	var fail atomic.Bool
	fail.Store(true)
	fake := newFakeDAV(t)
	d.mountLoader = func(ctx context.Context, s davMountInput, a guiAccount) (*davMount, error) {
		if a.Key == "slow" {
			select {
			case blocked <- struct{}{}:
			default:
			}
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-release:
			}
		}
		if a.Key == "bad" && fail.Load() {
			return nil, errors.New("授权过期")
		}
		return &davMount{Alias: s.Alias, Root: s.Root, Provider: a.Provider, Identity: davIdentity(a), drive: fake}, nil
	}
	if _, err := d.Start(context.Background(), in); err != nil {
		t.Fatal(err)
	}
	base := fmt.Sprintf("http://127.0.0.1:%d", in.Port)
	body := wantDAV(t, base, "PROPFIND", "/", "", 207, map[string]string{"Depth": "1"})
	if strings.Count(string(body), "<D:response>") > 1 {
		t.Fatal("empty root had children")
	}
	for _, key := range []string{"slow", "good", "bad"} {
		addAsyncAccount(d, key)
	}
	awaitLoads(t, d, func(s map[string]davLoadState) bool {
		return s["good"].State == "mounted" && s["bad"].State == "failed" && s["slow"].State == "loading"
	})
	if len(d.fs.mountSnapshot()) != 1 {
		t.Fatal("slow/bad mount blocked or leaked")
	}
	cfg, err := readDAVConfig(filepath.Join(d.app.data, "webdav.json"))
	if err != nil || len(cfg.Mounts) != 3 {
		t.Fatal("failed/pending config lost", err)
	}
	fail.Store(false)
	if err := d.retryMount("bad"); err != nil {
		t.Fatal(err)
	}
	awaitLoads(t, d, func(s map[string]davLoadState) bool { return s["bad"].State == "mounted" })
	d.Stop()
	close(release)
	addAsyncAccount(d, "later")
	time.Sleep(1100 * time.Millisecond)
	if d.Status()["running"] != false {
		t.Fatal("manual stop was undone")
	}
}
func TestDAVAutoRestorePreservesSelectionsAndPassword(t *testing.T) {
	d, in := asyncFixture(t)
	addAsyncAccount(d, "excluded")
	in.Password = ""
	if _, err := d.Start(context.Background(), in); err != nil {
		t.Fatal(err)
	}
	password := d.Status()["generated_password"]
	if password == "" {
		t.Fatal("missing generated password")
	}
	d.Stop()
	restored := newDAVManager(d.app)
	d.app.dav = restored
	t.Cleanup(restored.Stop)
	restored.AutoStart(context.Background())
	status := restored.Status()
	if status["running"] != true {
		t.Fatalf("WebDAV did not restart: %v", status["last_error"])
	}
	if status["generated_password"] != password {
		t.Fatal("generated password did not restore")
	}
	time.Sleep(1100 * time.Millisecond)
	if len(restored.fs.mountSnapshot()) != 0 {
		t.Fatal("excluded account auto-mounted")
	}
}

func TestDAVStopReleasesOwnedListener(t *testing.T) {
	d, in := asyncFixture(t)
	addr := fmt.Sprintf("127.0.0.1:%d", in.Port)
	for range 10 {
		if _, err := d.Start(t.Context(), in); err != nil {
			t.Fatal(err)
		}
		run := d.run
		d.Stop()
		select {
		case <-run.done:
		default:
			t.Fatal("Stop returned before Serve exited")
		}
		listener, err := net.Listen("tcp", addr)
		if err != nil {
			t.Fatalf("Stop did not release %s: %v", addr, err)
		}
		listener.Close()
	}
}

type stoppingDAVDrive struct {
	davDrive
	once    sync.Once
	waiting chan struct{}
	exited  chan struct{}
}

func (d *stoppingDAVDrive) List(ctx context.Context, _ string) ([]davEntry, error) {
	d.once.Do(func() { close(d.waiting) })
	<-ctx.Done()
	select {
	case d.exited <- struct{}{}:
	default:
	}
	return nil, ctx.Err()
}

func TestDAVStopCancelsActiveRequest(t *testing.T) {
	d, in := asyncFixture(t)
	addAsyncAccount(d, "slow")
	in.Mounts = []davMountInput{{Account: "slow", Alias: "slow", Root: "0"}}
	drive := &stoppingDAVDrive{waiting: make(chan struct{}), exited: make(chan struct{}, 1)}
	d.mountLoader = func(_ context.Context, sel davMountInput, a guiAccount) (*davMount, error) {
		return &davMount{Alias: sel.Alias, Root: sel.Root, Identity: davIdentity(a), Provider: a.Provider, drive: drive}, nil
	}
	if _, err := d.Start(t.Context(), in); err != nil {
		t.Fatal(err)
	}
	awaitLoads(t, d, func(s map[string]davLoadState) bool { return s["slow"].State == "mounted" })
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, "PROPFIND", fmt.Sprintf("http://127.0.0.1:%d/dav/slow/", in.Port), nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Depth", "1")
	req.SetBasicAuth(in.Username, in.Password)
	clientDone := make(chan struct{})
	go func() {
		defer close(clientDone)
		if resp, err := http.DefaultClient.Do(req); err == nil {
			_ = resp.Body.Close()
		}
	}()
	select {
	case <-drive.waiting:
	case <-ctx.Done():
		t.Fatal("request did not enter provider")
	}
	d.Stop()
	select {
	case <-drive.exited:
	default:
		t.Fatal("request did not observe cancellation")
	}
	select {
	case <-clientDone:
	case <-ctx.Done():
		t.Fatal("request did not exit")
	}
}

func TestDAVUnexpectedListenerExitAllowsRestart(t *testing.T) {
	d, in := asyncFixture(t)
	if _, err := d.Start(t.Context(), in); err != nil {
		t.Fatal(err)
	}
	run := d.run
	if err := run.listener.Close(); err != nil {
		t.Fatal(err)
	}
	select {
	case <-run.done:
	case <-time.After(3 * time.Second):
		t.Fatal("Serve did not exit")
	}
	status := d.Status()
	if status["running"] != false || status["last_error"] == "" {
		t.Fatalf("unexpected listener exit was not published: %v", status)
	}
	if _, err := d.Start(t.Context(), in); err != nil {
		t.Fatal(err)
	}
	if status := d.Status(); status["running"] != true || status["last_error"] != "" {
		t.Fatalf("stale shutdown state leaked to new run: %v", status)
	}
}
func TestDAVAsyncRestoresMultipleReadonlyRoots(t *testing.T) {
	d, in := asyncFixture(t)
	addAsyncAccount(d, "same")
	in.Mounts = []davMountInput{{Account: "same", Alias: "one", Root: "0"}, {Account: "same", Alias: "two", Root: "sub"}}
	fake := newFakeDAV(t)
	var calls atomic.Int64
	d.mountLoader = func(ctx context.Context, s davMountInput, a guiAccount) (*davMount, error) {
		calls.Add(1)
		return &davMount{Alias: s.Alias, Root: s.Root, Identity: davIdentity(a), drive: fake}, nil
	}
	if _, err := d.Start(context.Background(), in); err != nil {
		t.Fatal(err)
	}
	awaitLoads(t, d, func(s map[string]davLoadState) bool {
		return s["same"].State == "mounted" && len(d.fs.mountSnapshot()) == 2
	})
	time.Sleep(1100 * time.Millisecond)
	if calls.Load() != 2 {
		t.Fatal("unchanged accounts were reloaded", calls.Load())
	}
	d.app.mu.Lock()
	a := d.app.accounts["same"]
	a.credentials = map[string]any{"user_id": "same", "token": "renewed"}
	d.app.accounts["same"] = a
	d.app.mu.Unlock()
	awaitLoads(t, d, func(s map[string]davLoadState) bool { return s["same"].State == "mounted" && calls.Load() == 4 })
	d.app.mu.Lock()
	delete(d.app.accounts, "same")
	d.app.mu.Unlock()
	awaitLoads(t, d, func(s map[string]davLoadState) bool { return len(d.fs.mountSnapshot()) == 0 })
}

func TestDAVRemountFailureKeepsPreviousMountAndRetries(t *testing.T) {
	d, in := asyncFixture(t)
	addAsyncAccount(d, "acct")
	in.Mounts = []davMountInput{{Account: "acct", Alias: "one", Root: "0"}}
	fake := newFakeDAV(t)
	var fail atomic.Bool
	var calls atomic.Int64
	d.mountLoader = func(ctx context.Context, selection davMountInput, account guiAccount) (*davMount, error) {
		calls.Add(1)
		if fail.Load() {
			return nil, errors.New("temporary validation failure")
		}
		return &davMount{Alias: selection.Alias, Root: selection.Root, Identity: davIdentity(account), drive: fake}, nil
	}
	if _, err := d.Start(context.Background(), in); err != nil {
		t.Fatal(err)
	}
	awaitLoads(t, d, func(states map[string]davLoadState) bool {
		return states["acct"].State == "mounted" && calls.Load() == 1
	})
	firstMount := d.fs.mountSnapshot()[0]
	fail.Store(true)
	d.app.mu.Lock()
	account := d.app.accounts["acct"]
	account.credentials = map[string]any{"user_id": "acct", "token": "renewed"}
	d.app.accounts["acct"] = account
	d.app.mu.Unlock()
	awaitLoads(t, d, func(states map[string]davLoadState) bool { return states["acct"].State == "failed" })
	if got := d.fs.mountSnapshot(); len(got) != 1 || got[0] != firstMount {
		t.Fatal("working mount was removed after revalidation failure")
	}
	if state := d.Status()["account_loads"].(map[string]davLoadState)["acct"]; !state.Kept || state.Retry == 0 {
		t.Fatal("retry state not exposed", state)
	}
	fail.Store(false)
	awaitLoads(t, d, func(states map[string]davLoadState) bool {
		return states["acct"].State == "mounted" && calls.Load() >= 3
	})
}

func TestDAVInitialMountFailureRetriesAutomatically(t *testing.T) {
	d, in := asyncFixture(t)
	addAsyncAccount(d, "acct")
	in.Mounts = []davMountInput{{Account: "acct", Alias: "one", Root: "0"}}
	fake := newFakeDAV(t)
	var calls atomic.Int64
	d.mountLoader = func(ctx context.Context, selection davMountInput, account guiAccount) (*davMount, error) {
		if calls.Add(1) == 1 {
			return nil, errors.New("network not ready")
		}
		return &davMount{Alias: selection.Alias, Root: selection.Root, Identity: davIdentity(account), drive: fake}, nil
	}
	if _, err := d.Start(context.Background(), in); err != nil {
		t.Fatal(err)
	}
	awaitLoads(t, d, func(states map[string]davLoadState) bool {
		return states["acct"].State == "mounted" && calls.Load() == 2
	})
}

func TestMountRetryDelayIsBounded(t *testing.T) {
	if got := mountRetryDelay(0); got != 5*time.Second {
		t.Fatal(got)
	}
	if got := mountRetryDelay(5 * time.Minute); got != 5*time.Minute {
		t.Fatal(got)
	}
}
