package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
)

func TestOpenListStaleDisablePreservesConcurrentEnable(t *testing.T) {
	d, in, _, _ := warningStartFixture(t, "healthy")
	in.Mounts[0].Writable = false
	in.Mounts[0].OpenList = &openListInput{}
	sel := in.Mounts[0]
	account := d.app.accounts[sel.Account]
	identity := davIdentity(account)
	key := identity + ":" + sel.Alias
	other := &guiApp{data: d.app.data}
	enable, err := other.openListConfig(key, &openListInput{Enabled: true, Token: "latest"}, identity+"\x00"+sel.Root)
	if err != nil {
		t.Fatal(err)
	}
	// Mount setup runs after the first instance has read the revision for its disable.
	setup := d.wopanClientSetup
	var attempts atomic.Int32
	d.wopanClientSetup = func(drive *wopanDAVDrive) {
		setup(drive)
		if attempts.Add(1) == 1 {
			if err := other.saveOpenList(t.Context(), key, *enable); err != nil {
				t.Error(err)
			}
		}
	}
	if _, err := d.Start(t.Context(), in); err != nil {
		t.Fatal(err)
	}
	awaitLoads(t, d, func(s map[string]davLoadState) bool { return s[sel.Account].State == davSettingsConflict })
	d.mu.Lock()
	ctx := d.run.ctx
	state := d.jobs[sel.Alias]
	autoRetry := d.retryAt[sel.Alias]
	d.mu.Unlock()
	if state.Retry != 0 || !autoRetry.IsZero() {
		t.Fatal("conflicting settings scheduled for automatic retry", state)
	}
	if err := d.retryMount(sel.Account); err == nil || !strings.Contains(err.Error(), "重新提交设置") {
		t.Fatal("manual retry accepted rejected settings", err)
	}
	// Force watcher reconciliation on both credential changes and account reappearance.
	slots := make(chan struct{}, 4)
	replacement := cloneGUIAccount(account)
	replacement.credentials["token"] = "refreshed"
	d.app.mu.Lock()
	d.app.accounts[sel.Account] = replacement
	d.app.mu.Unlock()
	d.reconcileMounts(ctx, slots)
	d.app.mu.Lock()
	delete(d.app.accounts, sel.Account)
	d.app.mu.Unlock()
	d.reconcileMounts(ctx, slots)
	d.app.mu.Lock()
	d.app.accounts[sel.Account] = replacement
	d.app.mu.Unlock()
	d.reconcileMounts(ctx, slots)
	status := d.Status()["account_loads"].(map[string]davLoadState)[sel.Account]
	if status.State != davSettingsConflict || attempts.Load() != 1 {
		t.Fatal("watcher replayed rejected settings", status, attempts.Load())
	}
	got, err := other.openListConfig(key, nil, enable.Identity)
	if err != nil || got == nil || got.Revision != 1 || got.Token != "latest" {
		t.Fatal("concurrent enable lost", err)
	}

	d.Stop()
	if _, err := d.Start(t.Context(), in); err != nil {
		t.Fatal("fresh disable failed", err)
	}
	awaitLoads(t, d, func(s map[string]davLoadState) bool { return s[sel.Account].State == "mounted" })
	if got, err := other.openListConfig(key, nil, enable.Identity); err != nil || got != nil {
		t.Fatal("disabled configuration was loaded", err)
	}
	raw, err := os.ReadFile(filepath.Join(d.app.data, "openlist-config.bin"))
	if err != nil {
		t.Fatal(err)
	}
	plain, err := unprotectLocal(raw)
	if err != nil {
		t.Fatal(err)
	}
	var saved map[string]openListSaved
	if err := json.Unmarshal(plain, &saved); err != nil {
		t.Fatal(err)
	}
	if tombstone := saved[key]; tombstone.Enabled || tombstone.Identity != identity || tombstone.Revision != 2 || tombstone.Token != "" {
		t.Fatal("disable did not preserve the account identity and new revision or retained an active credential")
	}
}

func TestOpenListRejectedEnableDoesNotBlockSiblingRestore(t *testing.T) {
	d, in := asyncFixture(t)
	addAsyncAccount(d, "account")
	in.Mounts = []davMountInput{
		{Account: "account", Alias: "explicit", Root: "0", OpenList: &openListInput{Enabled: true}},
		{Account: "account", Alias: "restore", Root: "sub"},
	}
	drive := newFakeDAV(t)
	var explicit, restored atomic.Int32
	d.mountLoader = func(ctx context.Context, s davMountInput, a guiAccount) (*davMount, error) {
		if s.OpenList != nil {
			explicit.Add(1)
			return nil, fmt.Errorf("saving settings: %w", &openListRevisionConflict{expected: 1, current: 2})
		}
		if restored.Add(1) == 1 {
			return nil, &openListRevisionConflict{expected: 1, current: 2}
		}
		return &davMount{Alias: s.Alias, Root: s.Root, Identity: davIdentity(a), drive: drive}, nil
	}
	if _, err := d.Start(t.Context(), in); err != nil {
		t.Fatal(err)
	}
	awaitLoads(t, d, func(s map[string]davLoadState) bool {
		return s["account"].State == "failed" && explicit.Load() == 1 && restored.Load() == 1
	})
	if err := d.retryMount("account"); err != nil {
		t.Fatal("conflicting alias blocked a sibling with no pending setting", err)
	}
	d.mu.Lock()
	ctx := d.run.ctx
	d.mu.Unlock()
	d.reconcileMounts(ctx, make(chan struct{}, 4))
	awaitLoads(t, d, func(s map[string]davLoadState) bool { return s["account"].State == davSettingsConflict })
	if explicit.Load() != 1 || restored.Load() != 2 {
		t.Fatal("unexpected retry counts", explicit.Load(), restored.Load())
	}
}

func TestOpenListSaveWaitsForLockRelease(t *testing.T) {
	g := &guiApp{data: t.TempDir()}
	synctest.Test(t, func(t *testing.T) {
		lease, err := tryLockFile(filepath.Join(g.data, "openlist-config.bin.lock"))
		if err != nil {
			t.Fatal(err)
		}
		defer lease.Close()
		const hold = 1800 * time.Millisecond
		time.AfterFunc(hold, func() { lease.Close() })
		start := time.Now()
		cfg := openListSaved{openListInput: openListInput{Enabled: true, Token: "updated"}, Identity: "account"}
		if err := g.saveOpenList(t.Context(), "key", cfg); err != nil {
			t.Fatal(err)
		}
		if elapsed := time.Since(start); elapsed < hold || elapsed > hold+lockRetryDelay {
			t.Fatalf("save completed after %v with lock held for %v", elapsed, hold)
		}
	})
	stored, err := g.openListConfig("key", nil, "account")
	if err != nil || stored == nil || stored.Token != "updated" || stored.Revision != 1 {
		t.Fatal("save missing after release", err)
	}
}

func TestOpenListSaveLockCancellationAndDeadline(t *testing.T) {
	g := &guiApp{data: t.TempDir()}
	lease, err := tryLockFile(filepath.Join(g.data, "openlist-config.bin.lock"))
	if err != nil {
		t.Fatal(err)
	}
	defer lease.Close()
	for _, tc := range []struct {
		name string
		wait time.Duration
		want error
	}{
		{"cancel", 75 * time.Millisecond, context.Canceled},
		{"caller deadline", 90 * time.Millisecond, context.DeadlineExceeded},
		{"save deadline", openListLockTimeout, context.DeadlineExceeded},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx := t.Context()
				var cancel context.CancelFunc
				switch tc.name {
				case "cancel":
					ctx, cancel = context.WithCancel(ctx)
					defer cancel()
					time.AfterFunc(tc.wait, cancel)
				case "caller deadline":
					ctx, cancel = context.WithTimeout(ctx, tc.wait)
					defer cancel()
				}
				start := time.Now()
				if err := g.saveOpenList(ctx, "key", openListSaved{}); !errors.Is(err, tc.want) {
					t.Fatalf("got %v, want %v", err, tc.want)
				}
				if elapsed := time.Since(start); elapsed != tc.wait {
					t.Fatalf("waited %v, want %v", elapsed, tc.wait)
				}
			})
		})
	}
	if _, err := os.Stat(filepath.Join(g.data, "openlist-config.bin")); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("unsuccessful lock acquisition changed the store", err)
	}
}

func TestOpenListSaveLockTerminalError(t *testing.T) {
	g := &guiApp{data: t.TempDir()}
	if err := os.Mkdir(filepath.Join(g.data, "openlist-config.bin.lock"), 0700); err != nil {
		t.Fatal(err)
	}
	synctest.Test(t, func(t *testing.T) {
		start := time.Now()
		err := g.saveOpenList(t.Context(), "key", openListSaved{})
		if err == nil || time.Since(start) != 0 {
			t.Fatal("permanent lock error should return immediately", err, time.Since(start))
		}
	})
}
