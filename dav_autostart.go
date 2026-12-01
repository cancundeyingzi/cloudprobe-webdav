package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"reflect"

	"slices"
	"time"
)

type davLoadState struct {
	State string `json:"state"`
	Error string `json:"error,omitempty"`
	Kept  bool   `json:"kept_previous,omitempty"`
	Retry int64  `json:"retry_after_seconds,omitempty"`
}

const davSettingsConflict = "settings_conflict"

func mountRetryDelay(previous time.Duration) time.Duration {
	if previous <= 0 {
		return 5 * time.Second
	}
	return min(5*time.Minute, previous*2)
}

func cloneLoadStates(src map[string]davLoadState) map[string]davLoadState {
	dst := map[string]davLoadState{}
	for k, v := range src {
		dst[k] = v
	}
	return dst
}
func appendUnique(values []string, value string) []string {
	if value != "" && !slices.Contains(values, value) {
		return append(values, value)
	}
	return values
}
func savedMountInput(s davMountInput, a guiAccount) davSavedMount {
	m := davSavedMount{Identity: davIdentity(a), Alias: s.Alias, Root: s.Root, Writable: s.Writable, UploadStorageMode: s.UploadStorageMode}
	if s.OpenList != nil {
		m.OpenListEnabled = s.OpenList.Enabled
		m.OpenListAddress = s.OpenList.Address
		m.OpenListRoot = s.OpenList.Root
	}
	return m
}
func (d *davManager) AutoStart(ctx context.Context) {
	d.mu.Lock()
	c := d.config
	d.mu.Unlock()
	port := c.Port
	if port == 0 {
		port = 50146
	}
	_, err := d.Start(ctx, davStartInput{restore: true, Listen: c.Listen, Port: port, Username: c.Username, MaxUploadMiB: c.MaxUploadMiB, UploadConcurrency: c.UploadConcurrency, UploadMode: c.UploadMode, transferOptions: c.transferOptions})
	if err != nil {
		msg := d.app.redactDAV(err.Error())
		d.mu.Lock()
		if d.run != nil {
			d.mu.Unlock()
			return
		}
		d.lastError = msg
		d.mu.Unlock()
		d.app.event("WebDAV 自动启动失败：" + msg)
	}
}
func (d *davManager) watchMounts(ctx context.Context) {
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	slots := make(chan struct{}, 4)
	for {
		d.reconcileMounts(ctx, slots)
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}
func (d *davManager) reconcileMounts(ctx context.Context, slots chan struct{}) {
	d.controlMu.Lock()
	defer d.controlMu.Unlock()
	if ctx.Err() != nil {
		return
	}
	d.mu.Lock()
	if d.run == nil || d.run.ctx != ctx {
		d.mu.Unlock()
		return
	}
	cfg := d.config
	d.mu.Unlock()
	d.app.mu.Lock()
	accounts := make([]guiAccount, 0, len(d.app.accounts))
	for _, a := range d.app.accounts {
		accounts = append(accounts, cloneGUIAccount(a))
	}
	d.app.mu.Unlock()
	d.removeAbsentMounts(accounts)
	slices.SortFunc(accounts, func(a, b guiAccount) int {
		if a.Key < b.Key {
			return -1
		}
		if a.Key > b.Key {
			return 1
		}
		return 0
	})
	for _, account := range accounts {
		if davIdentity(account) == "" {
			continue
		}
		next, err := d.acceptMountAccount(ctx, cfg, account)
		if err != nil {
			message := "保存挂载配置失败：" + d.app.redactDAV(err.Error())
			d.mu.Lock()
			d.loads[account.Key] = davLoadState{State: "failed", Error: message}
			d.mu.Unlock()
			continue
		}
		cfg = next
		for _, selected := range cfg.Mounts {
			if selected.Identity == davIdentity(account) {
				d.scheduleMount(ctx, account, selected, cfg, slots)
			}
		}
	}
}
func (d *davManager) removeAbsentMounts(accounts []guiAccount) {
	active := map[string]bool{}
	for _, a := range accounts {
		active[davIdentity(a)] = true
	}
	d.mu.Lock()
	kept := make([]*davMount, 0, len(d.mounts))
	for _, m := range d.mounts {
		if active[m.Identity] {
			kept = append(kept, m)
		}
	}
	if len(kept) != len(d.mounts) {
		d.mounts = kept
		d.fs.mountMu.Lock()
		d.fs.mounts = append([]*davMount{}, kept...)
		d.fs.mountMu.Unlock()
	}
	for key, a := range d.attempted {
		if !active[davIdentity(a)] {
			delete(d.attempted, key)
			delete(d.loads, a.Key)
			if d.jobs[key].State != davSettingsConflict {
				delete(d.jobs, key)
			}
			delete(d.retryAt, key)
			delete(d.retryDelay, key)
		}
	}
	d.mu.Unlock()
}

func (d *davManager) acceptMountAccount(ctx context.Context, cfg davSavedConfig, a guiAccount) (davSavedConfig, error) {
	id := davIdentity(a)
	if slices.Contains(cfg.KnownAccounts, id) || slices.ContainsFunc(cfg.Mounts, func(m davSavedMount) bool { return m.Identity == id }) {
		return cfg, nil
	}
	aliasBase := map[string]string{"mobile": "移动云盘", "wopan": "联通云盘", "quark": "夸克网盘"}[a.Provider]
	alias := ""
	for n := 1; ; n++ {
		alias = fmt.Sprintf("%s-%d", aliasBase, n)
		if !slices.ContainsFunc(cfg.Mounts, func(m davSavedMount) bool { return m.Alias == alias }) {
			break
		}
	}
	root := a.Root
	if (a.Provider == "wopan" || a.Provider == "quark") && root == "root" {
		root = "0"
	}
	m := davSavedMount{Identity: id, Alias: alias, Root: root, Writable: true}
	if a.Provider == "quark" {
		m.UploadStorageMode = "auto"
	}
	next := cfg
	next.Mounts = append(append([]davSavedMount{}, cfg.Mounts...), m)
	next.KnownAccounts = appendUnique(append([]string{}, cfg.KnownAccounts...), id)
	if err := d.replaceRunningConfig(ctx, cfg, next); err != nil {
		return cfg, err
	}
	return next, nil
}

// Caller holds controlMu, which serializes in-process changes to d.config.
func (d *davManager) replaceRunningConfig(ctx context.Context, cfg, next davSavedConfig) error {
	if err := validateSavedDAVMounts(next.Mounts); err != nil {
		return err
	}
	lockCtx, lockCancel := context.WithTimeout(ctx, 2*time.Second)
	lease, err := lockFileWait(lockCtx, filepath.Join(d.app.data, "webdav-config.lock"))
	lockCancel()
	if err == nil {
		disk, readErr := readDAVConfig(filepath.Join(d.app.data, "webdav.json"))
		if readErr != nil {
			err = readErr
		} else if !sameDAVConfig(disk, cfg) {
			err = errors.New("挂载配置已被其他进程修改，请停止并重新启动服务")
		} else {
			err = writeDAVConfig(filepath.Join(d.app.data, "webdav.json"), next)
		}
		lease.Close()
	}
	if err != nil {
		return err
	}
	d.mu.Lock()
	d.config = next
	d.mu.Unlock()
	return nil
}

func (d *davManager) scheduleMount(ctx context.Context, a guiAccount, selected davSavedMount, cfg davSavedConfig, slots chan struct{}) {
	d.mu.Lock()
	old, attempted := d.attempted[selected.Alias]
	state := d.jobs[selected.Alias]
	if state.State == davSettingsConflict {
		// A returning account still has the same rejected settings from this run.
		if !attempted {
			d.attempted[selected.Alias] = a
			state.Kept = false
			d.setLoadState(selected.Alias, a.Key, state)
		}
		d.mu.Unlock()
		return
	}
	changed := attempted && (!reflect.DeepEqual(old.credentials, a.credentials) || !reflect.DeepEqual(old.Channels, a.Channels))
	retryDue := !d.retryAt[selected.Alias].IsZero() && !time.Now().Before(d.retryAt[selected.Alias])
	if state.State == "loading" || attempted && !changed && !retryDue {
		d.mu.Unlock()
		return
	}
	select {
	case slots <- struct{}{}:
	default:
		d.mu.Unlock()
		return
	}
	d.attempted[selected.Alias] = a
	d.setLoadState(selected.Alias, a.Key, davLoadState{State: "loading"})
	runtime := d.transfers
	fs := d.fs
	d.mu.Unlock()
	sel := davMountInput{Account: a.Key, Alias: selected.Alias, Root: selected.Root, Writable: selected.Writable, UploadStorageMode: selected.UploadStorageMode, rootProof: selected.MobileRoot}
	d.mu.Lock()
	if original, ok := d.mountInputs[selected.Alias]; ok {
		sel.OpenList = original.OpenList
	}
	d.mu.Unlock()
	go d.loadMount(ctx, a, sel, cfg, runtime, fs, slots)
}

func (d *davManager) loadMount(ctx context.Context, a guiAccount, sel davMountInput, cfg davSavedConfig, runtime *transferRuntime, fs *davFS, slots chan struct{}) {
	defer func() { <-slots }()
	probe, cancel := context.WithTimeout(ctx, 80*time.Second)
	defer cancel()
	var m *davMount
	var saved davSavedMount
	var err error
	if d.mountLoader != nil {
		m, err = d.mountLoader(probe, sel, a)
	} else if safeFilename(sel.Alias) != nil {
		err = errors.New("挂载名称无效，请停止服务后修改")
	} else {
		m, saved, err = d.prepareMount(probe, sel, a, cfg, runtime)
	}
	d.finishMountLoad(ctx, a, sel, m, saved.MobileRoot, err, fs)
}

func (d *davManager) finishMountLoad(ctx context.Context, a guiAccount, sel davMountInput, m *davMount, verifiedRoot *mobileMountRootProof, err error, fs *davFS) {
	d.controlMu.Lock()
	defer d.controlMu.Unlock()
	if ctx.Err() != nil {
		return
	}
	d.app.mu.Lock()
	current, exists := d.app.accounts[a.Key]
	d.app.mu.Unlock()
	sameAccount := exists && davIdentity(current) == davIdentity(a)
	var conflict *openListRevisionConflict
	rejectedSettings := sel.OpenList != nil && errors.As(err, &conflict)
	if !sameAccount && !rejectedSettings {
		return
	}
	if err == nil && verifiedRoot != nil && !reflect.DeepEqual(sel.rootProof, verifiedRoot) {
		err = d.saveVerifiedMobileRoot(ctx, sel, m.Identity, verifiedRoot)
	}
	message := ""
	if err != nil {
		message = d.app.redactDAV(err.Error())
	} else if m.rootProbeErr != nil {
		message = d.app.redactDAV(m.rootProbeErr.Error())
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.run == nil || d.run.ctx != ctx {
		return
	}
	state := davLoadState{State: "mounted"}
	var previous *davMount
	if err != nil {
		state = davLoadState{State: "failed", Error: message}
		if rejectedSettings {
			state.State = davSettingsConflict
		}
		for _, existing := range d.mounts {
			if existing.Alias == sel.Alias {
				state.Kept = true
				previous = existing
				break
			}
		}
	}
	if state.State == davSettingsConflict || err == nil && m.rootProbeErr == nil {
		delete(d.retryAt, sel.Alias)
		delete(d.retryDelay, sel.Alias)
	} else {
		state.Error = message
		d.retryDelay[sel.Alias] = mountRetryDelay(d.retryDelay[sel.Alias])
		state.Retry = int64(d.retryDelay[sel.Alias].Seconds())
		d.retryAt[sel.Alias] = time.Now().Add(d.retryDelay[sel.Alias])
	}
	if !sameAccount {
		// Keep the rejected intent even if this account left before its worker finished.
		d.jobs[sel.Alias] = state
		return
	}
	if err == nil && sel.OpenList != nil {
		// A later credential refresh or native-root retry reads the saved
		// settings instead of submitting the user's original edit again.
		delete(d.mountInputs, sel.Alias)
	}
	d.setLoadState(sel.Alias, a.Key, state)
	next := make([]*davMount, 0, len(d.mounts)+1)
	for _, existing := range d.mounts {
		if existing.Alias != sel.Alias {
			next = append(next, existing)
		}
	}
	if err == nil || state.Kept {
		if err == nil {
			next = append(next, m)
		} else {
			next = append(next, previous)
		}
	}
	slices.SortFunc(next, func(a, b *davMount) int {
		if a.Alias < b.Alias {
			return -1
		}
		if a.Alias > b.Alias {
			return 1
		}
		return 0
	})
	d.mounts = next
	fs.mountMu.Lock()
	fs.mounts = append([]*davMount{}, next...)
	fs.mountMu.Unlock()
	fs.dirCache.invalidate(sel.Alias)
	fs.cacheMu.Lock()
	fs.quotas = nil
	fs.cacheMu.Unlock()
}
func (d *davManager) retryMount(account string) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.run == nil {
		return errors.New("WebDAV 已停止，请先启动服务")
	}
	if d.loads[account].State == "loading" {
		return nil
	}
	if state := d.loads[account]; state.State == davSettingsConflict {
		return errors.New(state.Error)
	}
	for alias, a := range d.attempted {
		if a.Key == account && d.jobs[alias].State != davSettingsConflict {
			d.retryAt[alias] = time.Now()
		}
	}
	return nil
}

// Caller holds d.mu. One account can have several read-only mount roots.
func (d *davManager) setLoadState(alias, account string, state davLoadState) {
	d.jobs[alias] = state
	aggregate := davLoadState{State: "mounted"}
	for key, a := range d.attempted {
		if a.Key != account {
			continue
		}
		v := d.jobs[key]
		if v.State == "loading" {
			aggregate = v
			break
		}
		if v.State == "failed" || v.Retry > 0 && aggregate.State != "failed" {
			aggregate = v
		} else if v.State == davSettingsConflict && aggregate.State == "mounted" && aggregate.Retry == 0 {
			aggregate = v
		}
	}
	d.loads[account] = aggregate
}

func sameDAVConfig(a, b davSavedConfig) bool {
	x, _ := json.Marshal(a)
	y, _ := json.Marshal(b)
	return bytes.Equal(x, y)
}
