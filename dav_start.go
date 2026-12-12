package main

import (
	"context"
	"crypto/pbkdf2"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"net"
	"net/http"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	"golang.org/x/net/webdav"
)

func prepareDAVSettings(in *davStartInput, previous davSavedConfig) (*davSavedConfig, string, error) {
	if in.Listen == "" {
		in.Listen = "127.0.0.1"
	}
	if in.Listen != "127.0.0.1" && in.Listen != "0.0.0.0" {
		return nil, "", errors.New("监听地址请选择 127.0.0.1 或 0.0.0.0")
	}
	if in.Port < 1 || in.Port > 65535 {
		return nil, "", errors.New("端口需为 1—65535")
	}
	if in.Username == "" {
		in.Username = "cloudprobe"
	}
	if len(in.Username) > 100 || strings.ContainsAny(in.Username, ":\r\n\x00") {
		return nil, "", errors.New("WebDAV 用户名无效")
	}
	if in.MaxUploadMiB == 0 {
		in.MaxUploadMiB = 10240
	}
	if in.MaxUploadMiB < 1 || in.MaxUploadMiB > 1048576 {
		return nil, "", errors.New("上传上限需为 1—1048576 MiB")
	}
	if in.UploadConcurrency < 0 || in.UploadConcurrency > 16 {
		return nil, "", errors.New("每文件上传并发需为 1—16，留空默认 4")
	}
	if in.UploadMode != "" && in.UploadMode != "auto" && in.UploadMode != "http1" && in.UploadMode != "http2" {
		return nil, "", errors.New("上传传输模式请选择 HTTP/1.1 独立连接或 HTTP/2 共享连接对照")
	}
	cfg := davSavedConfig{Listen: in.Listen, Port: in.Port, Username: in.Username, MaxUploadMiB: in.MaxUploadMiB, UploadConcurrency: uploadConcurrency(in.UploadConcurrency), UploadMode: uploadMode(in.UploadMode), PasswordHash: previous.PasswordHash, Salt: previous.Salt, GeneratedPassword: previous.GeneratedPassword}
	cfg.transferOptions = in.transferOptions.defaults()
	if err := cfg.transferOptions.validate(); err != nil {
		return nil, "", err
	}
	generated := ""
	if in.Password == "" && cfg.PasswordHash == "" {
		in.Password = randomKey()[:24]
		generated = in.Password
	}
	if in.Password != "" {
		if len(in.Password) < 12 || len(in.Password) > 512 {
			return nil, "", errors.New("密码长度需为 12—512 个字节；留空可保留已设密码或首次自动生成")
		}
		salt := make([]byte, 16)
		if _, e := rand.Read(salt); e != nil {
			return nil, "", e
		}
		h, _ := pbkdf2.Key(sha256.New, in.Password, salt, 100000, 32)
		cfg.Salt = hex.EncodeToString(salt)
		cfg.PasswordHash = hex.EncodeToString(h)
		cfg.GeneratedPassword = ""
		if generated != "" {
			protected, err := protectLocal([]byte(generated))
			if err != nil {
				return nil, "", err
			}
			cfg.GeneratedPassword = base64.StdEncoding.EncodeToString(protected)
		}
	}
	return &cfg, generated, nil
}

func configureDAVMounts(in *davStartInput, cfg *davSavedConfig, previous davSavedConfig, accounts map[string]guiAccount) error {
	cfg.KnownAccounts = append([]string{}, previous.KnownAccounts...)
	if !in.restore || previous.KnownAccounts == nil && len(previous.Mounts) > 0 {
		for _, a := range accounts {
			cfg.KnownAccounts = appendUnique(cfg.KnownAccounts, davIdentity(a))
		}
	}
	if in.restore {
		cfg.Mounts = append([]davSavedMount{}, previous.Mounts...)
	}
	if !in.restore {
		for _, saved := range previous.Mounts {
			present := false
			for _, a := range accounts {
				if davIdentity(a) == saved.Identity {
					present = true
					break
				}
			}
			if !present {
				cfg.Mounts = append(cfg.Mounts, saved)
			}
		}
	}
	for i := range in.Mounts {
		sel := &in.Mounts[i]
		a, ok := accounts[sel.Account]
		if !ok || davIdentity(a) == "" {
			return errors.New("所选账号缺少稳定身份，请刷新账号列表")
		}
		if sel.Root == "" {
			sel.Root = a.Root
		}
		if (a.Provider == "wopan" || a.Provider == "quark") && sel.Root == "root" {
			sel.Root = "0"
		}
	}
	for _, sel := range in.Mounts {
		a := accounts[sel.Account]
		saved := savedMountInput(sel, a)
		if !in.restore {
			if a.Provider == "mobile" {
				proof, err := previousMobileRoot(previous.Mounts, saved)
				if err != nil {
					return err
				}
				saved.MobileRoot = proof
			}
			cfg.Mounts = append(cfg.Mounts, saved)
		}
	}
	return validateSavedDAVMounts(cfg.Mounts)
}

type davServerRun struct {
	recovery sync.WaitGroup
	ctx      context.Context
	cancel   context.CancelFunc
	listener net.Listener
	server   *http.Server
	done     chan struct{}
	err      error // Published by closing done.
}

func (run *davServerRun) stop() {
	run.cancel()
	// The instance owns the socket even before net/http registers it.
	_ = run.listener.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 12*time.Second)
	defer cancel()
	if err := run.server.Shutdown(ctx); err != nil {
		_ = run.server.Close()
	}
	<-run.done
	run.recovery.Wait()
}

func (d *davManager) serveDAV(run *davServerRun) {
	err := run.server.Serve(run.listener)
	unexpected := run.ctx.Err() == nil
	run.cancel()
	if unexpected {
		_ = run.server.Close()
	}
	d.mu.Lock()
	// Startup registers the recovery workers while publishing d.run under
	// this mutex. Do not expose a vacant generation before those workers end.
	if d.run == run {
		d.mu.Unlock()
		run.recovery.Wait()
		d.mu.Lock()
	}
	defer d.mu.Unlock()
	run.err = err
	if d.run == run {
		d.run = nil
		d.generation++
		if unexpected && !errors.Is(err, http.ErrServerClosed) {
			d.lastError = d.app.redactDAV(err.Error())
		}
	}
	close(run.done)
}

func (d *davManager) startDAVListener(in davStartInput, cfg davSavedConfig, previous []davSavedMount) error {
	g := d.app
	password := cfg.verifiedGeneratedPassword()
	if d.overwrites == nil {
		d.overwrites = openOverwriteJournal(filepath.Join(g.data, "webdav-overwrites"))
		if d.overwrites.loadErr != nil {
			g.event("WebDAV 覆盖恢复记录读取失败，已暂停写入：" + g.redactDAV(d.overwrites.loadErr.Error()))
		}
	}
	if !in.restore {
		if err := checkMobileOverwriteRootChanges(previous, cfg.Mounts, d.overwrites.pending()); err != nil {
			return err
		}
	}
	transfers := newTransferRuntime(cfg.transferOptions)
	var mounts []*davMount
	loads := map[string]davLoadState{}
	listener, e := net.Listen("tcp", net.JoinHostPort(in.Listen, strconv.Itoa(in.Port)))
	if e != nil {
		return e
	}
	spool := filepath.Join(g.data, "webdav-spool")
	if d.spoolBudget == nil {
		d.spoolBudget = &spoolBudget{dir: spool, available: diskAvailable}
	}
	fs := &davFS{mounts: mounts, spool: spool, spoolBudget: d.spoolBudget, overwrites: d.overwrites, maxUpload: in.MaxUploadMiB << 20, transfers: transfers}
	handler := &webdav.Handler{Prefix: "/dav", FileSystem: fs, LockSystem: webdav.NewMemLS(), Logger: func(r *http.Request, err error) {
		if state := davState(r.Context()); state != nil && state.err == nil && err != nil {
			state.err = err
		}
	}}
	serviceCtx, cancel := context.WithCancel(context.Background())
	fs.locks = handler.LockSystem
	reapEmptyCheckpoints(serviceCtx, filepath.Join(fs.spool, "resume"), "")
	fs.loadPendingUploads()
	service := &davService{manager: d, fs: fs, handler: handler, username: cfg.Username, salt: cfg.Salt, passwordHash: cfg.PasswordHash}
	ready := make(chan struct{})
	server := &http.Server{Handler: service, ReadHeaderTimeout: 10 * time.Second, IdleTimeout: 60 * time.Second, MaxHeaderBytes: 64 << 10}
	server.BaseContext = func(net.Listener) context.Context {
		// Serve registers the listener before calling BaseContext.
		close(ready)
		return serviceCtx
	}
	server.ConnContext = func(ctx context.Context, conn net.Conn) context.Context {
		return context.WithValue(ctx, davIncomingConnectionKey{}, "webdav-"+randomKey()[:10])
	}
	if e = writeDAVConfig(filepath.Join(g.data, "webdav.json"), cfg); e != nil {
		cancel()
		listener.Close()
		return e
	}
	spoolMiB := cfg.UploadSpoolMiB
	if spoolMiB == 0 {
		spoolMiB = max(20480, cfg.MaxUploadMiB)
	}
	if err := fs.spoolBudget.configure(spoolMiB<<20, cfg.UploadSpoolMinFreeMiB<<20); err != nil {
		g.event("WebDAV 磁盘暂存对账失败：" + g.redactDAV(err.Error()))
	}
	run := &davServerRun{ctx: serviceCtx, cancel: cancel, listener: listener, server: server, done: make(chan struct{})}
	go d.serveDAV(run)
	select {
	case <-run.done:
		return run.err
	case <-ready:
	}
	d.mu.Lock()
	select {
	case <-run.done:
		d.mu.Unlock()
		return run.err
	default:
	}
	d.config = cfg
	d.fs = fs
	d.mountInputs = map[string]davMountInput{}
	for _, sel := range in.Mounts {
		d.mountInputs[sel.Alias] = sel
	}
	d.loads = loads
	d.jobs = map[string]davLoadState{}
	d.attempted = map[string]guiAccount{}
	d.retryAt = map[string]time.Time{}
	d.retryDelay = map[string]time.Duration{}
	d.generatedPassword = password
	d.generation++
	d.transfers = transfers
	d.mounts = mounts
	d.run = run
	run.recovery.Go(func() { d.watchOverwriteRecovery(serviceCtx, fs) })
	run.recovery.Go(func() { service.watchUploadCommits(serviceCtx) })
	d.urls = davURLs(in.Listen, in.Port)
	d.lastError = ""
	d.mu.Unlock()
	go d.watchMounts(serviceCtx)
	g.event(fmt.Sprintf("WebDAV 已启动，挂载 %d 个云盘", len(mounts)))
	return nil
}
