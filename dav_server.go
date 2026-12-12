package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	"golang.org/x/net/webdav"
)

type davMountInput struct {
	rootProof         *mobileMountRootProof
	UploadStorageMode string         `json:"upload_storage_mode,omitempty"`
	OpenList          *openListInput `json:"openlist,omitempty"`
	Account           string         `json:"account"`
	Alias             string         `json:"alias"`
	Root              string         `json:"root"`
	Writable          bool           `json:"writable"`
}
type davStartInput struct {
	restore bool
	transferOptions
	Listen            string          `json:"listen"`
	Port              int             `json:"port"`
	Username          string          `json:"username"`
	Password          string          `json:"password"`
	MaxUploadMiB      int64           `json:"max_upload_mib"`
	UploadConcurrency int             `json:"upload_concurrency"`
	UploadMode        string          `json:"upload_mode"`
	Mounts            []davMountInput `json:"mounts"`
}
type davSavedMount struct {
	MobileRoot        *mobileMountRootProof `json:"mobile_root,omitempty"`
	UploadStorageMode string                `json:"upload_storage_mode,omitempty"`
	OpenListEnabled   bool                  `json:"openlist_enabled,omitempty"`
	OpenListAddress   string                `json:"openlist_address,omitempty"`
	OpenListRoot      string                `json:"openlist_root,omitempty"`
	Identity          string                `json:"identity"`
	Alias             string                `json:"alias"`
	Root              string                `json:"root"`
	Writable          bool                  `json:"writable"`
}
type davSavedConfig struct {
	GeneratedPassword string   `json:"generated_password,omitempty"`
	KnownAccounts     []string `json:"known_accounts,omitempty"`
	transferOptions
	Listen            string          `json:"listen"`
	Port              int             `json:"port"`
	Username          string          `json:"username"`
	Salt              string          `json:"salt"`
	PasswordHash      string          `json:"password_hash"`
	MaxUploadMiB      int64           `json:"max_upload_mib"`
	UploadConcurrency int             `json:"upload_concurrency"`
	UploadMode        string          `json:"upload_mode"`
	Mounts            []davSavedMount `json:"mounts"`
}
type davActivity struct {
	RequestID      string `json:"request_id,omitempty"`
	Time           string `json:"time"`
	Method         string `json:"method"`
	Path           string `json:"path"`
	Status         int    `json:"status"`
	Bytes          int64  `json:"bytes"`
	ReceivedBytes  int64  `json:"received_bytes"`
	SentBytes      int64  `json:"sent_bytes"`
	ConfirmedBytes int64  `json:"confirmed_bytes"`
	DurationMs     int64  `json:"duration_ms"`
	Error          string `json:"error,omitempty"`
}
type davManager struct {
	jobs       map[string]davLoadState
	retryAt    map[string]time.Time
	retryDelay map[string]time.Duration
	// Tests can isolate slow and failing providers while exercising the real listener and loader lifecycle.
	mountLoader       func(context.Context, davMountInput, guiAccount) (*davMount, error)
	mountInputs       map[string]davMountInput
	fs                *davFS
	generatedPassword string
	generation        uint64 // Distinguishes credentials retained by a GUI tab across listener restarts.
	loads             map[string]davLoadState
	attempted         map[string]guiAccount
	// Test transports may replace provider HTTP/bridge requests without bypassing Start.
	wopanClientSetup func(*wopanDAVDrive)
	controlMu        sync.RWMutex
	mu               sync.Mutex
	app              *guiApp
	run              *davServerRun
	spoolBudget      *spoolBudget // Owned by the manager across listener restarts.
	overwrites       *overwriteJournal
	config           davSavedConfig
	mounts           []*davMount
	urls             []string
	activity         []davActivity
	active           int
	lastError        string
	configError      string
	transfers        *transferRuntime
}

func newDAVManager(g *guiApp) *davManager {
	d := &davManager{app: g}
	_ = d.loadConfig()
	return d
}
func davIdentity(a guiAccount) string {
	if stable := valueString(a.credentials["account_identity"]); stable != "" {
		return stable
	}
	id := valueString(a.credentials["user_id"])
	if id == "" {
		id = valueString(a.credentials["username"])
	}
	if id == "" {
		id = valueString(a.credentials["mobile"])
	}
	if strings.TrimSpace(id) == "" {
		return ""
	}
	return davIdentityHash(a.Provider, id)
}
func davIdentityHash(provider, id string) string {
	h := sha256.Sum256([]byte(provider + "\x00" + id))
	return hex.EncodeToString(h[:16])
}
func (d *davManager) Status() map[string]any {
	if d == nil {
		return map[string]any{"running": false}
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	var mounts []map[string]any
	for _, m := range d.mounts {
		mounts = append(mounts, map[string]any{"alias": m.Alias, "provider": m.Provider, "root": m.Root, "writable": m.Writable, "write_status": m.WriteStatus, "write_warning": m.writeWarningSnapshot(), "upload_storage_mode": m.UploadStorageMode})
	}
	var saved []map[string]any
	if d.app != nil {
		d.app.mu.Lock()
		for _, m := range d.config.Mounts {
			for key, a := range d.app.accounts {
				if m.Identity != "" && davIdentity(a) == m.Identity {
					saved = append(saved, map[string]any{"account": key, "alias": m.Alias, "root": m.Root, "writable": m.Writable, "openlist_enabled": m.OpenListEnabled, "openlist_address": m.OpenListAddress, "openlist_root": m.OpenListRoot, "upload_storage_mode": m.UploadStorageMode})
				}
			}
		}
		d.app.mu.Unlock()
	}
	return map[string]any{"generation": d.generation, "generated_password": d.generatedPassword, "account_loads": cloneLoadStates(d.loads), "running": d.run != nil, "listen": d.config.Listen, "port": d.config.Port, "username": d.config.Username, "has_password": d.config.PasswordHash != "", "max_upload_mib": d.config.MaxUploadMiB, "upload_concurrency": uploadConcurrency(d.config.UploadConcurrency), "upload_mode": uploadMode(d.config.UploadMode), "transfer_settings": d.config.transferOptions.defaults(), "transfer_queues": d.transfers.status(), "urls": append([]string{}, d.urls...), "mounts": mounts, "saved_mounts": saved, "activity": append([]davActivity{}, d.activity...), "active": d.active, "last_error": d.lastError, "config_error": d.configError}
}
func (d *davManager) Stop() {
	if d == nil {
		return
	}
	d.controlMu.Lock()
	defer d.controlMu.Unlock()
	d.mu.Lock()
	run := d.run
	d.run = nil
	if run != nil {
		d.generation++
	}
	d.mu.Unlock()
	if run != nil {
		run.stop()
	}
}
func (d *davManager) Start(ctx context.Context, in davStartInput) (map[string]any, error) {
	d.controlMu.Lock()
	defer d.controlMu.Unlock()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	d.mu.Lock()
	previous := d.config
	running := d.run != nil
	configError := d.configError
	d.mu.Unlock()
	if running {
		return nil, errors.New("WebDAV 已运行，请先停止后更改设置")
	}
	if configError != "" {
		return nil, errors.New(configError)
	}
	if err := os.MkdirAll(d.app.data, 0700); err != nil {
		return nil, err
	}
	lease, err := lockFileWait(ctx, filepath.Join(d.app.data, "webdav-config.lock"))
	if err != nil {
		return nil, err
	}
	defer lease.Close()
	if err = d.loadConfig(); err != nil {
		return nil, err
	}
	d.mu.Lock()
	previous = d.config
	d.mu.Unlock()
	g := d.app
	g.mu.Lock()
	accounts := make(map[string]guiAccount, len(g.accounts))
	for k, a := range g.accounts {
		accounts[k] = cloneGUIAccount(a)
	}
	g.mu.Unlock()
	cfg, generated, err := prepareDAVSettings(&in, previous)
	if err != nil {
		return nil, err
	}
	if err := configureDAVMounts(&in, cfg, previous, accounts); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := d.startDAVListener(in, *cfg, previous.Mounts); err != nil {
		return nil, err
	}
	out := d.Status()
	if generated != "" {
		out["generated_password"] = generated
	}
	return out, nil
}
func davURLs(listen string, port int) []string {
	result := []string{fmt.Sprintf("http://127.0.0.1:%d/dav/", port)}
	if listen == "0.0.0.0" {
		addrs, _ := net.InterfaceAddrs()
		for _, a := range addrs {
			ip, _, e := net.ParseCIDR(a.String())
			if e == nil && ip.To4() != nil && !ip.IsLoopback() && ip.IsPrivate() {
				result = append(result, fmt.Sprintf("http://%s:%d/dav/", ip.String(), port))
			}
		}
	}
	return result
}
func writePrivateJSON(file string, v any) error {
	b, e := json.MarshalIndent(v, "", "  ")
	if e != nil {
		return e
	}
	return writePrivateBytes(file, b)
}
func writePrivateBytes(file string, b []byte) error {
	if e := os.MkdirAll(filepath.Dir(file), 0700); e != nil {
		return e
	}
	tmp, e := os.CreateTemp(filepath.Dir(file), ".config-*")
	if e != nil {
		return e
	}
	defer os.Remove(tmp.Name())
	if e = tmp.Chmod(0600); e == nil {
		_, e = tmp.Write(b)
	}
	if e == nil {
		e = tmp.Sync()
	}
	ce := tmp.Close()
	if e == nil {
		e = ce
	}
	if e != nil {
		return e
	}
	return replacePrivateFile(tmp.Name(), file)
}

type davService struct {
	manager                      *davManager
	fs                           *davFS
	handler                      *webdav.Handler
	username, salt, passwordHash string
	authOnce                     sync.Once
	auth                         *davAuthenticator
	requestOnce                  sync.Once
	requestSlots                 chan struct{}
	bodyIdleTimeout              time.Duration
}
type davIncomingConnectionKey struct{}

func (s *davService) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	inbound := newDAVInboundBody(w, r, s.bodyIdleTimeout)
	// Keep net/http's original request body intact. It inspects that concrete
	// body during early close to half-close TCP and let the error response reach
	// a client that is still uploading, before resetting the connection.
	r = r.WithContext(context.WithValue(r.Context(), davInboundKey{}, inbound))
	r.Body = inbound
	defer inbound.finish()
	s.requestOnce.Do(func() { s.requestSlots = make(chan struct{}, 256) })
	select {
	case s.requestSlots <- struct{}{}:
		defer func() { <-s.requestSlots }()
	default:
		w.Header().Set("Connection", "close")
		http.Error(w, "请求队列已满，请稍后重试", http.StatusServiceUnavailable)
		return
	}
	started := time.Now()
	state := &davRequestState{method: r.Method, expectedSize: -1, copySize: -1, externalRange: r.Header.Get("Range") != ""}
	r = r.WithContext(context.WithValue(r.Context(), davRequestKey{}, state))
	var runtime *runtimeLog
	if s.manager != nil && s.manager.app != nil {
		runtime = s.manager.app.runLog
	}
	logCtx := newRunTrace(r.Context(), runtime, r.Method, strings.TrimPrefix(r.URL.Path, "/dav"))
	for _, m := range s.fs.mountSnapshot() {
		if r.URL.Path == "/dav/"+m.Alias || strings.HasPrefix(r.URL.Path, "/dav/"+m.Alias+"/") {
			logCtx = scopedDAV(logCtx, m, "")
			break
		}
	}
	logCtx = withTransfers(logCtx, s.fs.transfers)
	r = r.WithContext(logCtx)
	tr := logCtx.Value(runTraceKey{}).(*runTrace)
	connectionID, _ := r.Context().Value(davIncomingConnectionKey{}).(string)
	localAddress := r.Host
	if addr, ok := r.Context().Value(http.LocalAddrContextKey).(net.Addr); ok {
		localAddress = addr.String()
	}
	state.finish = func(success bool) error { return s.fs.finishOverwrite(r.Context(), state, success) }
	rw := &davResponse{ResponseWriter: w, state: state, head: r.Method == "HEAD", redact: s.redact, inbound: inbound}
	rw.Header().Set("X-Content-Type-Options", "nosniff")
	rw.Header().Set("Cache-Control", "no-cache")
	rw.Header().Set("X-CloudProbe-Request-ID", tr.id)
	defer func() {
		status := rw.status
		if status == 0 {
			status = 200
		}
		s.recordWriteResult(r, state, status)
		entry := runLogEntry{Operation: "WebDAV 请求", Source: "第三方客户端", Result: strconv.Itoa(status), DurationMs: time.Since(started).Milliseconds(), ReceivedBytes: state.bodyBytes, SentBytes: tr.sent.Load(), ConfirmedBytes: tr.confirmed.Load(), ResponseBytes: rw.bytes, Error: s.safeError(state.err)}
		entry.ConnectionID, entry.Protocol, entry.LocalAddress, entry.RemoteAddress = connectionID, r.Proto, localAddress, r.RemoteAddr
		if r.Method == "PUT" {
			entry.Bytes = state.bodyBytes
			if status >= 200 && status < 300 {
				entry.BytesPerSecond = rateFor(state.bodyBytes, time.Since(started))
			}
			entry.Detail = "整体速度含目录解析、收包暂存、排队、云端传输及提交；响应体大小单独记录"
		}
		if r.Method == "GET" {
			entry.Bytes = tr.downloaded.Load()
			entry.BytesPerSecond = rateFor(rw.bytes, time.Since(started))
		}
		logDAV(logCtx, entry)
		if s.manager != nil {
			s.manager.mu.Lock()
			s.manager.activity = append(s.manager.activity, davActivity{RequestID: tr.id, Time: time.Now().Format("15:04:05"), Method: r.Method, Path: r.URL.Path, Status: status, Bytes: rw.bytes, ReceivedBytes: state.bodyBytes, SentBytes: tr.sent.Load(), ConfirmedBytes: tr.confirmed.Load(), DurationMs: time.Since(started).Milliseconds(), Error: entry.Error})
			if len(s.manager.activity) > 150 {
				s.manager.activity = s.manager.activity[len(s.manager.activity)-150:]
			}
			s.manager.mu.Unlock()
		}
	}()
	if code := s.authenticationStatus(r); code != 0 {
		rw.Header().Set("Connection", "close")
		if code == http.StatusUnauthorized {
			state.err = davAuthDiagnostic(r)
			rw.Header().Set("WWW-Authenticate", `Basic realm="CloudProbe WebDAV", charset="UTF-8"`)
			http.Error(rw, "需要 WebDAV 用户名和密码", code)
		} else {
			rw.Header().Set("Retry-After", "1")
			http.Error(rw, "认证请求过多或暂不可用，请稍后重试", code)
		}
		return
	}
	logDAV(logCtx, runLogEntry{Operation: "WebDAV 请求", Source: "第三方客户端", Result: "开始", ConnectionID: connectionID, Protocol: r.Proto, LocalAddress: localAddress, RemoteAddress: r.RemoteAddr})
	if origin := r.Header.Get("Origin"); origin != "" {
		u, e := url.Parse(origin)
		if e != nil || u.Host != r.Host {
			http.Error(rw, "Origin rejected", 403)
			return
		}
	}
	if r.URL.Path != "/dav" && !strings.HasPrefix(r.URL.Path, "/dav/") {
		http.NotFound(rw, r)
		return
	}
	if _, e := davPath(strings.TrimPrefix(r.URL.Path, "/dav")); e != nil {
		http.Error(rw, "路径无效", 400)
		return
	}
	if strings.Contains(strings.ToLower(r.URL.RawPath), "%2f") || strings.Contains(strings.ToLower(r.URL.RawPath), "%5c") {
		http.Error(rw, "路径分隔符编码无效", 400)
		return
	}
	downloadsBody := r.Method == http.MethodGet || r.Method == http.MethodPost
	if s.fs.transfers != nil && (r.Method == "PUT" || downloadsBody || r.Method == "COPY") {
		kind := "下载"
		if !downloadsBody {
			kind = "上传"
		}
		release, err := s.fs.transfers.file(r.Context(), kind, strings.TrimPrefix(r.URL.Path, "/dav"))
		if err != nil {
			http.Error(rw, "传输队列已取消", http.StatusRequestTimeout)
			return
		}
		defer release()
	}
	if s.manager != nil {
		s.manager.mu.Lock()
		s.manager.active++
		s.manager.mu.Unlock()
		defer func() { s.manager.mu.Lock(); s.manager.active--; s.manager.mu.Unlock() }()
	}
	if r.Method == "PROPFIND" && r.Header.Get("Depth") == "" {
		r.Header.Set("Depth", "1")
	}
	if r.Method == "PROPFIND" && r.Header.Get("Depth") == "infinity" {
		http.Error(rw, "请使用 Depth: 0 或 1 逐层浏览", 403)
		return
	}
	if r.Method == "COPY" || r.Method == "MOVE" {
		dest, e := url.Parse(r.Header.Get("Destination"))
		if e != nil || dest.Host != "" && dest.Host != r.Host || dest.RawQuery != "" || dest.Fragment != "" || !strings.HasPrefix(dest.Path, "/dav/") {
			http.Error(rw, "Destination 必须在本 WebDAV 服务内", 400)
			return
		}
		if _, e = davPath(strings.TrimPrefix(dest.Path, "/dav")); e != nil {
			http.Error(rw, "Destination 路径无效", 400)
			return
		}
		srcPath := strings.TrimPrefix(r.URL.Path, "/dav")
		dstPath := strings.TrimPrefix(dest.Path, "/dav")
		state.source, _ = davPath(srcPath)
		state.destination, _ = davPath(dstPath)
		if r.Header.Get("Overwrite") == "" {
			r.Header.Set("Overwrite", "T")
		}
		srcParts := strings.Split(strings.Trim(srcPath, "/"), "/")
		dstParts := strings.Split(strings.Trim(dstPath, "/"), "/")
		if srcParts[0] != dstParts[0] {
			http.Error(rw, "暂不支持跨挂载复制或移动", 501)
			return
		}
		if pathsOverlap(state.source, state.destination) {
			http.Error(rw, "源和目标不能相同或互为祖先", 403)
			return
		}
	}
	if r.Method == "PUT" || r.Method == "DELETE" || r.Method == "MOVE" || r.Method == "COPY" || r.Method == "MKCOL" || r.Method == "LOCK" || r.Method == "PROPPATCH" {
		target := strings.TrimPrefix(r.URL.Path, "/dav")
		if r.Method == "COPY" {
			u, _ := url.Parse(r.Header.Get("Destination"))
			target = strings.TrimPrefix(u.Path, "/dav")
		}
		parts := strings.Split(strings.Trim(target, "/"), "/")
		writable := false
		provider := ""
		for _, m := range s.fs.mountSnapshot() {
			if m.Alias == parts[0] {
				writable = m.Writable
				provider = m.Provider
			}
		}
		if !writable {
			http.Error(rw, "此挂载为只读或路径不存在", 403)
			return
		}
		if r.Method == http.MethodPut {
			size, err := davUploadSize(r)
			if err != nil {
				http.Error(rw, err.Error(), http.StatusBadRequest)
				return
			}
			if size > s.fs.maxUpload {
				http.Error(rw, "文件超过配置的上传上限", http.StatusRequestEntityTooLarge)
				return
			}
			state.expectedSize = size
		}
		targets := []string{target}
		switch r.Method {
		case "COPY":
			// Reserve the source against concurrent modification, but COPY
			// does not require a write token for its read-only source.
			targets = []string{state.source, state.destination}
			state.lockRoots = []string{state.destination}
		case "MOVE":
			targets = []string{state.source, state.destination}
			if provider == "wopan" {
				if mid := wopanMoveIntermediate(state.source, state.destination); mid != "" {
					if pathsOverlap(mid, state.destination) || pathsOverlap(mid, state.source) {
						http.Error(rw, "移动的中间名称与源路径或目标路径冲突", http.StatusConflict)
						return
					}
					targets = append(targets, mid)
				}
			}
			state.lockRoots = targets
		case "DELETE":
			state.lockRoots = targets
		}
		release, reserveErr := s.fs.reserve(r.Context(), targets...)
		if reserveErr != nil {
			code := http.StatusLocked
			var statusErr *davStatusError
			if errors.As(reserveErr, &statusErr) {
				code = statusErr.Code
			}
			http.Error(rw, s.safeError(reserveErr), code)
			return
		}
		defer release()
		source := strings.TrimPrefix(r.URL.Path, "/dav")
		s.fs.refreshPath(source)
		if state.destination != "" {
			s.fs.refreshPath(state.destination)
		}
		writeTargets := []string{target}
		if r.Method == "MOVE" {
			writeTargets = append(writeTargets, state.destination)
		}
		for _, name := range writeTargets {
			if err := s.fs.checkNativeWrite(r.Context(), name); err != nil {
				failure := davWriteCheckFailure(r.Context(), name, err)
				http.Error(rw, s.safeError(failure), failure.Code)
				return
			}
		}
		if !s.preconditions(rw, r, source) {
			return
		}
		if r.Method == "PUT" {
			if s.fs.memoryUploadAt(target) {
				if state.expectedSize < 0 {
					http.Error(rw, davLengthRequired, http.StatusLengthRequired)
					return
				}
				for _, m := range s.fs.mountSnapshot() {
					if m.Alias == parts[0] && !streamDriveAvailable(m.drive) {
						http.Error(rw, "此挂载不支持纯内存上传，请明确选择磁盘兼容模式", http.StatusNotImplemented)
						return
					}
				}
			}
			if r.Header.Get("Content-Range") != "" {
				http.Error(rw, "不支持 WebDAV 局部 PUT；请提交完整文件", 501)
				return
			}
		}
	}
	if (downloadsBody || r.Method == http.MethodHead) && davNeedsFreshRead(r) {
		r = r.WithContext(s.fs.freshReadContext(r.Context()))
	}
	if r.Method == "PUT" {
		r.Body = &davBody{ReadCloser: http.MaxBytesReader(rw, r.Body, s.fs.maxUpload), state: state, ctx: logCtx, detail: davUploadDetail(r, state.expectedSize)}
		// A zero-byte upload has no final data block to hold back. Check the
		// terminating chunk before a provider can create an empty object.
		if state.expectedSize == 0 && r.ContentLength < 0 {
			if _, err := io.Copy(io.Discard, r.Body); err != nil {
				http.Error(rw, s.safeError(err), http.StatusBadRequest)
				return
			}
			r.Body = http.NoBody
		}
	} else {
		r.Body = http.MaxBytesReader(rw, r.Body, 1<<20)
	}
	s.handler.ServeHTTP(rw, r)
}
func (s *davService) redact(text string) string {
	if s.manager == nil {
		return text
	}
	return s.manager.app.redactDAV(text)
}
func (s *davService) safeError(e error) string {
	if e == nil {
		return ""
	}
	return s.redact(e.Error())
}

type davResponse struct {
	http.ResponseWriter
	inbound      *davInboundBody
	state        *davRequestState
	status       int
	bytes        int64
	head, failed bool
	redact       func(string) string
}

func (w *davResponse) WriteHeader(code int) {
	if w.status != 0 {
		return
	}
	// net/http otherwise drains a small unread body after ServeHTTP returns,
	// outside our request-slot limit and without a body read deadline.
	if w.inbound != nil && !w.inbound.done {
		w.Header().Set("Connection", "close")
	}
	if w.state.finish != nil {
		finish := w.state.finish
		w.state.finish = nil
		if e := finish(code >= 200 && code < 300 && w.state.err == nil && !w.state.aborted); e != nil {
			var local *davStatusError
			if errors.As(w.state.err, &local) {
				joined := errors.Join(w.state.err, e)
				w.state.err = &davStatusError{Code: local.Code, Message: joined.Error(), Err: joined}
			} else {
				w.state.err = &davUpstreamError{Message: e.Error(), Err: e}
			}
		}
	}
	if w.state.err != nil {
		var local *davStatusError
		var upstream *davUpstreamError
		var max *http.MaxBytesError
		if errors.As(w.state.err, &local) {
			code = local.Code
			w.failed = true
		} else if isDAVWrite(w.state.method) && cloudWriteDenied(w.state.err) {
			code = http.StatusForbidden
			w.failed = true
		} else if errors.As(w.state.err, &upstream) {
			code = 502
			w.failed = true
		} else if errors.As(w.state.err, &max) {
			code = 413
			w.failed = true
		}
	}
	w.status = code
	if w.failed {
		w.Header().Del("Content-Length")
		w.Header().Del("ETag")
		w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	}
	w.ResponseWriter.WriteHeader(code)
	if w.failed && !w.head {
		message := w.state.err.Error()
		if w.redact != nil {
			message = w.redact(message)
		}
		_, _ = io.WriteString(w.ResponseWriter, message+"\n")
	}
}
func (w *davResponse) Write(b []byte) (int, error) {
	if w.status == 0 {
		w.WriteHeader(200)
	}
	if w.failed {
		return len(b), nil
	}
	n, e := w.ResponseWriter.Write(b)
	w.bytes += int64(n)
	return n, e
}

func (g *guiApp) redactDAV(text string) string {
	return g.snapshotDAVRedactor()(text)
}

func (g *guiApp) rememberSecretsLocked(values ...string) {
	if g.extraSecrets == nil {
		g.extraSecrets = map[string]struct{}{}
	}
	for _, value := range values {
		if value != "" {
			g.extraSecrets[value] = struct{}{}
		}
	}
}

func (g *guiApp) snapshotDAVRedactor() func(string) string {
	g.mu.Lock()
	secrets := make([]string, 0, len(g.extraSecrets)+len(g.accounts)*4+1)
	for secret := range g.extraSecrets {
		secrets = append(secrets, secret)
	}
	for _, a := range g.accounts {
		for k, v := range a.credentials {
			if sensitive(k) {
				secrets = append(secrets, valueString(v))
			}
		}
	}
	secrets = append(secrets, g.identity.AppSecret)
	g.mu.Unlock()
	r := &Redactor{}
	r.Add(secrets...)
	return r.Text
}
func (g *guiApp) davAPI(w http.ResponseWriter, r *http.Request) {
	if strings.HasPrefix(r.URL.Path, "/api/webdav/wopan-login/") {
		g.wopanLoginAPI(w, r)
		return
	}
	if g.dav == nil {
		g.fail(w, errors.New("WebDAV 管理器尚未初始化"))
		return
	}
	if r.Method == "GET" && r.URL.Path == "/api/webdav/status" {
		respondJSON(w, 200, g.dav.Status())
		return
	}
	if r.Method != "POST" {
		http.Error(w, "POST required", 405)
		return
	}
	if r.URL.Path == "/api/webdav/review-backup" {
		g.reviewBackupAPI(w, r)
		return
	}
	if r.URL.Path == "/api/webdav/retry" {
		var input struct {
			Account string `json:"account"`
		}
		if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 4096)).Decode(&input); err != nil {
			g.fail(w, err)
			return
		}
		if err := g.dav.retryMount(input.Account); err != nil {
			g.fail(w, err)
			return
		}
		respondJSON(w, 200, g.dav.Status())
		return
	}
	if r.URL.Path == "/api/webdav/stop" {
		g.dav.Stop()
		g.event("WebDAV 已停止")
		respondJSON(w, 200, g.dav.Status())
		return
	}
	if r.URL.Path == "/api/webdav/config/reload" || r.URL.Path == "/api/webdav/config/reset" {
		reset := r.URL.Path == "/api/webdav/config/reset"
		if reset {
			var in struct {
				Confirm bool `json:"confirm"`
			}
			dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1024))
			if dec.Decode(&in) != nil || !in.Confirm {
				http.Error(w, "需明确确认备份并重置配置", 400)
				return
			}
		}
		backup, err := g.dav.recoverConfig(r.Context(), reset)
		if err != nil {
			g.fail(w, err)
			return
		}
		respondJSON(w, 200, map[string]any{"ok": true, "backup": backup, "status": g.dav.Status()})
		return
	}
	if r.URL.Path != "/api/webdav/start" {
		http.NotFound(w, r)
		return
	}
	var in davStartInput
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, 64<<10))
	dec.DisallowUnknownFields()
	if e := dec.Decode(&in); e != nil {
		g.fail(w, errors.New("WebDAV 设置 JSON 无效"))
		return
	}
	if e := ensureEOF(dec); e != nil {
		g.fail(w, e)
		return
	}
	if !g.lockOperation(w, r) {
		return
	}
	defer g.op.Unlock()
	out, e := g.dav.Start(r.Context(), in)
	if e != nil {
		g.fail(w, errors.New(g.redactDAV(e.Error())))
		return
	}
	respondJSON(w, 200, out)
}

// Credentials refreshed by the direct driver stay in this tool's private profile.
type davCredential struct {
	Access   string `json:"access_token"`
	Refresh  string `json:"refresh_token"`
	BaseHash string `json:"base_hash,omitempty"`
	WebToken string `json:"web_token,omitempty"`
}

func (g *guiApp) saveDAVCredential(a guiAccount, access, refresh string) error {
	g.mu.Lock()
	warn := false
	defer func() {
		g.mu.Unlock()
		if warn {
			g.event("凭据保存失败：新令牌仍在内存中使用，原文件已保留，每 30 秒重试保存；退出前请确认告警消失")
		}
	}()
	identity := davIdentity(a)
	if identity == "" {
		return errors.New("账号缺少稳定身份标识，未修改或持久化凭据")
	}
	baseHash := valueString(a.credentials["wopan_server_token_hash"])
	if baseHash == "" {
		baseHash = credentialHash(valueString(a.credentials["token"]))
	}
	for key, current := range g.accounts {
		if davIdentity(current) == identity {
			current = cloneGUIAccount(current)
			current.credentials["token"] = access
			current.credentials["refresh_token"] = refresh
			g.accounts[key] = current
		}
	}
	if g.pendingDAVCredentials == nil {
		g.pendingDAVCredentials = map[string]davCredential{}
	}
	g.pendingDAVCredentials[identity] = davCredential{Access: access, Refresh: refresh, BaseHash: baseHash}
	if err := g.persistDAVCredentialsLocked("", ""); err != nil {
		warn = g.credentialSaveError == ""
		g.credentialSaveError = "新令牌已在内存生效但尚未保存；每 30 秒重试，原凭据文件保留"
		g.scheduleCredentialRetryLocked()
		return &davCredentialSavePendingError{Err: fmt.Errorf("%s：%w", g.credentialSaveError, err)}
	}
	return nil
}
func (g *guiApp) applyDAVCredentials(accounts map[string]guiAccount) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.applyDAVCredentialsLocked(accounts)
}
func (g *guiApp) applyDAVCredentialsLocked(accounts map[string]guiAccount) {
	for k, a := range accounts {
		a.credentials["wopan_server_token"] = valueString(a.credentials["token"])
		a.credentials["wopan_server_refresh_token"] = valueString(a.credentials["refresh_token"])
		a.credentials["wopan_server_token_hash"] = credentialHash(valueString(a.credentials["token"]))
		accounts[k] = a
	}
	all, err := readDAVCredentials(filepath.Join(g.data, "webdav-credentials.bin"))
	if err != nil {
		all = map[string]davCredential{}
	}
	for identity, pending := range g.pendingDAVCredentials {
		c := all[identity]
		c.Access, c.Refresh, c.BaseHash = pending.Access, pending.Refresh, pending.BaseHash
		all[identity] = c
	}
	for k, a := range accounts {
		identity := davIdentity(a)
		if identity == "" {
			continue
		}
		c, ok := all[identity]
		if ok && c.WebToken != "" && valueString(a.credentials["wopan_web_managed"]) != "1" {
			a.credentials["wopan_web_token"] = c.WebToken
			a.WebBound = true
			accounts[k] = a
		}
		if ok && c.Access != "" && (c.BaseHash == "" || c.BaseHash == valueString(a.credentials["wopan_server_token_hash"]) || credentialHash(c.Access) == valueString(a.credentials["wopan_server_token_hash"])) {
			a.credentials["token"] = c.Access
			a.credentials["refresh_token"] = c.Refresh
			accounts[k] = a
		}
	}
}

func credentialHash(value string) string {
	sum := sha256.Sum256([]byte(value))
	return hex.EncodeToString(sum[:])
}

func (g *guiApp) saveDAVWebCredential(a guiAccount, token string) error {
	g.mu.Lock()
	defer g.mu.Unlock()
	identity := davIdentity(a)
	if identity == "" {
		return errors.New("账号缺少稳定身份标识，未保存官网授权")
	}
	if err := g.persistDAVCredentialsLocked(identity, token); err != nil {
		return err
	}
	for key, current := range g.accounts {
		if davIdentity(current) == identity {
			current = cloneGUIAccount(current)
			current.credentials["wopan_web_token"] = token
			current.WebBound = token != ""
			g.accounts[key] = current
		}
	}
	return nil
}

func (d *davManager) prepareMount(ctx context.Context, sel davMountInput, a guiAccount, cfg davSavedConfig, transfers *transferRuntime) (*davMount, davSavedMount, error) {
	g := d.app
	// WebDAV uses operation summaries and does not save GUI result files.
	cl, e := g.accountClient(sel.Account)
	if e != nil {
		return nil, davSavedMount{}, e
	}
	m := &davMount{UploadStorageMode: sel.UploadStorageMode, Alias: sel.Alias, Root: sel.Root, Provider: a.Provider, Writable: sel.Writable, Identity: davIdentity(a), WriteStatus: "只读挂载", health: &routeHealth{}}
	backupKey := m.Identity + ":" + m.Alias
	backupIdentity := m.Identity
	if sel.OpenList == nil || sel.OpenList.Enabled {
		backupIdentity += "\x00" + m.Root
	}
	backupConfig, backupErr := g.openListConfig(backupKey, sel.OpenList, backupIdentity)
	if backupErr != nil {
		return nil, davSavedMount{}, errors.New("读取 OpenList 备用配置失败：" + g.redactDAV(backupErr.Error()))
	}
	mountCtx := scopedDAV(newRunTrace(ctx, g.runLog, "挂载验证", "/"+m.Alias), m, "/"+m.Alias)
	if a.Provider == "quark" {
		drive, err := g.quarkDrive(sel.Account, transfers, cfg.UploadConcurrency, cfg.UploadMode)
		if err != nil {
			return nil, davSavedMount{}, err
		}
		m.drive = drive
		if m.Writable {
			m.WriteStatus = "夸克原生读写；网页上传需磁盘兼容模式，开放平台按实际能力验证"
		}
	} else if a.Provider == "wopan" {
		drive := g.newWopanAccountDrive(cl, a, sel.Root, func(access, refresh string) error { return g.saveDAVCredential(a, access, refresh) })
		drive.uploadConcurrency, drive.uploadPartMiB, drive.uploadBudget = cfg.UploadConcurrency, cfg.UploadPartMiB, transfers.connections
		drive.uploadMode = cfg.UploadMode
		if d.wopanClientSetup != nil {
			d.wopanClientSetup(drive)
		}
		m.drive = drive
		if m.Writable {
			probeCtx, cancel := context.WithTimeout(mountCtx, 35*time.Second)
			e = drive.probe(probeCtx)
			cancel()
			if e != nil {
				if ctx.Err() != nil {
					return nil, davSavedMount{}, ctx.Err()
				}
				m.warnWrite("/"+m.Alias, "", e, cl.redact.Text)
				logDAV(mountCtx, runLogEntry{Operation: "写入通道检查", Source: "联通原生接口", Result: "警告", Error: cl.redact.Text(e.Error()), Detail: "写入检查失败不阻止 WebDAV 启动，继续验证目录读取。"})
				m.WriteStatus = "写入通道未通过验证；读取能力单独检查"
			} else {
				m.WriteStatus = "写入通道已初始化；实际权限由每次云端操作核验"
			}
		}
	} else if valueString(a.credentials["mobile_web_token"]) != "" {
		m.drive = g.mobileAccountDrive(a)
		if m.Root == "root" {
			m.Root = "/"
		}
		m.WriteStatus = "移动官网独立读写"
	} else {
		m.drive = &mobileDAVDrive{originalDAVDrive: originalDAVDrive{client: cl}, onRefresh: func(access, refresh string) error { return g.saveDAVCredential(a, access, refresh) }, budget: transfers.connections, partMiB: cfg.UploadPartMiB}
		if m.Writable {
			m.WriteStatus = "开放接口写入受应用目录及后缀限制；尚需此账号实测"
		}
	}
	// The listener is already serving. Verify this mount before publishing it.
	probeCtx, cancel := context.WithTimeout(mountCtx, 40*time.Second)
	var rootProof *mobileMountRootProof
	var rootErr error
	if a.Provider == "mobile" && m.Root != "/" && m.Root != "root" {
		rootProof, rootErr = prepareMobileSubmount(probeCtx, m, sel.rootProof)
		if rootErr != nil && backupConfig != nil && backupConfig.Verified {
			m.rootProbeErr = rootErr
			m.Writable = false
			m.WriteStatus = "移动子目录尚未核验，仅开放已验证的 OpenList 读取"
			logDAV(mountCtx, runLogEntry{Operation: "挂载验证", Source: "移动云盘", Result: "仅备用读取", Error: cl.redact.Text(rootErr.Error())})
		}
	}
	if rootErr == nil {
		_, e = m.drive.List(probeCtx, m.Root)
	} else {
		e = rootErr
	}
	cancel()
	primaryReadable := e == nil
	if e != nil {
		if backupConfig == nil || !backupConfig.Verified {
			return nil, davSavedMount{}, fmt.Errorf("挂载 %s 的目录验证失败：%s", m.Alias, cl.redact.Text(e.Error()))
		}
	}
	savedMount := davSavedMount{UploadStorageMode: m.UploadStorageMode, Identity: m.Identity, Alias: m.Alias, Root: m.Root, Writable: sel.Writable, MobileRoot: rootProof}
	if backupConfig != nil && backupConfig.Enabled {
		g.mu.Lock()
		g.rememberSecretsLocked(backupConfig.Token, backupConfig.MetaPassword)
		g.mu.Unlock()
		backup, e := newOpenListClient(backupConfig.openListInput)
		if e != nil {
			return nil, davSavedMount{}, e
		}
		backup.budget = transfers.connections
		backupConfig.Address, backupConfig.Root = backup.cfg.Address, backup.cfg.Root
		u, _ := url.Parse(backup.cfg.Address)
		if backup.cfg.Address == "http://"+g.host || u.Host == net.JoinHostPort("127.0.0.1", strconv.Itoa(cfg.Port)) || u.Host == net.JoinHostPort("localhost", strconv.Itoa(cfg.Port)) {
			return nil, davSavedMount{}, errors.New("OpenList 地址不能指向本工具管理界面")
		}
		backupUnavailable := false
		if !backupConfig.Verified {
			if e = verifyOpenList(mountCtx, m.drive, m.Root, backup, g.data); e != nil {
				if !primaryReadable || !cloudWriteDenied(e) {
					return nil, davSavedMount{}, errors.New(g.redactDAV(e.Error()))
				}
				backupUnavailable = true
				m.warnWrite("/"+m.Alias, "", fmt.Errorf("OpenList 映射验证需要云端写入，当前被拒绝；本次使用已核验的内置读取通道，未启用 OpenList 备用：%w", e), g.redactDAV)
			} else {
				backupConfig.Verified = true
			}
		}
		if e = g.saveOpenList(ctx, backupKey, *backupConfig); e != nil {
			return nil, davSavedMount{}, e
		}
		if !backupUnavailable {
			m.drive = &backupDAVDrive{primary: m.drive, backup: backup, root: m.Root}
			checkCtx, cancel := context.WithTimeout(mountCtx, 40*time.Second)
			_, checkErr := m.drive.List(checkCtx, m.Root)
			cancel()
			if checkErr != nil {
				return nil, davSavedMount{}, errors.New(g.redactDAV(checkErr.Error()))
			}
			if rootErr == nil {
				m.WriteStatus += "；OpenList 仅作目录和下载备用，写入使用原生接口"
			}
		} else {
			m.WriteStatus += "；OpenList 映射未核验，本次仅使用内置读取通道"
		}
		savedMount.OpenListEnabled, savedMount.OpenListAddress, savedMount.OpenListRoot = true, backup.cfg.Address, backup.cfg.Root
	} else if backupConfig != nil {
		if e = g.saveOpenList(ctx, backupKey, *backupConfig); e != nil {
			return nil, davSavedMount{}, e
		}
	}
	return m, savedMount, nil
}
