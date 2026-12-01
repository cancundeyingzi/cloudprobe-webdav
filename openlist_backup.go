package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path"
	"strconv"
	"strings"
	"time"
)

type openListInput struct {
	Enabled      bool   `json:"enabled"`
	Address      string `json:"address"`
	Root         string `json:"root"`
	Token        string `json:"token,omitempty"`
	MetaPassword string `json:"meta_password,omitempty"`
	VerifyWrite  bool   `json:"verify_write"`
}
type openListSaved struct {
	openListInput
	Identity         string `json:"identity"`
	Verified         bool   `json:"verified"`
	Revision         uint64 `json:"revision,omitempty"`
	expectedRevision *uint64
}
type openListClient struct {
	cfg    openListInput
	client *http.Client
	budget *fairLimiter
}

// OpenList reports HTTP-like business codes even when the HTTP response is 200.
// Keep that interpretation local to OpenList; other providers have different codes.
type openListResponseError struct {
	HTTP         *apiHTTPError
	BusinessCode int64
	After        time.Duration
}

func (e *openListResponseError) Error() string { return e.HTTP.Error() }
func (e *openListResponseError) Unwrap() error { return e.HTTP }

func nonnegativeInteger(v any) (int64, error) {
	switch x := v.(type) {
	case float64:
		if x >= 0 && x <= 9007199254740991 && float64(int64(x)) == x {
			return int64(x), nil
		}
	case json.Number:
		n, e := strconv.ParseInt(string(x), 10, 64)
		if e == nil && n >= 0 {
			return n, nil
		}
	case string:
		n, e := strconv.ParseInt(x, 10, 64)
		if e == nil && n >= 0 {
			return n, nil
		}
	}
	return 0, errors.New("缺少有效的非负整数字段")
}

func newOpenListClient(cfg openListInput) (*openListClient, error) {
	u, e := url.Parse(cfg.Address)
	if e != nil || u.Host == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" {
		return nil, errors.New("OpenList 地址无效")
	}
	if e = validDownloadURL(cfg.Address); e != nil {
		return nil, errors.New("OpenList 地址需为 HTTPS 或本机 HTTP")
	}
	clean, e := davPath(cfg.Root)
	if e != nil {
		return nil, e
	}
	cfg.Root = clean
	cfg.Address = strings.TrimRight(cfg.Address, "/")
	return &openListClient{cfg: cfg, client: providerMetadataClient(2 * time.Minute)}, nil
}
func (c *openListClient) call(ctx context.Context, method, endpoint string, input any, stream io.Reader, length int64, headers http.Header) (map[string]any, error) {
	if endpoint == "/fs/put" && c.budget != nil {
		release, e := c.budget.acquire(ctx)
		if e != nil {
			return nil, e
		}
		defer release()
	}
	if stream == nil {
		b, e := json.Marshal(input)
		if e != nil {
			return nil, e
		}
		stream = bytes.NewReader(b)
		length = int64(len(b))
	}
	req, e := http.NewRequestWithContext(ctx, method, c.cfg.Address+"/api"+endpoint, stream)
	if e != nil {
		return nil, e
	}
	req.ContentLength = length
	req.Header = headers.Clone()
	if req.Header == nil {
		req.Header = make(http.Header)
	}
	req.Header.Set("Authorization", c.cfg.Token)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("User-Agent", "CloudProbe/"+version)
	resp, e := c.client.Do(req)
	if e != nil {
		return nil, e
	}
	defer resp.Body.Close()
	raw, e := readBounded(resp.Body, 16<<20)
	if e != nil {
		return nil, e
	}
	var result map[string]any
	if e = json.Unmarshal(raw, &result); e != nil {
		if resp.StatusCode >= 200 && resp.StatusCode < 300 {
			return nil, errors.New("OpenList 未返回有效 JSON")
		}
		result = map[string]any{"message": "OpenList 未返回有效 JSON"}
	}
	code := number(result["code"])
	if resp.StatusCode < 200 || resp.StatusCode >= 300 || code != 200 {
		failure := &apiBusinessError{Code: fmt.Sprint(code), Message: valueString(result["message"])}
		return nil, &openListResponseError{HTTP: &apiHTTPError{Code: resp.StatusCode, Err: fmt.Errorf("OpenList HTTP %d / %w", resp.StatusCode, failure)}, BusinessCode: code, After: retryAfterHeader(resp.Header)}
	}
	return object(result["data"]), nil
}
func (c *openListClient) listing(ctx context.Context, rel string) ([]davEntry, error) {
	var entries []davEntry
	seen := map[string]bool{}
	total := int64(-1)
	for page := 1; page <= 10000; page++ {
		data, e := c.call(ctx, "POST", "/fs/list", map[string]any{"path": path.Join(c.cfg.Root, rel), "password": c.cfg.MetaPassword, "page": page, "per_page": 100, "refresh": true}, nil, 0, nil)
		if e != nil {
			return nil, e
		}
		raw, has := data["content"]
		declared, hasTotal := data["total"]
		if !has || !hasTotal {
			return nil, errors.New("OpenList 目录缺少 content/total，不能视为空目录")
		}
		declaredCount, e := nonnegativeInteger(declared)
		if e != nil {
			return nil, errors.New("OpenList total 类型无效")
		}
		if raw == nil && declaredCount == 0 {
			return entries, nil
		}
		items, ok := raw.([]any)
		if !ok {
			return nil, errors.New("OpenList content 类型错误")
		}
		if total < 0 {
			total = declaredCount
		}
		if total != declaredCount {
			return nil, errors.New("OpenList 分页期间总数变化，需重新查询")
		}
		for _, raw := range items {
			x := object(raw)
			name := valueString(x["name"])
			if safeFilename(name) != nil {
				return nil, errors.New("OpenList 返回无效文件名")
			}
			dir, ok := x["is_dir"].(bool)
			if !ok {
				return nil, errors.New("OpenList 条目缺少目录标记")
			}
			size, e := nonnegativeInteger(x["size"])
			if e != nil {
				return nil, errors.New("OpenList 条目缺少有效大小")
			}
			if seen[name] {
				return nil, errors.New("OpenList 分页重复或存在同名条目")
			}
			seen[name] = true
			entry := davEntry{Item: Item{ID: "openlist:" + path.Join(rel, name), Name: name, Directory: dir, Size: size}, Modified: parseDAVTime(valueString(x["modified"]))}
			entries = append(entries, entry)
		}
		if int64(len(entries)) == total {
			return entries, nil
		}
		if len(items) == 0 || len(items) < 100 {
			return nil, errors.New("OpenList 分页未达到声明总数")
		}
	}
	return nil, errors.New("OpenList 分页达到上限")
}
func (c *openListClient) link(ctx context.Context, rel string, size int64) (readTarget, error) {
	x, e := c.call(ctx, "POST", "/fs/get", map[string]any{"path": path.Join(c.cfg.Root, rel), "password": c.cfg.MetaPassword}, nil, 0, nil)
	if e != nil {
		return readTarget{}, e
	}
	if valueString(x["name"]) != path.Base(rel) || number(x["size"]) != size || x["is_dir"] != false {
		return readTarget{}, errors.New("OpenList 返回对象与请求名称、大小、类型不符")
	}
	u := valueString(x["raw_url"])
	if e = validDAVURL(u); e != nil {
		return readTarget{}, e
	}
	return readTarget{URL: u}, nil
}
func (c *openListClient) proxyLink(ctx context.Context, rel string, size int64) (readTarget, error) {
	x, e := c.call(ctx, "POST", "/fs/get", map[string]any{"path": path.Join(c.cfg.Root, rel), "password": c.cfg.MetaPassword}, nil, 0, nil)
	if e != nil {
		return readTarget{}, e
	}
	if valueString(x["name"]) != path.Base(rel) || number(x["size"]) != size || x["is_dir"] != false {
		return readTarget{}, errors.New("OpenList 代理对象元数据不符")
	}
	u, e := url.Parse(c.cfg.Address)
	if e != nil {
		return readTarget{}, e
	}
	u.Path = strings.TrimRight(u.Path, "/") + "/p" + path.Join("/", c.cfg.Root, rel)
	q := u.Query()
	if sign := valueString(x["sign"]); sign != "" {
		q.Set("sign", sign)
	}
	u.RawQuery = q.Encode()
	return readTarget{URL: u.String(), Headers: http.Header{"Authorization": []string{c.cfg.Token}}}, nil
}

type backupDAVDrive struct {
	primary davDrive
	backup  *openListClient
	root    string
	index   backupPathIndex
}

func (b *backupDAVDrive) listBackup(ctx context.Context, parent string, ticket backupListingTicket) ([]davEntry, error) {
	location, e := b.location(ctx, parent)
	if e != nil {
		return nil, e
	}
	started := time.Now()
	items, e := b.backup.listing(ctx, location.relative)
	logList(ctx, "OpenList 服务", "/api/fs/list", started, items, e)
	if e == nil {
		e = b.recordLocations(location, items, true, ticket)
	}
	if e != nil {
		return nil, e
	}
	return items, e
}
func (b *backupDAVDrive) List(ctx context.Context, parent string) ([]davEntry, error) {
	ticket := b.beginListing(parent)
	defer b.finishListing(ticket)
	if strings.HasPrefix(parent, "openlist:") {
		return b.listBackup(ctx, parent, ticket)
	}
	location, _ := b.location(ctx, parent)
	items, e := b.primary.List(ctx, parent)
	if e == nil {
		if err := b.recordLocations(location, items, true, ticket); err != nil {
			return nil, err
		}
		return items, nil
	}
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}
	if state := davState(ctx); state != nil {
		switch state.method {
		case "PUT", "MOVE", "COPY", "DELETE", "MKCOL", "LOCK", "PROPPATCH":
			return nil, fmt.Errorf("写入需要原生目录身份核验，OpenList 备用仅支持读取：%w", e)
		}
	}
	logFallback(ctx, "内置目录接口", "OpenList 服务", e)
	fallback, other := b.listBackup(ctx, parent, ticket)
	if other != nil {
		return nil, fmt.Errorf("内置：%v；OpenList：%w", e, other)
	}
	return fallback, nil
}
func (b *backupDAVDrive) ReadRoutes(ctx context.Context, it davEntry) []readRoute {
	if bound := cloudChannelFromContext(ctx); bound != nil && nativeDAVDrive(b) == bound.drive {
		return routesFor(ctx, b.primary, it)
	}
	location, locationErr := b.readLocation(ctx, it)
	var routes []readRoute
	if !strings.HasPrefix(it.ID, "openlist:") {
		routes = routesFor(ctx, b.primary, it)
	}
	routes = append(routes, readRoute{Name: "OpenList 服务", Resolve: func(c context.Context) (readTarget, error) {
		if locationErr != nil {
			return readTarget{}, locationErr
		}
		if e := location.usable(); e != nil {
			return readTarget{}, e
		}
		return b.backup.link(c, location.relative, it.Size)
	}})
	routes = append(routes, readRoute{Name: "OpenList 代理正文", Resolve: func(c context.Context) (readTarget, error) {
		if locationErr != nil {
			return readTarget{}, locationErr
		}
		if e := location.usable(); e != nil {
			return readTarget{}, e
		}
		return b.backup.proxyLink(c, location.relative, it.Size)
	}})
	return routes
}
func (b *backupDAVDrive) URL(ctx context.Context, it davEntry) (string, error) {
	var last error
	for _, r := range b.ReadRoutes(ctx, it) {
		t, e := r.Resolve(ctx)
		if e == nil {
			return t.URL, nil
		}
		last = e
	}
	return "", last
}

// OpenList path IDs cannot prove object identity after a rename. All mutations
// use the native driver, including after an explicit native rejection.
var errOpenListReadOnly = errors.New("OpenList 备用通道仅支持目录和下载；此写入需要原生接口及稳定对象身份")

func (b *backupDAVDrive) Mkdir(ctx context.Context, parent, name string) (davEntry, error) {
	if strings.HasPrefix(parent, "openlist:") {
		return davEntry{}, &davNotExecuted{errOpenListReadOnly}
	}
	it, err := b.primary.Mkdir(ctx, parent, name)
	if err == nil {
		b.remember(parent, []davEntry{it})
	}
	return it, err
}
func (b *backupDAVDrive) Upload(ctx context.Context, parent, name string, f *os.File) (davEntry, error) {
	if strings.HasPrefix(parent, "openlist:") {
		return davEntry{}, &davNotExecuted{errOpenListReadOnly}
	}
	it, err := b.primary.Upload(ctx, parent, name, f)
	if err == nil {
		b.remember(parent, []davEntry{it})
	}
	return it, err
}
func (b *backupDAVDrive) Remove(ctx context.Context, it davEntry) error {
	return b.remove(ctx, it, false)
}
func (b *backupDAVDrive) RemoveExact(ctx context.Context, it davEntry) error {
	return b.remove(ctx, it, true)
}
func (b *backupDAVDrive) remove(ctx context.Context, it davEntry, exact bool) error {
	if strings.HasPrefix(it.ID, "openlist:") {
		return &davNotExecuted{errOpenListReadOnly}
	}
	var err error
	if exact {
		err = removeWithNativeIdentity(ctx, b.primary, it)
	} else {
		err = b.primary.Remove(ctx, it)
	}
	if err == nil || !confirmedMutationRejection(err) {
		b.forget(it)
	}
	return err
}
func (b *backupDAVDrive) Move(ctx context.Context, it davEntry, parent, name string) error {
	if strings.HasPrefix(it.ID, "openlist:") || strings.HasPrefix(parent, "openlist:") {
		return &davNotExecuted{errOpenListReadOnly}
	}
	err := b.primary.Move(ctx, it, parent, name)
	if err == nil || !confirmedMutationRejection(err) {
		b.forget(it)
	}
	return err
}

func (g *guiApp) openListConfig(key string, in *openListInput, identity string) (*openListSaved, error) {
	file := g.data + string(os.PathSeparator) + "openlist-config.bin"
	all := map[string]openListSaved{}
	if raw, e := os.ReadFile(file); e == nil {
		plain, e := unprotectLocal(raw)
		if e != nil {
			return nil, e
		}
		if e = json.Unmarshal(plain, &all); e != nil {
			return nil, e
		}
		if all == nil {
			return nil, errors.New("OpenList 凭据存储格式损坏，保留原文件")
		}
	} else if !errors.Is(e, os.ErrNotExist) {
		return nil, fmt.Errorf("读取 OpenList 凭据失败，保留原文件：%w", e)
	}
	previous := all[key]
	revision := previous.Revision
	previous.expectedRevision = &revision
	if in == nil {
		if !previous.Enabled {
			return nil, nil
		}
		if previous.Identity != identity {
			previous.Verified = false
			previous.Identity = identity
		}
		return &previous, nil
	}
	if !in.Enabled {
		return &openListSaved{Identity: identity, Revision: revision, expectedRevision: &revision}, nil
	}
	copy := *in
	if copy.Token == "" && copy.Address == previous.Address {
		copy.Token = previous.Token
		copy.MetaPassword = previous.MetaPassword
	}
	verified := previous.Verified && previous.Identity == identity && previous.Address == copy.Address && previous.Root == copy.Root && previous.Token == copy.Token && previous.MetaPassword == copy.MetaPassword
	return &openListSaved{openListInput: copy, Identity: identity, Verified: verified, Revision: revision, expectedRevision: &revision}, nil
}

const openListLockTimeout = 15 * time.Second

type openListRevisionConflict struct {
	expected, current uint64
}

func (e *openListRevisionConflict) Error() string {
	return fmt.Sprintf("此 OpenList 挂载配置已被另一实例修改（原版本 %d，当前版本 %d）。请停止 WebDAV，刷新并重新提交设置。", e.expected, e.current)
}

func lockOpenListConfig(ctx context.Context, path string) (*os.File, error) {
	ctx, cancel := context.WithTimeout(ctx, openListLockTimeout)
	defer cancel()
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		file, err := tryLockFile(path)
		if !fileLockBusy(err) {
			return file, err
		}
		if err := davWait(ctx, lockRetryDelay); err != nil {
			return nil, err
		}
	}
}

func (g *guiApp) saveOpenList(ctx context.Context, key string, cfg openListSaved) error {
	file := g.data + string(os.PathSeparator) + "openlist-config.bin"
	if err := os.MkdirAll(g.data, 0700); err != nil {
		return err
	}
	lease, err := lockOpenListConfig(ctx, file+".lock")
	if err != nil {
		return fmt.Errorf("获取 OpenList 配置锁失败：%w", err)
	}
	defer lease.Close()
	all := map[string]openListSaved{}
	if raw, e := os.ReadFile(file); e == nil {
		plain, e := unprotectLocal(raw)
		if e != nil {
			return e
		}
		if e = json.Unmarshal(plain, &all); e != nil {
			return e
		}
		if all == nil {
			return errors.New("OpenList 凭据存储格式损坏，保留原文件")
		}
	} else if !errors.Is(e, os.ErrNotExist) {
		return fmt.Errorf("读取 OpenList 凭据失败，保留原文件：%w", e)
	}
	if cfg.expectedRevision != nil && all[key].Revision != *cfg.expectedRevision {
		return &openListRevisionConflict{expected: *cfg.expectedRevision, current: all[key].Revision}
	}
	cfg.Revision = all[key].Revision + 1
	all[key] = cfg
	plain, e := json.Marshal(all)
	if e != nil {
		return e
	}
	protected, e := protectLocal(plain)
	if e != nil {
		return e
	}
	return writePrivateBytes(file, protected)
}
func verifyOpenList(ctx context.Context, primary davDrive, root string, backup *openListClient, profile string) (err error) {
	if !backup.cfg.VerifyWrite {
		return errors.New("首次启用 OpenList 需勾选允许创建并清理专用验证文件，以确认同一云盘目录")
	}
	f, e := os.CreateTemp(profile, "openlist-proof-*")
	if e != nil {
		return e
	}
	defer os.Remove(f.Name())
	defer f.Close()
	content := []byte("CloudProbe mapping proof " + randomKey())
	if _, e = f.Write(content); e != nil {
		return e
	}
	name := "CloudProbe-verify-" + randomKey()[:12] + ".txt"
	entry, e := primary.Upload(ctx, root, name, f)
	if e != nil {
		return fmt.Errorf("创建映射验证文件失败：%w", e)
	}
	defer func() {
		cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 20*time.Second)
		defer cancel()
		if cleanupErr := primary.Remove(cleanup, entry); cleanupErr != nil {
			logDAV(ctx, runLogEntry{Operation: "OpenList 验证清理", Source: "云盘接口", Result: "失败", Error: cleanupErr.Error(), Detail: name})
			if err == nil {
				err = fmt.Errorf("验证成功但清理专用文件失败 %s：%w", name, cleanupErr)
			}
		}
	}()
	items, e := backup.listing(ctx, "")
	if e != nil {
		return e
	}
	found := false
	for _, it := range items {
		if it.Name == name && it.Size == int64(len(content)) && !it.Directory {
			found = true
		}
	}
	if !found {
		return errors.New("OpenList 挂载中没有找到唯一验证文件，未启用备用")
	}
	target, e := backup.link(ctx, name, int64(len(content)))
	if e != nil {
		return e
	}
	req, e := http.NewRequestWithContext(ctx, "GET", target.URL, nil)
	if e != nil {
		return e
	}
	client := &http.Client{Timeout: 20 * time.Second, CheckRedirect: func(r *http.Request, via []*http.Request) error {
		if len(via) > 5 {
			return errors.New("验证下载重定向过多")
		}
		return validDAVURL(r.URL.String())
	}}
	resp, e := client.Do(req)
	if e != nil {
		return e
	}
	defer resp.Body.Close()
	raw, e := readBounded(resp.Body, int64(len(content))+1)
	if e != nil {
		return e
	}
	if resp.StatusCode != 200 || !bytes.Equal(raw, content) {
		return errors.New("OpenList 验证文件正文不一致，未启用备用")
	}
	sum := sha256.Sum256(content)
	logDAV(ctx, runLogEntry{Operation: "OpenList 映射验证", Source: "OpenList 服务", Result: "成功", Detail: "已通过唯一临时文件和正文核验，验证摘要 " + hex.EncodeToString(sum[:8])})
	return nil
}
