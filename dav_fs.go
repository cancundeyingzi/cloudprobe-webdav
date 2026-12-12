package main

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"golang.org/x/net/webdav"
)

type davMount struct {
	rootProbeErr      error    // A verified OpenList view can serve reads while the native root is rechecked.
	accountReadDrive  davDrive // Account-wide browsing uses its own directory index for a mobile submount.
	UploadStorageMode string   `json:"upload_storage_mode,omitempty"`
	Alias             string   `json:"alias"`
	Root              string   `json:"root"`
	Provider          string   `json:"provider"`
	Writable          bool     `json:"writable"`
	WriteStatus       string   `json:"write_status"`
	Identity          string   `json:"-"`
	drive             davDrive
	health            *routeHealth
	writeMu           sync.RWMutex
	writeWarning      *davWriteWarning
}
type davFS struct {
	pendingPUT   sync.Map // checkpoint key -> uploadClaim, no credentials or session data
	locks        webdav.LockSystem
	mountMu      sync.RWMutex
	mounts       []*davMount
	spool        string
	spoolBudget  *spoolBudget
	overwrites   *overwriteJournal
	maxUpload    int64
	cacheMu      sync.Mutex
	dirCache     davDirCache
	quotas       map[string]*davQuotaCache
	reservations davReservations
	transfers    *transferRuntime
}
type davNode struct {
	entry   davEntry
	mount   *davMount
	parent  string
	virtual bool
}
type davInfo struct{ entry davEntry }

func (i davInfo) Name() string { return i.entry.Name }
func (i davInfo) Size() int64  { return i.entry.Size }
func (i davInfo) Mode() os.FileMode {
	if i.IsDir() {
		return os.ModeDir | 0755
	}
	return 0644
}
func (i davInfo) ModTime() time.Time {
	if i.entry.Modified.IsZero() {
		return time.Unix(946684800, 0).UTC()
	}
	return i.entry.Modified
}
func (i davInfo) IsDir() bool { return i.entry.Directory }
func (i davInfo) Sys() any    { return nil }
func (i davInfo) ETag(context.Context) (string, error) {
	modified := ""
	if i.entry.ContentVersion == "" {
		modified = i.ModTime().UTC().Format(time.RFC3339Nano)
	}
	h := sha256.Sum256([]byte(strings.Join([]string{i.entry.ID, i.entry.FID, i.entry.ContentVersion, fmt.Sprint(i.Size()), modified}, "\x00")))
	value := fmt.Sprintf(`"%x"`, h[:16])
	if i.entry.ContentVersion == "" && i.entry.FID == "" {
		return "W/" + value, nil
	}
	return value, nil
}

type davRequestKey struct{}
type davRequestState struct {
	lockRoots     []string // Exactly the namespaces this request may replace.
	err           error
	aborted       bool
	bodyBytes     int64
	expectedSize  int64 // PUT file size, independent of HTTP framing. -1 means unknown.
	copySize      int64
	copySource    *davEntry
	method        string
	source        string
	destination   string
	overwrite     *davOverwrite
	finish        func(bool) error
	externalRange bool
}

func davState(ctx context.Context) *davRequestState {
	s, _ := ctx.Value(davRequestKey{}).(*davRequestState)
	return s
}

func (s *davRequestState) uploadFailed() bool {
	return s != nil && (s.aborted || s.err != nil ||
		(s.method == "PUT" && s.expectedSize >= 0 && s.bodyBytes != s.expectedSize))
}

func (s *davRequestState) uploadSize() int64 {
	if s != nil {
		switch s.method {
		case "PUT":
			return s.expectedSize
		case "COPY":
			return s.copySize
		}
	}
	return -1
}

func davCloudError(ctx context.Context, e error) error {
	if e == nil {
		return nil
	}
	v := &davUpstreamError{Message: e.Error(), Err: e}
	if s := davState(ctx); s != nil {
		s.err = v
	}
	return v
}
func davPath(name string) (string, error) {
	if !utf8.ValidString(name) || strings.ContainsAny(name, "\\\x00\r\n") || len(name) > 8192 {
		return "", os.ErrInvalid
	}
	parts := strings.Split(strings.Trim(name, "/"), "/")
	if len(parts) > 100 {
		return "", os.ErrInvalid
	}
	for _, p := range parts {
		if p == "." || p == ".." {
			return "", os.ErrPermission
		}
	}
	return path.Clean("/" + name), nil
}
func (f *davFS) lookup(ctx context.Context, name string) (davNode, error) {
	clean, e := davPath(name)
	if e != nil {
		return davNode{}, e
	}
	if copy := stagedCopy(ctx, clean); copy != nil {
		return copy.lookupStaged(ctx, clean)
	}
	if clean == "/" {
		return davNode{entry: davEntry{Item: Item{ID: "virtual-root", Name: "/", Directory: true}}, virtual: true}, nil
	}
	// Keep only verified path nodes for a conditional request. Retaining entire
	// ancestor listings here would pin large snapshots for the whole download.
	snapshot := f.readSnapshot(ctx)
	if snapshot != nil {
		snapshot.mu.Lock()
		defer snapshot.mu.Unlock()
		if node, ok := snapshot.nodes[clean]; ok {
			return node, nil
		}
	}
	parts := strings.Split(strings.TrimPrefix(clean, "/"), "/")
	var m *davMount
	mounts := f.mountSnapshot()
	if snapshot != nil {
		mounts = snapshot.mounts
	}
	for _, candidate := range mounts {
		if candidate.Alias == parts[0] {
			m = candidate
			break
		}
	}
	if m == nil {
		return davNode{}, os.ErrNotExist
	}
	ctx = overwriteChannelContext(ctx, m)
	var backup *backupDAVDrive
	if cloudChannelFromContext(ctx) == nil {
		backup, _ = m.drive.(*backupDAVDrive)
	}
	n := davNode{entry: davEntry{Item: Item{ID: m.Root, Name: m.Alias, Directory: true}}, mount: m, virtual: true}
	currentPath := "/" + m.Alias
	for _, part := range parts[1:] {
		if !n.entry.Directory {
			return davNode{}, os.ErrNotExist
		}
		nextPath := path.Join(currentPath, part)
		if snapshot != nil {
			if node, ok := snapshot.nodes[nextPath]; ok {
				n, currentPath = node, nextPath
				continue
			}
		}
		listContext := scopedDAV(ctx, m, currentPath)
		if backup != nil {
			listContext = backup.parentContext(listContext, n.entry)
		}
		entries, e := f.listing(listContext, m, n.entry.ID)
		if e != nil {
			return davNode{}, e
		}
		var entry davEntry
		for attempt := 0; ; attempt++ {
			found, e := uniqueNamedEntry(entries, part)
			if e != nil {
				return davNode{}, davCloudError(ctx, e)
			}
			if found == nil {
				return davNode{}, os.ErrNotExist
			}
			entry = *found
			if backup == nil {
				break
			}
			entry, e = backup.bindLocation(ctx, n.entry, entry)
			if e == nil {
				break
			}
			if attempt != 0 || !errors.Is(e, errBackupPathUnavailable) {
				return davNode{}, davCloudError(ctx, e)
			}
			// A detached cache entry can outlive a newer directory publication.
			// Refresh this one directory before selecting a current native ID.
			epoch := f.dirCache.invalidateDirectory(m.Alias, n.entry.ID)
			entries, e = f.queryDirectory(listContext, m, n.entry.ID)
			if e != nil {
				return davNode{}, e
			}
			f.dirCache.put(m, n.entry.ID, entries, epoch)
		}
		n = davNode{entry: entry, mount: m, parent: n.entry.ID}
		currentPath = nextPath
		if snapshot != nil {
			snapshot.nodes[currentPath] = n
		}
	}
	return n, nil
}
func (f *davFS) parent(ctx context.Context, name string) (davNode, string, error) {
	clean, e := davPath(name)
	if e != nil {
		return davNode{}, "", e
	}
	n, e := f.lookup(ctx, path.Dir(clean))
	if e != nil {
		return davNode{}, "", e
	}
	base := path.Base(clean)
	if n.mount == nil || !n.entry.Directory || base == "/" {
		return davNode{}, "", os.ErrPermission
	}
	if e = safeFilename(base); e != nil {
		return davNode{}, "", e
	}
	if !n.mount.Writable {
		return davNode{}, "", os.ErrPermission
	}
	return n, base, nil
}
func (f *davFS) Stat(ctx context.Context, name string) (os.FileInfo, error) {
	n, e := f.lookup(ctx, name)
	if e != nil {
		return nil, e
	}
	return davInfo{n.entry}, nil
}
func (f *davFS) Mkdir(ctx context.Context, name string, perm os.FileMode) error {
	release, e := f.reserve(ctx, name)
	if e != nil {
		return e
	}
	defer release()
	p, base, e := f.parent(ctx, name)
	if e != nil {
		return e
	}
	ctx = scopedDAV(overwriteChannelContext(ctx, p.mount), p.mount, name)
	f.invalidate(p.mount)
	if _, e = f.lookup(ctx, name); e == nil {
		return os.ErrExist
	} else if !os.IsNotExist(e) {
		return e
	}
	clean, _ := davPath(name)
	if overwrite := overwriteCopyAt(ctx, clean); overwrite != nil {
		if overwrite.mount != p.mount || overwrite.record.Target.Parent != p.entry.ID {
			return davLocalError(ctx, http.StatusConflict, "复制目标的父目录已变化")
		}
		return f.stageOverwriteDirectory(ctx, overwrite)
	}
	created, e := p.mount.drive.Mkdir(ctx, p.entry.ID, base)
	f.invalidate(p.mount)
	if e != nil {
		return davCloudError(ctx, e)
	}
	if err := f.verify(ctx, p.mount, p.entry.ID, base, -1, created); err != nil {
		return err
	}
	return recordCopiedChild(ctx, clean, created)
}
func (f *davFS) RemoveAll(ctx context.Context, name string) error {
	release, e := f.reserve(ctx, name)
	if e != nil {
		return e
	}
	defer release()
	n, e := f.lookup(ctx, name)
	if os.IsNotExist(e) {
		return nil
	}
	if e != nil {
		return e
	}
	if n.virtual || !n.mount.Writable {
		return os.ErrPermission
	}
	ctx = scopedDAV(ctx, n.mount, name)
	if s := davState(ctx); s != nil && (s.method == "COPY" || s.method == "MOVE") {
		clean, _ := davPath(name)
		if clean == s.destination {
			if s.overwrite != nil {
				return davLocalError(ctx, http.StatusConflict, "覆盖期间目标已被其他对象占用")
			}
			// COPY opens its source before backing up the destination.
			if err := checkWopanUploadSize(ctx, n.mount.drive, s.uploadSize()); err != nil {
				return err
			}
			return f.backUpOverwrite(ctx, s, n)
		}
		return davLocalError(ctx, http.StatusConflict, "复制期间子路径已被其他对象占用")
	}
	e = n.mount.drive.Remove(ctx, n.entry)
	if e == nil && n.entry.Directory && n.mount.Provider == "wopan" {
		f.waitForDirectoryRemoval(ctx, n)
	}
	f.invalidate(n.mount)
	return davCloudError(ctx, e)
}
func (f *davFS) Rename(ctx context.Context, oldName, newName string) error {
	release, e := f.reserve(ctx, oldName, newName)
	if e != nil {
		return e
	}
	defer release()
	src, e := f.lookup(ctx, oldName)
	if e != nil {
		return e
	}
	dst, base, e := f.parent(ctx, newName)
	if e != nil {
		return e
	}
	if src.virtual || src.mount != dst.mount || !src.mount.Writable {
		return os.ErrPermission
	}
	oldClean, _ := davPath(oldName)
	newClean, _ := davPath(newName)
	if oldClean == newClean {
		return nil
	}
	// A relisted parent can have a different channel ID for the same DAV
	// path. That does not turn a rename into a cross-directory move.
	if path.Dir(oldClean) == path.Dir(newClean) && src.parent != dst.entry.ID {
		return davLocalError(ctx, http.StatusConflict, "改名期间原父目录身份已变化，请刷新后重试")
	}
	if src.entry.Directory && strings.HasPrefix(newClean, oldClean+"/") {
		return os.ErrPermission
	}
	parent := dst.entry.ID
	if parent == src.parent {
		if channels, ok := nativeDAVDrive(src.mount.drive).(*cloudChannelDrive); ok {
			relative, ok := relativeDAVPath(src.mount, path.Dir(oldClean))
			if !ok || !channels.matchesRenameParent(src.mount.Root, relative, src.entry.channelParent) {
				return davLocalError(ctx, http.StatusConflict, "改名条目已不在请求的原父路径，请刷新后重试")
			}
		}
		parent = ""
	}
	state := davState(ctx)
	var overwrite *davOverwrite
	if state != nil && state.overwrite != nil {
		overwrite = state.overwrite
		r := overwrite.record
		if overwrite.mount != src.mount || oldClean != state.source || newClean != state.destination ||
			r.Source.Parent != src.parent || r.Target.Parent != dst.entry.ID || !r.From.matches(&src.entry) {
			return davLocalError(ctx, http.StatusConflict, "MOVE 源目标已变化，保留旧备份")
		}
		if err := overwrite.prepareMove(ctx); err != nil {
			return err
		}
	} else if state != nil && state.method == "MOVE" && src.mount.Provider == "wopan" && wopanMoveIntermediate(oldClean, newClean) != "" {
		overwrite, e = f.startWopanRelocation(ctx, src, dst, oldClean, newClean)
		if e != nil {
			return e
		}
		state.overwrite = overwrite
	}
	m := src.mount
	ctx = scopedDAV(overwriteChannelContext(ctx, m), m, oldName)
	if overwrite != nil && overwrite.record.intermediatePath() != "" {
		e = overwrite.moveAcrossFolders(ctx, src.entry, parent, base)
	} else {
		e = m.drive.Move(ctx, src.entry, parent, base)
	}
	f.invalidate(m)
	if e != nil {
		if overwrite != nil && overwrite.record.intermediatePath() == "" && channelMayRetry(e) {
			if err := overwrite.setPhase(overwriteBackedUp); err != nil {
				e = errors.Join(e, overwrite.error(err))
			}
		} else if overwrite != nil && ctx.Err() == nil {
			check, cancel := context.WithTimeout(ctx, overwrite.record.moveCheckTimeout())
			err := overwrite.confirmMoved(check)
			cancel()
			if err == nil {
				return nil
			}
		}
		if overwrite != nil && overwrite.record.Phase == overwriteMoving && !channelMayRetry(e) && !backupNameRefused(m.Provider, e) {
			e = errors.Join(e, overwrite.markUncertain())
		}
		return davCloudError(ctx, e)
	}
	if e = f.verify(ctx, m, dst.entry.ID, base, -1, src.entry); e != nil {
		if overwrite != nil {
			return errors.Join(e, overwrite.markUncertain())
		}
		return e
	}
	return nil
}
func (f *davFS) verify(ctx context.Context, m *davMount, parent, name string, size int64, expected davEntry) (err error) {
	finish := logPhase(ctx, "提交目录核验", "云盘目录接口", "检查目标名称、大小："+name)
	defer func() { finish(err) }()
	for attempt := 0; attempt < 5; attempt++ {
		f.invalidate(m)
		a, e := f.listing(directoryLogContext(ctx), m, parent)
		if e != nil {
			return e
		}
		it, e := uniqueNamedEntry(a, name)
		if e != nil {
			return davCloudError(ctx, e)
		}
		if it != nil && (size < 0 || it.Size == size) {
			if !sameCloudObject(*it, expected) {
				return davCloudError(ctx, errors.New("目标名称已出现但对象身份不符，未确认操作成功"))
			}
			return nil
		}
		if e = davWait(ctx, 300*time.Millisecond); e != nil {
			return e
		}
	}
	return davCloudError(ctx, errors.New("云盘操作返回后未在目标目录确认到预期条目，未报告成功"))
}
func (f *davFS) OpenFile(ctx context.Context, name string, flag int, perm os.FileMode) (webdav.File, error) {
	ctx = withTransfers(ctx, f.transfers)
	writing := flag&(os.O_WRONLY|os.O_RDWR|os.O_CREATE|os.O_TRUNC|os.O_APPEND) != 0
	if writing {
		if flag&os.O_APPEND != 0 {
			return nil, os.ErrInvalid
		}
		p, base, e := f.parent(ctx, name)
		if e != nil {
			return nil, e
		}
		ctx = overwriteChannelContext(ctx, p.mount)
		clean, _ := davPath(name)
		if overwrite := overwriteCopyAt(ctx, clean); overwrite != nil && (overwrite.mount != p.mount || overwrite.record.Target.Parent != p.entry.ID) {
			return nil, davLocalError(ctx, http.StatusConflict, "复制目标的父目录已变化")
		}
		n, e := f.lookup(ctx, name)
		state := davState(ctx)
		if e == nil && state != nil && state.method == "COPY" {
			return nil, davLocalError(ctx, http.StatusConflict, "复制目标出现其他对象，已停止覆盖")
		}
		if e == nil && n.entry.Directory {
			return nil, os.ErrPermission
		}
		if e != nil && !os.IsNotExist(e) {
			return nil, e
		}
		if flag&os.O_EXCL != 0 && e == nil {
			return nil, os.ErrExist
		}
		if flag&os.O_CREATE == 0 && os.IsNotExist(e) {
			return nil, e
		}
		var old *davEntry
		if e == nil {
			entry := n.entry
			old = &entry
		}
		expected := state.uploadSize()
		if err := checkWopanUploadSize(ctx, p.mount.drive, expected); err != nil {
			return nil, err
		}
		mode := f.uploadStorage(p.mount)
		if f.transfers != nil && (mode == "memory" || mode == "auto") {
			if state != nil && state.method == "PUT" {
				if mode == "auto" && expected < 0 {
					logDAV(ctx, runLogEntry{Operation: "上传缓存选择", Source: "本机", Result: "磁盘兼容", Detail: "内存优先：客户端未声明总长度，使用已选择的磁盘兼容方案"})
				} else {
					file, err := f.openMemoryFile(ctx, name, p, base, old, expected)
					if err == nil {
						return file, nil
					}
					var unavailable *memoryUnavailable
					if !errors.As(err, &unavailable) {
						return nil, davCloudError(ctx, err)
					}
					if mode == "memory" {
						return nil, davLocalError(ctx, http.StatusNotImplemented, unavailable.Error())
					}
					logDAV(ctx, runLogEntry{Operation: "上传缓存选择", Source: "本机", Result: "磁盘兼容", Detail: "内存优先：正文尚未接收，按配置切换磁盘兼容；" + unavailable.Error()})
				}
			}
		}
		if e = os.MkdirAll(f.spool, 0700); e != nil {
			return nil, davSpoolError(ctx, e)
		}
		if expected > f.maxUpload {
			return nil, davLocalError(ctx, http.StatusRequestEntityTooLarge, "文件超过配置的上传上限")
		}
		spoolReservation, e := f.spoolBudget.reserve(expected)
		if e != nil {
			return nil, davSpoolError(ctx, e)
		}
		tmp, owner, e := newOwnedSpool(ctx, f.spool, name)
		if e != nil {
			spoolReservation.release()
			return nil, davSpoolError(ctx, e)
		}
		spoolReservation.bind(owner.data.Name)
		return &davFile{fs: f, ctx: scopedDAV(ctx, p.mount, clean), name: clean, node: davNode{mount: p.mount, parent: p.entry.ID, entry: davEntry{Item: Item{Name: base}, Modified: time.Now()}}, original: old, tmp: tmp, spoolOwner: owner, spoolReservation: spoolReservation, writing: true, spoolStarted: time.Now()}, nil
	}
	n, e := f.lookup(ctx, name)
	if e != nil {
		return nil, e
	}
	clean, _ := davPath(name)
	ctx = scopedDAV(overwriteChannelContext(ctx, n.mount), n.mount, clean)
	var deferCopyBody bool
	if state := davState(ctx); state != nil && state.method == "COPY" && clean == state.source && n.mount != nil {
		if _, dual := nativeDAVDrive(n.mount.drive).(*cloudChannelDrive); dual {
			state.copySource = &n.entry
			deferCopyBody = true
		}
	}
	df := &davFile{fs: f, ctx: ctx, name: clean, node: n}
	if !n.entry.Directory {
		if state := davState(ctx); state != nil && state.method == "COPY" {
			state.copySize = n.entry.Size
			if deferCopyBody {
				// COPY opens this file before it backs up the destination.
				// Route selection for its body waits until the first read.
				return df, nil
			}
		}
		df.remote = newTransferReader(ctx, n.mount, n.entry, f.transfers)
	}
	return df, nil
}

type davFile struct {
	name                    string
	fs                      *davFS
	ctx                     context.Context
	node                    davNode
	tmp                     *os.File
	remote                  transferReadCloser
	writing, closed, failed bool
	readPos                 int
	spoolOwner              *spoolOwner
	spoolReservation        *spoolReservation
	spoolStarted            time.Time
	spoolBytes              int64
	spoolWriteTime          time.Duration
	memory                  *memoryUploadSource
	uploadDone              chan memoryUploadResult
	releaseCheckpoint       func()
	original                *davEntry
	committed               *davEntry
	cleanupPending          bool
}

func (d *davFile) openCopyReader() {
	if d.remote != nil || d.writing || d.node.mount == nil || d.node.entry.Directory {
		return
	}
	if state := davState(d.ctx); state != nil && state.method == "COPY" && d.name == state.source {
		ctx := overwriteChannelContext(d.ctx, d.node.mount)
		d.remote = newTransferReader(ctx, d.node.mount, d.node.entry, d.fs.transfers)
	}
}

func (d *davFile) Read(p []byte) (int, error) {
	if d.closed {
		return 0, os.ErrClosed
	}
	if d.tmp != nil {
		return d.tmp.Read(p)
	}
	d.openCopyReader()
	if d.remote == nil {
		return 0, os.ErrInvalid
	}
	n, e := d.remote.Read(p)
	if e != nil && e != io.EOF {
		return n, davCloudError(d.ctx, e)
	}
	return n, e
}
func (d *davFile) Seek(off int64, whence int) (int64, error) {
	if d.closed {
		return 0, os.ErrClosed
	}
	if d.tmp != nil {
		return d.tmp.Seek(off, whence)
	}
	d.openCopyReader()
	if d.remote == nil {
		return 0, os.ErrInvalid
	}
	return d.remote.Seek(off, whence)
}
func (d *davFile) Write(p []byte) (int, error) {
	if d.closed {
		return 0, os.ErrClosed
	}
	if !d.writing {
		return 0, os.ErrPermission
	}
	if d.memory != nil {
		n, e := d.memory.Write(p)
		if e != nil {
			d.failed = true
			e = davCloudError(d.ctx, e)
		}
		return n, e
	}
	pos, e := d.tmp.Seek(0, io.SeekCurrent)
	if e != nil {
		d.failed = true
		return 0, e
	}
	if int64(len(p)) > d.fs.maxUpload-pos {
		d.failed = true
		return 0, errors.New("上传超过配置的单文件上限")
	}
	if e = d.spoolReservation.ensure(pos + int64(len(p))); e != nil {
		d.failed = true
		return 0, davSpoolError(d.ctx, e)
	}
	started := time.Now()
	n, e := d.tmp.Write(p)
	d.spoolWriteTime += time.Since(started)
	d.spoolBytes += int64(n)
	if n > 0 {
		d.spoolReservation.wrote(pos + int64(n))
	}
	if e != nil {
		d.failed = true
		e = davSpoolError(d.ctx, e)
	}
	return n, e
}
func (d *davFile) Stat() (os.FileInfo, error) {
	if d.closed {
		return nil, os.ErrClosed
	}
	entry := d.node.entry
	if d.memory != nil {
		entry.Size = d.memory.Received()
	}
	if d.tmp != nil {
		fi, e := d.tmp.Stat()
		if e != nil {
			return nil, e
		}
		entry.Size = fi.Size()
	}
	return davInfo{entry}, nil
}
func (d *davFile) Readdir(count int) ([]os.FileInfo, error) {
	if !d.node.entry.Directory {
		return nil, os.ErrInvalid
	}
	var entries []davEntry
	if d.node.mount == nil {
		for _, m := range d.fs.mountSnapshot() {
			entries = append(entries, davEntry{Item: Item{ID: m.Root, Name: m.Alias, Directory: true}})
		}
	} else {
		listContext := scopedDAV(d.ctx, d.node.mount, d.name)
		if backup, ok := d.node.mount.drive.(*backupDAVDrive); ok {
			listContext = backup.parentContext(listContext, d.node.entry)
		}
		a, e := d.fs.listing(listContext, d.node.mount, d.node.entry.ID)
		if e != nil {
			return nil, e
		}
		entries = a
	}
	if count > 0 && d.readPos >= len(entries) {
		return nil, io.EOF
	}
	end := len(entries)
	if count > 0 && d.readPos+count < end {
		end = d.readPos + count
	}
	out := []os.FileInfo{}
	for _, it := range entries[d.readPos:end] {
		if s := davState(d.ctx); s != nil && s.method == "COPY" {
			if !validCopyChildName(it.Name) {
				return nil, davCloudError(d.ctx, errors.New("源目录包含无效子项名称，已停止复制"))
			}
		}
		out = append(out, davInfo{it})
	}
	d.readPos = end
	return out, nil
}
func (d *davFile) Close() (err error) {
	if d.closed {
		return nil
	}
	d.closed = true
	if d.remote != nil {
		d.remote.Close()
	}
	if d.memory != nil {
		return d.closeMemory()
	}
	if d.tmp == nil {
		return nil
	}
	var cp *uploadCheckpoint
	var releaseCheckpoint func()
	committed := false
	defer func() {
		cleanupErr := d.finishSpool()
		if cleanupErr != nil {
			logDAV(d.ctx, runLogEntry{Operation: "本地正文清理", Source: "本机", Result: "待清理", Error: cleanupErr.Error(), Detail: "独立正文清理记录已保留，可在管理界面重试"})
			if err != nil {
				err = errors.Join(err, cleanupErr)
			}
		}
		if committed && cp != nil && !d.cleanupPending {
			if cleanup := cp.complete(); cleanup != nil {
				logDAV(d.ctx, runLogEntry{Operation: "清理续传记录", Source: "本机", Result: "待清理", Error: cleanup.Error()})
			}
		}
		if releaseCheckpoint != nil {
			releaseCheckpoint()
		}
	}()
	logDAV(d.ctx, runLogEntry{Operation: "本地暂存", Source: "本机磁盘", Result: "写入结束", Bytes: d.spoolBytes, DurationMs: time.Since(d.spoolStarted).Milliseconds(), DiskWriteMs: d.spoolWriteTime.Milliseconds(), Detail: "阶段耗时含客户端收包；磁盘实际 Write 累计耗时单独记录"})
	s := davState(d.ctx)
	if d.failed || d.ctx.Err() != nil || s.uploadFailed() {
		return errors.New("上传未完整接收，未提交云端目标；暂存正文交由终结清理")
	}
	if s != nil && s.method == "COPY" && s.copySize >= 0 && fiSize(d.tmp) != s.copySize {
		return davCloudError(d.ctx, errors.New("复制正文长度与源文件不符，未提交云端目标"))
	}
	// A chunked PUT without a size hint is known to be empty only at EOF.
	if err := checkWopanUploadSize(d.ctx, d.node.mount.drive, d.spoolBytes); err != nil {
		return err
	}
	flush := logPhase(d.ctx, "暂存落盘", "本机磁盘", "Sync 暂存文件")
	if e := d.tmp.Sync(); e != nil {
		flush(e)
		return davSpoolError(d.ctx, e)
	}
	flush(nil)
	m := d.node.mount
	release, e := d.fs.reserve(d.ctx, d.name)
	if e != nil {
		return e
	}
	defer release()
	f := d.fs
	if e := d.checkUploadTarget(d.original); e != nil {
		return e
	}
	cp, releaseCheckpoint, e = d.openCheckpoint()
	if e != nil {
		return davCloudError(d.ctx, e)
	}
	created, e := d.uploadWithCheckpoint(cp)
	f.invalidate(m)
	if e != nil {
		return davCloudError(d.ctx, e)
	}
	if d.committed == nil {
		err = d.commitUpload(created, fiSize(d.tmp), d.original)
	}
	if err == nil && d.committed != nil {
		err = recordCopiedChild(d.ctx, d.name, *d.committed)
	}
	committed = err == nil
	return err
}

func fiSize(f *os.File) int64 {
	info, err := f.Stat()
	if err != nil {
		return -1
	}
	return info.Size()
}

func (d *davFile) commitUpload(created davEntry, size int64, old *davEntry) (err error) {
	f, m := d.fs, d.node.mount
	if cp := checkpointFrom(d.ctx); cp != nil {
		if e := cp.ensureUsable(); e != nil {
			return davCloudError(d.ctx, e)
		}
	}
	defer f.invalidate(m) // Failed or uncertain renames also invalidate old names.
	if size < 0 {
		return davCloudError(d.ctx, errors.New("无法读取上传文件长度"))
	}
	old, err = d.verifiedUploadTarget(old)
	if err != nil {
		return err
	}
	var e error
	backupName := ""
	commit := logPhase(d.ctx, "提交上传", "云盘写入接口", "备份旧文件、改名并核验后清理备份")
	defer func() { commit(err) }()
	if old != nil {
		if cp := checkpointFrom(d.ctx); cp != nil {
			defer func() {
				if err != nil || d.cleanupPending {
					f.trackUpload(&cp.data)
				}
			}()
		}
		var release func()
		backupName, release, e = d.backUpUpload(*old)
		if e != nil {
			return e
		}
		defer release()
	}
	overwrite := overwriteCopyAt(d.ctx, d.name)
	if overwrite != nil {
		if err := overwrite.saveCopyResult(d.ctx, created, overwritePublishing); err != nil {
			return err
		}
		// The journaling write may have taken time. Make sure the final
		// name is still absent before publishing the staged file.
		if err := d.checkUploadTarget(nil); err != nil {
			return errors.Join(err, overwrite.setPhase(overwriteBackedUp))
		}
	}
	if e = m.drive.Move(d.ctx, created, "", d.node.entry.Name); e != nil {
		if committed, checkErr := d.reconcileCommit(created, size, old, backupName, e); !committed {
			if overwrite != nil {
				checkErr = errors.Join(checkErr, overwrite.resetRejectedCopy(e))
			}
			return davCloudError(d.ctx, checkErr)
		}
	}
	if e = d.confirmCommittedObject(created, size); e != nil {
		if overwrite != nil {
			return errors.Join(e, overwrite.markUncertain())
		}
		if old != nil {
			return davCloudError(d.ctx, fmt.Errorf("写入确认失败；旧内容保留于 %s：%w", backupName, e))
		}
		return e
	}
	if overwrite != nil {
		if err := overwrite.saveCopyResult(d.ctx, *d.committed, overwriteBackedUp); err != nil {
			return err
		}
	}
	if cp := checkpointFrom(d.ctx); cp != nil {
		if e = cp.saveUploaded(d.committed); e != nil {
			return davCloudError(d.ctx, e)
		}
	}
	if old != nil {
		return d.finishUploadBackup(backupName, old)
	}
	f.invalidate(m)
	return nil
}

func validDAVURL(raw string) error {
	u, e := url.Parse(raw)
	if e != nil || u.Host == "" || u.User != nil || (u.Scheme != "http" && u.Scheme != "https") {
		return errors.New("网盘返回的传输 URL 无效")
	}
	return nil
}

// Each mount can explicitly select a compatible upload cache. Legacy mounts
// inherit the service setting; no body silently changes from memory to disk.
func (f *davFS) uploadStorage(m *davMount) string {
	if m != nil && m.UploadStorageMode != "" {
		return m.UploadStorageMode
	}
	if f.transfers != nil {
		return f.transfers.options.UploadStorageMode
	}
	return "disk"
}
func (f *davFS) memoryUploadAt(name string) bool {
	if f.transfers == nil {
		return false
	}
	clean, err := davPath(name)
	if err != nil {
		return false
	}
	alias := strings.SplitN(strings.TrimPrefix(clean, "/"), "/", 2)[0]
	for _, m := range f.mountSnapshot() {
		if m.Alias == alias {
			return f.uploadStorage(m) == "memory"
		}
	}
	return false
}

func (f *davFS) mountSnapshot() []*davMount {
	f.mountMu.RLock()
	defer f.mountMu.RUnlock()
	return append([]*davMount{}, f.mounts...)
}
