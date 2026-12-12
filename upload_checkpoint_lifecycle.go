package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
)

var errCheckpointRetired = errors.New("上传任务句柄已退役，请刷新任务列表")

// Activity identity, retirement, management writes and terminal deletion all
// share checkpoint.mu. The OS lease is released only after retirement.
func (c *uploadCheckpoint) activate(cancel context.CancelFunc) *activeCheckpoint {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed || c.data.Paused {
		return nil
	}
	c.retireActivityLocked()
	a := &activeCheckpoint{checkpoint: c, cancel: cancel}
	c.activity = a
	activeCheckpoints.Store(c.file, a)
	return a
}

func (c *uploadCheckpoint) ensureUsable() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return errCheckpointRetired
	}
	if c.data.Paused {
		return &davStatusError{Code: 423, Message: "续传任务已暂停，未继续提交目标"}
	}
	return nil
}
func (c *uploadCheckpoint) retireActivityLocked() {
	if c.activity != nil {
		c.activity.retired = true
		activeCheckpoints.CompareAndDelete(c.file, c.activity)
		c.activity = nil
	}
}
func (a *activeCheckpoint) retire() {
	if a == nil {
		return
	}
	c := a.checkpoint
	c.mu.Lock()
	defer c.mu.Unlock()
	a.retired = true
	if c.activity == a {
		c.retireActivityLocked()
	}
}
func (a *activeCheckpoint) pause() error {
	c := a.checkpoint
	c.mu.Lock()
	defer c.mu.Unlock()
	if a.retired || c.closed || c.activity != a {
		return errCheckpointRetired
	}
	c.data.Paused = true
	err := c.saveLocked()
	a.cancel()
	return err
}
func (c *uploadCheckpoint) releaseLease(lease *keyLease) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.closed = true
	c.retireActivityLocked()
	_ = lease.Close()
}

// Called after joining all memory readers, while the task lease is still
// owned. A failed local removal can be retried by the next catalog sweep.
func (c *uploadCheckpoint) discardEmptyCandidate() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed || c.provisional || !c.emptyCandidate() {
		return nil
	}
	c.closed = true
	c.retireActivityLocked()
	return c.removeFilesLocked()
}
func (c *uploadCheckpoint) complete() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.closed = true
	c.retireActivityLocked()
	return c.removeFilesLocked()
}
func (c *uploadCheckpoint) removeFilesLocked() error {
	if err := os.Remove(c.file); err != nil && !os.IsNotExist(err) {
		return err
	}
	return errors.Join(removeCheckpointPages(c.file), c.dropUploadClaim())
}

func removeCheckpointPages(file string) error {
	err := os.Remove(file + ".parts")
	if os.IsNotExist(err) {
		return nil
	}
	return err
}
func (c *uploadCheckpoint) hasProgress() bool {
	return len(c.data.Parts) > 0 || len(c.data.Hashes) > 0 || c.data.Uploaded != nil || c.data.Backup != "" || c.data.Spool != ""
}

// Fingerprints are synced before the first memory part is sent. Without one
// there cannot be an unacknowledged part, but an instant upload may already
// own a cloud object. Unknown envelopes and manually paused tasks stay put.
func (c *uploadCheckpoint) emptyCandidate() bool {
	v := c.data
	if v.Mode != "memory" || v.Hashes == nil || v.Paused || v.Invalid || c.pages != nil || c.hasProgress() ||
		!strings.HasPrefix(v.Stage, "CloudProbe-upload-") || safeFilename(v.Stage) != nil {
		return false
	}
	var session struct{ Kind, CompleteFID string }
	if len(v.Session) > 0 && json.Unmarshal(v.Session, &session) != nil {
		return false
	}
	return (v.Provider == "wopan" || v.Provider == "quark") && (len(v.Session) == 0 || session.Kind == v.Provider && session.CompleteFID == "")
}

func reapEmptyCheckpoints(ctx context.Context, dir, exclude string) {
	files, err := os.ReadDir(dir)
	if err != nil {
		return
	}
	for _, entry := range files {
		if ctx.Err() != nil {
			return
		}
		key, ok := strings.CutSuffix(entry.Name(), ".bin")
		if !ok || !validOwnerID(key) || key == exclude || !entry.Type().IsRegular() {
			continue
		}
		file := filepath.Join(dir, entry.Name())
		if _, active := activeCheckpoints.Load(file); active {
			continue
		}
		c, err := readUploadHeader(file)
		if err != nil || !c.emptyCandidate() {
			continue
		}
		lease, err := acquireKeyLease(ctx, dir, key)
		if err != nil {
			continue
		}
		// A concurrent writer may have advanced or replaced this generation.
		if current, err := readUploadHeader(file); err == nil && current.emptyCandidate() {
			_ = current.removeFilesLocked()
		}
		_ = lease.Close()
	}
}

// Provisional memory candidates do not consume a persisted-task slot. The
// quota is acquired only after the chosen mode is known to be usable.
func (c *uploadCheckpoint) publish(ctx context.Context) error {
	if c == nil {
		return nil
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return errCheckpointRetired
	}
	if !c.provisional {
		return nil
	}
	dir := filepath.Dir(c.file)
	for pass := 0; pass < 2; pass++ {
		catalog, err := lockFileWait(ctx, filepath.Join(dir, "catalog-lease"))
		if err != nil {
			return err
		}
		entries, err := os.ReadDir(dir)
		if err != nil {
			_ = catalog.Close()
			return err
		}
		count := 0
		for _, entry := range entries {
			if strings.HasSuffix(entry.Name(), ".bin") {
				count++
			}
		}
		if count >= 256 {
			_ = catalog.Close()
			if pass == 0 {
				reapEmptyCheckpoints(ctx, dir, c.data.Key)
				continue
			}
			break
		}
		defer catalog.Close()
		c.provisional = false
		if err = c.saveLocked(); err != nil {
			c.provisional = true
			return err
		}
		return nil
	}
	return &davStatusError{Code: 507, Message: "未完成续传任务达到 256 个上限，请先处理或清理旧任务"}
}

// Caller owns the record's OS lease. Refuse ambiguous names, directories and
// links. os.Root confines removal to the controlled spool directory.
func (c *uploadCheckpoint) discard() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return errCheckpointRetired
	}
	if c.hasCloudState() && !c.cloudSettled {
		return errors.New("云端事务尚未核验，保留恢复记录")
	}
	if err := c.cleanupSpool(""); err != nil {
		return err
	}
	c.closed = true
	c.retireActivityLocked()
	return c.removeFilesLocked()
}

// Caller owns the OS lease and exclusive access to this checkpoint (mu if
// published). keep is the current request's body, which must not be deleted.
// This routine never changes the persisted association, even on failure.
func (c *uploadCheckpoint) cleanupSpool(keep string) error {
	return cleanupRegisteredSpool(filepath.Dir(filepath.Dir(c.file)), c.data.Spool, keep)
}

func removeSpoolBody(dir, name, keep string) error {
	if name != "" {
		if !validSpoolName(name) {
			return errors.New("续传记录的暂存文件名无效，保留记录等待核验")
		}
		root, err := os.OpenRoot(dir)
		if err != nil {
			return err
		}
		defer root.Close()
		info, err := root.Lstat(name)
		if err != nil && !os.IsNotExist(err) {
			return err
		}
		if err == nil {
			if !info.Mode().IsRegular() {
				return errors.New("关联暂存路径不是普通文件，保留记录等待核验")
			}
			if name == keep {
				return nil
			}
			if err = root.Remove(name); err != nil && !os.IsNotExist(err) {
				return fmt.Errorf("清理关联正文失败，已保留续传记录：%w", err)
			}
		}
	}
	return nil
}

func validSpoolName(name string) bool {
	return strings.HasPrefix(name, "upload-") && len(name) > len("upload-") && filepath.Base(name) == name && filepath.IsLocal(name) && !strings.ContainsAny(name, "/\\:\x00")
}
