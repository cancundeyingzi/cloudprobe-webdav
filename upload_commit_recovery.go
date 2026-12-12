package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path"
	"path/filepath"
	"strings"
	"time"

	"golang.org/x/net/webdav"
)

// Both replay and unattended recovery may reconcile a published file or
// restore its old name. Only a client that supplied a verified body is allowed
// to continue from the returned staging object and publish it.
func (d *davFile) resumeUploaded(c *uploadCheckpoint, original *davEntry) (davEntry, error) {
	m := d.node.mount
	uploaded := c.namespace.davEntry(c.data.Uploaded)
	entries, err := listWithNativeIdentity(directoryLogContext(d.ctx), m.drive, d.node.parent)
	if err != nil {
		return davEntry{}, err
	}
	name := d.node.entry.Name
	target, err := uniqueNamedEntry(entries, name)
	if err != nil {
		return davEntry{}, err
	}
	if target != nil && target.Size == c.data.Size && c.matchesPublished(m.Provider, *uploaded, *target) {
		if err := d.confirmCommittedObject(*target, c.data.Size); err != nil {
			return davEntry{}, err
		}
		if !sameCheckpointObject(*target, *d.committed) {
			return davEntry{}, errUploadTargetChanged
		}
		if c.data.Backup != "" {
			if uploaded.Name != name {
				if err := c.saveUploaded(d.committed); err != nil {
					return davEntry{}, err
				}
			}
			if err := d.finishUploadBackup(c.data.Backup, original); err != nil {
				return davEntry{}, err
			}
		}
		return *target, nil
	}
	stage, err := uniqueNamedEntry(entries, c.data.Stage)
	if err != nil {
		return davEntry{}, err
	}
	if stage == nil && m.Provider == "wopan" && c.data.Backup != "" && original != nil && !c.data.committedBackup() {
		// The staging file can be lost while the old backup is still intact.
		// Require a second native snapshot before treating the stage as absent.
		if err := davWait(d.ctx, 100*time.Millisecond); err != nil {
			return davEntry{}, err
		}
		fresh, e := d.commitListing()
		if e != nil {
			return davEntry{}, e
		}
		found, e := uniqueNamedEntry(fresh, c.data.Stage)
		if e != nil || found != nil {
			return davEntry{}, errors.Join(errors.New("暂存列表尚未稳定"), e)
		}
		latest, e := uniqueNamedEntry(fresh, name)
		if e != nil || !sameObservedEntry(target, latest) {
			return davEntry{}, errors.Join(errUploadConflict, e)
		}
		first, e := uniqueNamedEntry(entries, c.data.Backup)
		if e != nil {
			return davEntry{}, e
		}
		second, e := uniqueNamedEntry(fresh, c.data.Backup)
		if e != nil || !sameObservedEntry(first, second) {
			return davEntry{}, errors.Join(errUploadConflict, e)
		}
		entries = fresh
	} else if stage == nil || stage.Size != c.data.Size || !sameCheckpointObject(*stage, *uploaded) {
		return davEntry{}, errors.Join(errUploadConflict, errors.New("已上传临时对象已移动或消失，保留续传记录等待核验；未重放上传"))
	}
	if c.data.Backup != "" {
		backup, err := uniqueNamedEntry(entries, c.data.Backup)
		if err != nil {
			return davEntry{}, err
		}
		if original == nil || backup != nil && !c.matchesBackup(m.Provider, *original, *backup) {
			return davEntry{}, errors.Join(errUploadConflict, errors.New("旧备份的身份或版本发生变化，保留备份"))
		}
		if backup != nil {
			if target != nil || d.original != nil {
				return davEntry{}, errors.Join(errUploadConflict, errors.New("目标被占用，保留备份和暂存对象"))
			}
			if err := d.checkUploadTarget(nil); err != nil {
				return davEntry{}, err
			}
			moveErr := m.drive.Move(d.ctx, *backup, "", name)
			target, err = d.restoredTarget(*original, c.data.Backup)
			if err != nil {
				return davEntry{}, errors.Join(moveErr, err)
			}
		}
		if target == nil || !sameRenamedFile(m.Provider, *original, *target) {
			return davEntry{}, errors.Join(errUploadConflict, errors.New("无法确认已恢复的原目标，保留上传记录"))
		}
		if stage == nil {
			return davEntry{}, errRestoredMissingStage
		}
		if err := c.saveRestored(target); err != nil {
			return davEntry{}, err
		}
		original = target
	}
	if err := d.checkUploadTarget(original); err != nil {
		return davEntry{}, err
	}
	d.original = original
	return *stage, nil
}

func (d *davFile) restoredTarget(original davEntry, backupName string) (*davEntry, error) {
	d.fs.invalidate(d.node.mount)
	entries, err := d.commitListing()
	if err != nil {
		return nil, err
	}
	target, err := uniqueNamedEntry(entries, d.node.entry.Name)
	if err != nil {
		return nil, err
	}
	left, err := uniqueNamedEntry(entries, backupName)
	if err != nil || left != nil || target == nil || !sameRenamedFile(d.node.mount.Provider, original, *target) {
		return nil, errors.New("未能确认已恢复的旧目标和备份名称")
	}
	return target, nil
}

func (c *uploadCheckpoint) saveRestored(target *davEntry) error {
	stored, err := c.namespace.nativeEntry(target)
	if err != nil {
		return err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.data.Original, c.data.OriginalVersion = stored, target.ContentVersion
	c.data.Backup, c.data.BackupETag = "", ""
	c.data.BackupDeleteStarted = false
	return c.saveLocked()
}

func (s *davService) watchUploadCommits(ctx context.Context) {
	dir := filepath.Join(s.fs.spool, "resume")
	tick := time.NewTicker(5 * time.Second)
	defer tick.Stop()
	last := map[string]string{}
	for {
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
		}
		next := map[string]string{}
		s.fs.pendingPUT.Range(func(k, v any) bool {
			if ctx.Err() != nil {
				return false
			}
			key := k.(string)
			job, cancel := context.WithTimeout(ctx, 20*time.Second)
			err := s.recoverUpload(job, dir, key)
			cancel()
			if err != nil && ctx.Err() == nil {
				next[key] = err.Error()
				if last[key] != err.Error() && s.manager != nil {
					s.manager.app.event(s.safeError(fmt.Errorf("上传备份待核验 %s：%w", v.(uploadClaim).Target, err)))
				}
			}
			return true
		})
		last = next
	}
}

func (v *uploadCheckpointData) recoverableBackup() bool {
	return v.Provider == "wopan" && !v.Invalid && v.Account != "" && v.Parent != "" &&
		v.Uploaded != nil && v.Original != nil && v.TargetName != "" && v.TargetName != v.Stage &&
		strings.HasPrefix(v.Stage, "CloudProbe-upload-") && safeFilename(v.Stage) == nil &&
		strings.HasPrefix(v.Backup, "CloudProbe-backup-") && safeFilename(v.Backup) == nil && v.Backup != v.TargetName
}

var errRestoredMissingStage = errors.New("暂存对象缺失，原目标已恢复，需重新上传")

func (s *davService) recoverUpload(ctx context.Context, dir, key string) error {
	lease, err := acquireKeyLease(ctx, dir, key)
	if err != nil {
		return err
	}
	defer lease.Close()
	c, err := readUploadCheckpoint(filepath.Join(dir, key+".bin"))
	if os.IsNotExist(err) || err == nil && !c.data.recoverableBackup() {
		s.fs.pendingPUT.Delete(key)
		return nil
	}
	if err != nil {
		return err
	}
	return s.reconcileUploads(ctx, c, false)
}

func (s *davService) reserveCheckpointPaths(ctx context.Context, records ...*uploadCheckpointData) (func(), error) {
	paths := []string{records[0].Target}
	owners := make(recoveringUploadKeys)
	for _, v := range records {
		owners[v.Key] = true
		for _, name := range []string{v.Backup, v.Stage} {
			if name != "" {
				if safeFilename(name) != nil || name == path.Base(v.Target) {
					return nil, errors.New("续传记录中的临时名称无效")
				}
				paths = append(paths, path.Join(path.Dir(v.Target), name))
			}
		}
	}
	ctx = context.WithValue(ctx, recoveringUploadKey{}, owners)
	release, err := s.fs.reserve(ctx, paths...)
	if err != nil {
		return nil, err
	}
	locks := s.fs.locks
	if s.handler != nil {
		locks = s.handler.LockSystem
	}
	unlock, err := lockMaintenancePaths(locks, paths...)
	if err != nil {
		release()
		return nil, err
	}
	return func() { unlock(); release() }, nil
}

// Recovery runs outside the HTTP handler. Respect client locks on every
// visible name a background rename or removal could affect.
func lockMaintenancePaths(locks webdav.LockSystem, paths ...string) (func(), error) {
	if locks == nil {
		return func() {}, nil
	}
	var tokens []string
	unlock := func() {
		for _, t := range tokens {
			_ = locks.Unlock(time.Now(), t)
		}
	}
	for _, name := range paths {
		token, err := locks.Create(time.Now(), webdav.LockDetails{Root: name, Duration: time.Minute, ZeroDepth: true})
		if err != nil {
			unlock()
			return nil, &davStatusError{Code: 423, Message: "目标或备份仍被客户端锁定，保留旧事务"}
		}
		tokens = append(tokens, token)
	}
	return unlock, nil
}
