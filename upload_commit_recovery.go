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
	if stage == nil || stage.Size != c.data.Size || !sameCheckpointObject(*stage, *uploaded) {
		return davEntry{}, errors.New("已上传临时对象已移动或消失，保留续传记录等待核验；未重放上传")
	}
	if c.data.Backup != "" {
		backup, err := uniqueNamedEntry(entries, c.data.Backup)
		if err != nil {
			return davEntry{}, err
		}
		if original == nil || backup != nil && !c.matchesBackup(m.Provider, *original, *backup) {
			return davEntry{}, errors.New("旧备份的身份或版本发生变化，保留备份")
		}
		if backup != nil {
			if target != nil || d.original != nil {
				return davEntry{}, errors.New("目标被占用，保留备份和暂存对象")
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
			return davEntry{}, errors.New("无法确认已恢复的原目标，保留上传记录")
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
	return c.saveLocked()
}

// Claims span upload sizes. A successful PUT awaiting cleanup must not be
// mistaken for the next file's unfinished upload, even with the same size.
type uploadClaim struct {
	account, root, relative, backup, stage string
}

func (f *davFS) trackUpload(v *uploadCheckpointData) {
	if !v.recoverableBackup() {
		return
	}
	_, tail, ok := strings.Cut(strings.TrimPrefix(v.Target, "/"), "/")
	if !ok || path.Clean("/"+tail) != "/"+tail || path.Base(tail) != v.TargetName {
		return
	}
	dir := path.Dir("/" + tail)
	f.pendingPUT.Store(v.Key, uploadClaim{v.Account, v.MountRoot, "/" + tail, path.Join(dir, v.Backup), path.Join(dir, v.Stage)})
}

func (f *davFS) loadPendingUploads() {
	dir := filepath.Join(f.spool, "resume")
	files, _ := os.ReadDir(dir)
	for _, file := range files {
		key, ok := strings.CutSuffix(file.Name(), ".bin")
		if !ok || !file.Type().IsRegular() || !validOwnerID(key) {
			continue
		}
		if c, err := readUploadCheckpoint(filepath.Join(dir, file.Name())); err == nil {
			f.trackUpload(&c.data)
		}
	}
}

type recoveringUploadKey struct{}

func (f *davFS) checkPendingUploads(ctx context.Context, mounts []*davMount, targets []string) error {
	owner, _ := ctx.Value(recoveringUploadKey{}).(string)
	var conflict bool
	f.pendingPUT.Range(func(key, value any) bool {
		if owner == key.(string) {
			return true
		}
		p := value.(uploadClaim)
		for _, m := range mounts {
			if m.Provider != "wopan" || m.Identity != p.account {
				continue
			}
			for _, name := range targets {
				rel, ok := relativeDAVPath(m, path.Clean(name))
				// Changing roots can project the same file onto a different
				// relative path. Do not assume those paths are disjoint.
				if ok && (p.root != "" && m.Root != p.root || pathsOverlap(rel, p.relative) || pathsOverlap(rel, p.backup) || pathsOverlap(rel, p.stage)) {
					conflict = true
					return false
				}
			}
		}
		return true
	})
	if conflict {
		return davLocalError(ctx, 423, "上次上传的备份仍在核验，请稍后重试")
	}
	return nil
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
					s.manager.app.event(s.safeError(fmt.Errorf("上传备份待核验 %s：%w", v.(uploadClaim).relative, err)))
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

func (s *davService) recoverUpload(ctx context.Context, dir, key string) (result error) {
	lease, err := acquireKeyLease(ctx, dir, key)
	if err != nil {
		return err
	}
	defer lease.Close()
	// Drop the claim before releasing the task lease. An immediate new PUT
	// may acquire the same key and publish its own recovery record.
	defer func() {
		if result == nil {
			s.fs.pendingPUT.Delete(key)
		}
	}()
	c, err := readUploadCheckpoint(filepath.Join(dir, key+".bin"))
	if os.IsNotExist(err) {
		return nil
	}
	if err != nil || !c.data.recoverableBackup() {
		return err
	}
	if c.data.Paused {
		return errors.New("已暂停，保留原备份和路径保护")
	}
	if c.data.MountRoot != "" {
		_, tail, ok := strings.Cut(strings.TrimPrefix(c.data.Target, "/"), "/")
		if !ok {
			return os.ErrInvalid
		}
		var mounted bool
		for _, m := range s.fs.mountSnapshot() {
			if m.Provider == "wopan" && m.Identity == c.data.Account && m.Root == c.data.MountRoot && m.Writable {
				c.data.Target = "/" + m.Alias + "/" + tail
				mounted = true
				break
			}
		}
		if !mounted {
			return errors.New("等待原账号和根目录挂载")
		}
	}
	ctx = context.WithValue(ctx, recoveringUploadKey{}, key)
	ctx = context.WithValue(ctx, davRequestKey{}, &davRequestState{method: "PUT 恢复"})
	ctx = context.WithValue(ctx, uploadCheckpointKey{}, c)
	if s.manager != nil {
		ctx = newRunTrace(ctx, s.manager.app.runLog, "PUT 恢复", c.data.Target)
	}
	release, err := s.reserveCheckpointPaths(ctx, &c.data)
	if err != nil {
		return err
	}
	defer release()
	s.fs.refreshPath(c.data.Target)
	p, name, err := s.fs.parent(ctx, c.data.Target)
	if err != nil {
		return err
	}
	m := p.mount
	if m == nil || !m.Writable || m.Provider != c.data.Provider || m.Identity != c.data.Account || p.entry.ID != c.data.Parent || name != c.data.TargetName || c.data.Channel != "" {
		return errors.New("等待原账号和父目录挂载")
	}
	defer s.fs.invalidate(m)
	d := &davFile{fs: s.fs, ctx: scopedDAV(ctx, m, c.data.Target), name: c.data.Target, node: davNode{mount: m, parent: p.entry.ID, entry: davEntry{Item: Item{Name: name}}}}
	if _, err = d.resumeUploaded(c, c.data.Original); err != nil {
		return err
	}
	if d.cleanupPending {
		return errors.New("已提交，旧备份待清理")
	}
	if d.committed == nil {
		return nil
	}
	if err := c.cleanupSpool(""); err != nil {
		return err
	}
	return c.complete()
}

func (s *davService) reserveCheckpointPaths(ctx context.Context, v *uploadCheckpointData) (func(), error) {
	paths := []string{v.Target}
	for _, name := range []string{v.Backup, v.Stage} {
		if name != "" {
			if safeFilename(name) != nil || name == path.Base(v.Target) {
				return nil, errors.New("续传记录中的临时名称无效")
			}
			paths = append(paths, path.Join(path.Dir(v.Target), name))
		}
	}
	ctx = context.WithValue(ctx, recoveringUploadKey{}, v.Key)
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
