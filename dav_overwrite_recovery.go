package main

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"path"
	"slices"
	"strings"
	"time"
)

var (
	errOverwriteListing        = errors.New("原生目录读取失败")
	errOverwriteCleanupPending = errors.New("已提交目标，旧备份清理结果待核验")
)

func overwriteParent(ctx context.Context, m *davMount, loc overwriteLocation) (string, error) {
	id := m.Root
	parent := strings.Trim(path.Dir(loc.Path), "/")
	if parent == "" {
		return id, nil
	}
	for _, component := range strings.Split(parent, "/") {
		entries, err := listWithNativeIdentity(directoryLogContext(ctx), m.drive, id)
		if err != nil {
			return "", fmt.Errorf("%w：%w", errOverwriteListing, err)
		}
		dir, err := uniqueNamedEntry(entries, component)
		if err != nil {
			return "", err
		}
		if dir == nil || !dir.Directory || !nativeOverwriteID(dir.ID) {
			return "", errors.New("原父目录路径无法核验")
		}
		id = dir.ID
	}
	return id, nil
}

func (o *davOverwrite) targetSnapshot(ctx context.Context) (overwriteSnapshot, error) {
	ctx = o.channelContext(ctx)
	target := o.record.Target
	parent, err := overwriteParent(ctx, o.mount, target)
	if err != nil || parent != target.Parent {
		return overwriteSnapshot{}, errors.Join(errors.New("目标父目录已变化或无法核验"), err)
	}
	return o.snapshot(ctx)
}

func (o *davOverwrite) prepareMove(ctx context.Context) error {
	ctx = o.channelContext(ctx)
	r := o.record
	if r.From.Directory {
		// Capture the source after backing up the destination. Children can
		// change while that backup is being checked without updating the root.
		initial, err := o.moveSourceEntry(ctx)
		if err != nil || !r.From.matches(initial) {
			return davLocalError(ctx, http.StatusConflict, "派发前无法核验 MOVE 源目录")
		}
		r.SourceTree, err = overwriteTreeVersion(ctx, o.mount.drive, r.From.ID)
		if err != nil {
			return davCloudError(ctx, o.error(fmt.Errorf("核对 MOVE 源目录失败：%w", err)))
		}
		current, err := o.moveSourceEntry(ctx)
		if err != nil || !r.From.matches(current) {
			return davLocalError(ctx, http.StatusConflict, "核验期间 MOVE 源目录发生变化")
		}
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := o.checkIntermediateFree(ctx); err != nil {
		return err
	}
	r.Phase = overwriteMoving
	snapshot, err := o.targetSnapshot(ctx)
	if err != nil || snapshot.target != nil || !r.backupReady(snapshot.backup) {
		return errors.Join(davLocalError(ctx, http.StatusConflict, "MOVE 目标或备份在提交前已变化"), err)
	}
	if !r.From.Directory {
		current, err := o.moveSourceEntry(ctx)
		if err != nil || !r.From.matches(current) {
			return errors.Join(davLocalError(ctx, http.StatusConflict, "MOVE 源文件在提交前已变化或无法核验"), err)
		}
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := o.journal.save(r, r.NewMove); err != nil {
		return davSpoolError(ctx, o.error(err))
	}
	o.record = r
	return nil
}

func (o *davOverwrite) reconcile(ctx context.Context, success bool) error {
	ctx = o.channelContext(ctx)
	r := o.record
	s, err := o.targetSnapshot(ctx)
	if err != nil {
		return err
	}
	switch {
	case r.Phase == overwriteCommitted:
		return o.cleanBackup(ctx, s)
	case !success && s.target == nil && r.unfinishedDispatch():
		return o.rollbackDispatch(ctx, s)
	case r.Phase == overwriteMoving:
		s, err = o.verifyMoved(ctx, s)
		if err != nil {
			return err
		}
	case success:
		if r.Method != "COPY" || !r.ownsCopyTarget(s.target) {
			return errors.New("COPY 完成后的目标身份无法确认")
		}
	default:
		if r.Phase == overwriteReturning {
			return errors.New("恢复期间目标已被占用，保留备份和源对象")
		}
		return o.restoreBackup(ctx, s)
	}
	if err := o.recordCommit(s); err != nil {
		return err
	}
	return o.cleanBackup(ctx, s)
}

func (o *davOverwrite) recordCommit(s overwriteSnapshot) error {
	if !o.record.NewMove && !o.originalAt(s.backup) {
		return errors.New("覆盖提交前无法核验旧目标备份")
	}
	r := o.record
	r.Phase, r.Result = overwriteCommitted, overwriteIdentity(*s.target)
	if !r.NewMove {
		r.BackupDelete = backupDeletePending
	}
	return o.save(r)
}

func (r overwriteRecord) backupCheckTimeout() time.Duration {
	if r.Original.Directory {
		return overwriteTreeTimeout + overwriteCheckTimeout
	}
	return overwriteCheckTimeout
}

func (r overwriteRecord) moveCheckTimeout() time.Duration {
	if r.SourceTree != "" {
		return overwriteTreeTimeout + overwriteCheckTimeout
	}
	return overwriteCheckTimeout
}

func (r overwriteRecord) reconcileTimeout() time.Duration {
	timeout := overwriteCheckTimeout
	if r.publishedTree() != "" {
		// Verify the published tree before and after removing the backup.
		timeout += 2 * overwriteTreeTimeout
		if r.Phase == overwriteMoving {
			timeout += overwriteTreeTimeout // also confirm the MOVE itself
		}
	}
	if r.Original.Directory {
		// The backup is checked again when cleanup leaves it visible.
		timeout += 2 * overwriteTreeTimeout
		if r.publishedTree() != "" || r.intermediatePath() != "" {
			timeout += overwriteTreeTimeout // bracket a tree scan or source rollback
		}
	}
	return timeout
}

func (o *davOverwrite) confirmMoved(ctx context.Context) error {
	ctx = o.channelContext(ctx)
	s, err := o.targetSnapshot(ctx)
	if err != nil {
		return err
	}
	s, err = o.verifyMoved(ctx, s)
	if err != nil {
		return err
	}
	// The final acknowledgement may have been lost. Save the confirmed
	// result now so the response handler can go straight to backup cleanup.
	return o.recordCommit(s)
}

func (o *davOverwrite) verifyMoved(ctx context.Context, s overwriteSnapshot) (overwriteSnapshot, error) {
	r := o.record
	if !r.NewMove && !o.originalAt(s.backup) {
		return overwriteSnapshot{}, errors.New("MOVE 的旧目标备份无法核验")
	}
	if r.SourceTree != "" {
		if !r.From.identifies(s.target) {
			return overwriteSnapshot{}, errors.New("无法确认 MOVE 的目标目录身份")
		}
		current, err := o.verifyDirectorySnapshot(ctx, s, s.target, r.SourceTree)
		if err != nil {
			return overwriteSnapshot{}, fmt.Errorf("无法确认 MOVE 的目标子树：%w", err)
		}
		s = current
	} else if !r.From.matchesRename(r.Mount.Provider, s.target) {
		// Legacy directories without a source tree still need an exact ETag.
		return overwriteSnapshot{}, errors.New("MOVE 尚未确认结果，保留源对象、目标和备份")
	}
	source, mid, err := o.sourceEntries(ctx)
	if err != nil {
		return overwriteSnapshot{}, err
	}
	if source != nil || mid != nil {
		return overwriteSnapshot{}, errors.New("MOVE 原路径或中间路径仍被占用，保留备份")
	}
	return s, nil
}

func (o *davOverwrite) moveSourceEntry(ctx context.Context) (*davEntry, error) {
	entry, _, err := o.sourceEntries(ctx)
	return entry, err
}

func (r overwriteRecord) publishedTree() string {
	if r.Method == "MOVE" {
		return r.SourceTree
	}
	return r.ResultTree
}

// Repeated absence is evidence only for a dispatched deletion or an old
// receipt without a marker. A known refusal never consumes the receipt.
func (o *davOverwrite) recheckMissingBackup(ctx context.Context, s overwriteSnapshot, retries int) (overwriteSnapshot, error) {
	for attempt := 1; attempt <= retries && s.backup == nil; attempt++ {
		if err := davWait(ctx, time.Duration(attempt)*100*time.Millisecond); err != nil {
			return overwriteSnapshot{}, err
		}
		current, err := o.targetSnapshot(ctx)
		if err != nil || !o.record.Result.matches(current.target) {
			return overwriteSnapshot{}, errors.Join(errors.New("清理时目标身份或版本无法核验"), err)
		}
		s = current
	}
	if s.backup == nil && o.record.BackupDelete == backupDeletePending {
		return overwriteSnapshot{}, errors.New("尚未执行删除却未找到原备份，请核对目标和备份")
	}
	return s, nil
}

func (o *davOverwrite) setBackupDelete(state string) error {
	r := o.record
	if r.BackupDelete == state {
		return nil
	}
	r.BackupDelete = state
	return o.save(r)
}

func (o *davOverwrite) cleanBackup(ctx context.Context, s overwriteSnapshot) error {
	r := o.record
	if !r.Result.matches(s.target) {
		return errors.New("已提交目标的身份或版本已变化，保留备份")
	}
	if r.NewMove {
		return o.journal.remove(r.ID)
	}
	s, err := o.recheckMissingBackup(ctx, s, 2)
	if err != nil {
		return err
	}
	if s.backup == nil {
		return o.finishBackupRemoval(ctx, s, nil, nil)
	}
	if r.Result.Directory && r.publishedTree() == "" {
		return errors.New("旧记录缺少新目标子树证据，请人工核对并保留备份")
	}
	s, err = o.verifyOriginal(ctx, s, s.backup)
	if err != nil {
		return fmt.Errorf("备份身份或内容无法核验，保留备份：%w", err)
	}
	if err := o.saveVerifiedBackup(s, r.Phase); err != nil {
		return err
	}
	current, err := o.targetSnapshot(ctx)
	if err != nil || !sameObservedEntry(s.backup, current.backup) || !r.Result.matches(current.target) {
		return errors.Join(errors.New("清理前目标或备份已变化，保留备份"), err)
	}
	if r.Result.Directory {
		current, err = o.verifyDirectorySnapshot(ctx, current, current.target, r.publishedTree())
		if err != nil {
			return fmt.Errorf("清理前新目标子树核验失败，保留备份：%w", err)
		}
		// A target scan may take a long time. An external edit to a backup
		// child need not change the backup root's ID or ETag. Check the tree
		// again, minimizing the window before the non-conditional cloud delete.
		if r.Original.Directory {
			current, err = o.verifyOriginal(ctx, current, current.backup)
			if err != nil {
				return fmt.Errorf("核验新目标期间旧备份子树发生变化，保留备份：%w", err)
			}
		}
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := o.setBackupDelete(backupDeleteIntent); err != nil {
		return err
	}
	ready, err := o.targetSnapshot(ctx)
	if err != nil || !current.sameAs(ready) || ctx.Err() != nil {
		return errors.Join(errors.New("派发删除前目标或备份无法核验"), err, ctx.Err(), o.setBackupDelete(backupDeletePending))
	}
	removeErr := removeWithNativeIdentity(ctx, o.mount.drive, *ready.backup)
	if channelMayRetry(removeErr) {
		if err := o.setBackupDelete(backupDeletePending); err != nil {
			return errors.Join(err, removeErr)
		}
	}
	after, err := o.targetSnapshot(ctx)
	if err == nil && r.Result.matches(after.target) {
		// A successful RPC can also precede its visible effect. Require
		// separate observations before relinquishing the name reservation.
		after, err = o.recheckMissingBackup(ctx, after, 1)
	}
	if errors.Is(err, errOverwriteListing) {
		return errors.Join(errOverwriteCleanupPending, removeErr, err)
	}
	if err != nil || !r.Result.matches(after.target) {
		return errors.Join(errors.New("清理后目标或备份状态无法核验"), removeErr, err)
	}
	return o.finishBackupRemoval(ctx, after, ready.backup, removeErr)
}

func (o *davOverwrite) finishBackupRemoval(ctx context.Context, after overwriteSnapshot, before *davEntry, removeErr error) error {
	r := o.record
	if r.Result.Directory && r.publishedTree() != "" {
		if _, err := o.verifyDirectorySnapshot(ctx, after, after.target, r.publishedTree()); err != nil {
			return errors.Join(errors.New("清理后新目标子树核验失败，保留记录"), removeErr, err)
		}
	}
	if after.backup != nil {
		// A lost reply can leave the old name visible. Do not classify a
		// replacement or changed subtree as a transient cleanup failure.
		if !sameObservedEntry(before, after.backup) {
			return errors.Join(errors.New("清理时旧备份身份或版本发生变化"), removeErr)
		}
		if _, err := o.verifyOriginal(ctx, after, after.backup); err != nil {
			return errors.Join(errors.New("清理时旧备份内容无法核验"), removeErr, err)
		}
		return errors.Join(errOverwriteCleanupPending, removeErr)
	}
	return o.journal.remove(r.ID)
}

func (o *davOverwrite) restoreBackup(ctx context.Context, s overwriteSnapshot) error {
	r := o.record
	if s.backup == nil && o.originalAt(s.target) {
		if r.Phase == overwritePrepared {
			return errors.New("备份请求结果尚未确认，旧目标仍在原路径")
		}
		if _, err := o.verifyOriginal(ctx, s, s.target); err != nil {
			return fmt.Errorf("恢复后的旧目标内容无法核验：%w", err)
		}
		return o.journal.remove(r.ID)
	}
	if s.target != nil && (r.Method != "COPY" || !r.ownsCopyTarget(s.target) || s.partial != nil) {
		return errors.New("目标已被其他对象占用或版本变化，保留备份")
	}
	s, err := o.verifyOriginal(ctx, s, s.backup)
	if err != nil {
		return fmt.Errorf("旧备份身份或内容无法核验：%w", err)
	}
	if err := o.saveVerifiedBackup(s, overwriteRestoring); err != nil {
		return err
	}
	r = o.record
	current, err := o.targetSnapshot(ctx)
	if err != nil || !s.sameAs(current) {
		return errors.Join(errors.New("恢复前目标、备份或暂存对象已变化"), err)
	}
	s = current
	drive := o.mount.drive
	if s.target != nil {
		if err := ctx.Err(); err != nil {
			return err
		}
		moveErr := drive.Move(ctx, *s.target, "", r.Partial)
		backup := s.backup
		s, err = o.targetSnapshot(ctx)
		if err != nil || s.target != nil || !r.Result.ownsRenamedCopy(r.Mount.Provider, s.partial) || !sameObservedEntry(backup, s.backup) {
			return errors.Join(errors.New("复制结果隔离状态待核验，保留备份"), moveErr, err)
		}
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	moveErr := drive.Move(ctx, *s.backup, "", path.Base(r.Target.Path))
	current, err = o.targetSnapshot(ctx)
	if err != nil || current.backup != nil {
		return errors.Join(errors.New("恢复旧目标名称未确认"), moveErr, err)
	}
	if _, err := o.verifyOriginal(ctx, current, current.target); err != nil {
		return errors.Join(errors.New("恢复旧目标内容未确认"), moveErr, err)
	}
	return o.journal.remove(r.ID)
}

func (f *davFS) recoverOverwrite(ctx context.Context, m *davMount, r overwriteRecord) (bool, error) {
	if !m.Writable || mountForOverwrite(m) != r.Mount || !slices.Contains(f.mountSnapshot(), m) {
		return false, nil
	}
	o := &davOverwrite{mount: m, journal: f.overwrites, record: r}
	ctx = context.WithValue(ctx, davRequestKey{}, &davRequestState{overwrite: o})
	ctx = scopedDAV(withTransfers(ctx, f.transfers), m, "/"+m.Alias+r.Target.Path)
	names := r.mountedPaths(m)
	release, err := f.reserveOnMounts(ctx, []*davMount{m}, names)
	if err != nil {
		var status *davStatusError
		if errors.As(err, &status) && status.Code == http.StatusLocked {
			return false, nil
		}
		return false, err
	}
	defer release()
	if !slices.Contains(f.mountSnapshot(), m) {
		return false, nil
	}
	current, ok := f.overwrites.current(r.ID)
	if !ok || current != r {
		return false, nil
	}
	unlock, err := lockRecoveryPaths(f.locks, r.writePaths(names)...)
	if err != nil {
		return false, err
	}
	defer unlock()
	o.record = current
	if err := o.bindChannel(false); err != nil {
		return false, o.error(err)
	}
	defer f.invalidate(m)
	if err := o.reconcile(ctx, false); err != nil {
		return false, o.error(err)
	}
	return true, nil
}

func (d *davManager) watchOverwriteRecovery(ctx context.Context, fs *davFS) {
	if fs.overwrites.loadErr != nil {
		return
	}
	ticker := time.NewTicker(5 * time.Second)
	defer ticker.Stop()
	lastErrors := make(map[string]string)
	for {
		for _, r := range fs.overwrites.pending() {
			if ctx.Err() != nil {
				return
			}
			for _, m := range fs.mountSnapshot() {
				if !m.Writable || mountForOverwrite(m) != r.Mount {
					continue
				}
				job, cancel := context.WithTimeout(ctx, r.reconcileTimeout())
				trace := newRunTrace(job, d.app.runLog, r.Method+" 恢复", "/"+m.Alias+r.Target.Path)
				done, err := fs.recoverOverwrite(trace, m, r)
				cancel()
				if ctx.Err() != nil {
					return
				}
				if err != nil && lastErrors[r.ID] != err.Error() {
					lastErrors[r.ID] = err.Error()
					d.app.event(d.app.redactDAV(err.Error()))
				}
				if done {
					delete(lastErrors, r.ID)
					d.app.event(fmt.Sprintf("%s 覆盖恢复完成（操作 %s，目标 /%s%s）", r.Method, r.ID, m.Alias, r.Target.Path))
				}
				break
			}
		}
		for id := range lastErrors {
			if _, ok := fs.overwrites.current(id); !ok {
				delete(lastErrors, id)
			}
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}
