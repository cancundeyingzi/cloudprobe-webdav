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

func overwriteParent(ctx context.Context, m *davMount, loc overwriteLocation) (string, error) {
	id := m.Root
	parent := strings.Trim(path.Dir(loc.Path), "/")
	if parent == "" {
		return id, nil
	}
	drive := nativeDAVDrive(m.drive)
	for _, component := range strings.Split(parent, "/") {
		entries, err := drive.List(directoryLogContext(ctx), id)
		if err != nil {
			return "", err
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

func (o *davOverwrite) reconcile(ctx context.Context, success bool) error {
	r := o.record
	parent, err := overwriteParent(ctx, o.mount, r.Target)
	if err != nil || parent != r.Target.Parent {
		return errors.Join(errors.New("目标父目录已变化或无法核验"), err)
	}
	s, err := o.snapshot(ctx)
	if err != nil {
		return err
	}
	switch {
	case r.Phase == overwriteCommitted:
		return o.cleanBackup(ctx, s)
	case r.Phase == overwriteMoving:
		// A lost or interrupted MOVE may have completed. Only its exact
		// original object at the destination can prove that outcome.
		if !r.From.matches(s.target) {
			return errors.New("MOVE 尚未确认结果，保留源对象、目标和备份")
		}
		if err := o.verifyMoveSource(ctx); err != nil {
			return err
		}
	case success:
		if r.Method != "COPY" || !r.Result.ownsCopy(s.target) {
			return errors.New("COPY 完成后的目标身份无法确认")
		}
	default:
		if r.Phase == overwritePublishing && s.target == nil {
			return errors.New("COPY 最终改名尚未确认，保留暂存对象和备份")
		}
		return o.restoreBackup(ctx, s)
	}
	if !r.Original.matches(s.backup) {
		return errors.New("覆盖提交前无法核验旧目标备份")
	}
	r.Phase, r.Result = overwriteCommitted, overwriteIdentity(*s.target)
	if err := o.save(r); err != nil {
		return err
	}
	return o.cleanBackup(ctx, s)
}

func (r overwriteRecord) reconcileTimeout() time.Duration {
	if r.Original.Directory {
		return overwriteTreeTimeout + overwriteCheckTimeout
	}
	return overwriteCheckTimeout
}

func (o *davOverwrite) confirmMoved(ctx context.Context) error {
	s, err := o.snapshot(ctx)
	if err != nil {
		return err
	}
	if !o.record.From.matches(s.target) || !o.record.Original.matches(s.backup) {
		return errors.New("无法核验 MOVE 已提交")
	}
	return o.verifyMoveSource(ctx)
}

func (o *davOverwrite) verifyMoveSource(ctx context.Context) error {
	r := o.record
	parent, err := overwriteParent(ctx, o.mount, r.Source)
	if err != nil || parent != r.Source.Parent {
		return errors.Join(errors.New("MOVE 源父目录已变化或无法核验"), err)
	}
	list, err := nativeDAVDrive(o.mount.drive).List(directoryLogContext(ctx), parent)
	if err != nil {
		return err
	}
	source, err := uniqueNamedEntry(list, path.Base(r.Source.Path))
	if err != nil {
		return err
	}
	if source != nil {
		return errors.New("MOVE 原路径仍被占用，保留备份")
	}
	return nil
}

func (o *davOverwrite) cleanBackup(ctx context.Context, s overwriteSnapshot) error {
	r := o.record
	if !r.Result.matches(s.target) {
		return errors.New("已提交目标的身份或版本已变化，保留备份")
	}
	if s.backup == nil {
		return o.journal.remove(r.ID)
	}
	if !r.Original.matches(s.backup) {
		return errors.New("备份身份或版本已变化，保留备份")
	}
	if r.Original.Directory {
		tree, err := overwriteTreeVersion(ctx, nativeDAVDrive(o.mount.drive), s.backup.ID)
		if err != nil || tree != r.BackupTree {
			return errors.Join(errors.New("备份目录的子树已变化或无法核验，保留备份"), err)
		}
		s, err = o.snapshot(ctx)
		if err != nil || !r.Original.matches(s.backup) || !r.Result.matches(s.target) {
			return errors.Join(errors.New("备份目录清理前发现对象变化，保留备份"), err)
		}
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	removeErr := o.mount.drive.Remove(ctx, *s.backup)
	current, err := o.snapshot(ctx)
	if err != nil || current.backup != nil || !r.Result.matches(current.target) {
		return errors.Join(errors.New("已提交目标，旧备份清理结果待核验"), removeErr, err)
	}
	return o.journal.remove(r.ID)
}

func (o *davOverwrite) restoreBackup(ctx context.Context, s overwriteSnapshot) error {
	r := o.record
	if s.backup == nil && r.Original.matches(s.target) {
		if r.Phase == overwritePrepared {
			return errors.New("备份请求结果尚未确认，旧目标仍在原路径")
		}
		return o.journal.remove(r.ID)
	}
	if !r.Original.matches(s.backup) {
		return errors.New("旧备份身份无法核验")
	}
	if s.target != nil && (r.Method != "COPY" || !r.Result.ownsCopy(s.target) || s.partial != nil) {
		return errors.New("目标已被其他对象占用或版本变化，保留备份")
	}
	if err := o.setPhase(overwriteRestoring); err != nil {
		return err
	}
	drive := o.mount.drive
	if s.target != nil {
		if err := ctx.Err(); err != nil {
			return err
		}
		moveErr := drive.Move(ctx, *s.target, "", r.Partial)
		var err error
		s, err = o.snapshot(ctx)
		if err != nil || s.target != nil || !r.Result.ownsCopy(s.partial) || !r.Original.matches(s.backup) {
			return errors.Join(errors.New("复制结果隔离状态待核验，保留备份"), moveErr, err)
		}
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	moveErr := drive.Move(ctx, *s.backup, "", path.Base(r.Target.Path))
	current, err := o.snapshot(ctx)
	if err != nil || current.backup != nil || !r.Original.matches(current.target) {
		return errors.Join(errors.New("恢复旧目标名称未确认"), moveErr, err)
	}
	return o.journal.remove(r.ID)
}

func (f *davFS) recoverOverwrite(ctx context.Context, m *davMount, r overwriteRecord) (bool, error) {
	if !slices.Contains(f.mountSnapshot(), m) {
		return false, nil
	}
	o := &davOverwrite{mount: m, journal: f.overwrites, record: r}
	ctx = context.WithValue(ctx, davRequestKey{}, &davRequestState{overwrite: o})
	ctx = scopedDAV(withTransfers(ctx, f.transfers), m, "/"+m.Alias+r.Target.Path)
	names := r.paths()
	for i := range names {
		names[i] = "/" + m.Alias + names[i]
	}
	release, err := f.reserveOnMounts(ctx, []*davMount{m}, names[:])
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
	if !ok {
		return false, nil
	}
	o.record = current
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
