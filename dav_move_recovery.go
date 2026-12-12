package main

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"path"
)

// Even with an empty destination, a Wopan move that changes the basename
// has two independently durable remote mutations. Use the same journal and
// recovery path as a replacement, without manufacturing an original object.
func (f *davFS) startWopanRelocation(ctx context.Context, src, dst davNode, oldName, newName string) (*davOverwrite, error) {
	m := src.mount
	from, ok := relativeDAVPath(m, oldName)
	to, valid := relativeDAVPath(m, newName)
	if !ok || !valid || f.overwrites == nil || !nativeOverwriteID(src.entry.ID) {
		return nil, davLocalError(ctx, http.StatusConflict, "无法记录跨目录改名，未执行移动")
	}
	r := overwriteRecord{Version: 1, ID: randomKey(), Method: "MOVE", NewMove: true, Mount: mountForOverwrite(m),
		Source: overwriteLocation{Path: from, Parent: src.parent}, Target: overwriteLocation{Path: to, Parent: dst.entry.ID}, From: overwriteIdentity(src.entry)}
	r.Backup, r.Partial = overwriteNames(r.ID, to)
	o := &davOverwrite{mount: m, journal: f.overwrites, record: r}
	if err := o.prepareMove(ctx); err != nil {
		return nil, err
	}
	return o, nil
}

func (r overwriteRecord) backupReady(backup *davEntry) bool {
	if r.NewMove {
		return backup == nil
	}
	return r.Original.matches(backup)
}

func (o *davOverwrite) sourceEntries(ctx context.Context) (*davEntry, *davEntry, error) {
	r := o.record
	parent, err := overwriteParent(ctx, o.mount, r.Source)
	if err != nil || parent != r.Source.Parent {
		return nil, nil, errors.Join(errors.New("MOVE 源父目录已变化或无法核验"), err)
	}
	entries, err := listWithNativeIdentity(directoryLogContext(ctx), o.mount.drive, parent)
	if err != nil {
		return nil, nil, err
	}
	source, err := uniqueNamedEntry(entries, path.Base(r.Source.Path))
	if err != nil {
		return nil, nil, err
	}
	if source != nil {
		source.Parent = parent
	}
	if mid := r.intermediatePath(); mid != "" {
		temp, err := uniqueNamedEntry(entries, path.Base(mid))
		if temp != nil {
			temp.Parent = parent
		}
		return source, temp, err
	}
	return source, nil, nil
}

func (o *davOverwrite) checkIntermediateFree(ctx context.Context) error {
	mid := o.record.intermediatePath()
	if mid == "" {
		return nil
	}
	if pathsOverlap(mid, o.record.Target.Path) {
		return davLocalError(ctx, http.StatusConflict, "MOVE 中间路径与目标目录重叠")
	}
	source, temporary, err := o.sourceEntries(ctx)
	if err != nil {
		return davCloudError(ctx, err)
	}
	if !o.record.From.matches(source) || temporary != nil {
		return davLocalError(ctx, http.StatusConflict, "MOVE 源已变化或中间名称被占用，未执行改名")
	}
	return nil
}

func (o *davOverwrite) markUncertain() error {
	r := o.record
	r.Uncertain = true
	return o.save(r)
}

// The intermediate verification takes place outside the provider's mutex.
// In particular, never List recursively from inside wopanDAVDrive.Move.
func (o *davOverwrite) moveAcrossFolders(ctx context.Context, src davEntry, parent, name string) error {
	if err := o.checkIntermediateFree(ctx); err != nil {
		return &davNotExecuted{err}
	}
	if err := o.mount.drive.Move(ctx, src, "", name); err != nil {
		return err
	}
	_, mid, err := o.checkedMoveLocation(ctx)
	if err != nil || mid == nil {
		// The first rename was acknowledged. A lagging listing still
		// showing the source cannot prove that no mutation took place.
		return mutationFailure(errors.Join(errors.New("跨目录移动前无法核验中间对象"), err), "核验中间路径", true)
	}
	r := o.record
	r.Intermediate = overwriteIdentity(*mid)
	if err := o.save(r); err != nil {
		return &davNotExecuted{err}
	}
	s, err := o.targetSnapshot(ctx)
	if err != nil || s.target != nil || !r.backupReady(s.backup) {
		return &davNotExecuted{errors.Join(errors.New("跨目录移动前目标或备份发生变化"), err)}
	}
	srcNow, midNow, err := o.sourceEntries(ctx)
	if err != nil || srcNow != nil || !r.Intermediate.matches(midNow) {
		return &davNotExecuted{errors.Join(errors.New("跨目录移动前中间对象发生变化"), err)}
	}
	return o.mount.drive.Move(ctx, *midNow, parent, name)
}

// Return exactly one of the unchanged original or its renamed intermediate.
// Refuse to infer completion from a missing source or an unchanged root ID.
func (o *davOverwrite) checkedMoveLocation(ctx context.Context) (*davEntry, *davEntry, error) {
	r := o.record
	src, mid, err := o.sourceEntries(ctx)
	if err != nil {
		return nil, nil, err
	}
	if (src == nil) == (mid == nil) {
		return nil, nil, errors.New("MOVE 源与中间对象位置不唯一")
	}
	entry, proof := src, r.From
	renamed := false
	if mid != nil {
		entry = mid
		if r.Intermediate.ID != "" {
			proof = r.Intermediate
		} else {
			renamed = true
		}
	} else if r.Phase == overwriteReturning {
		proof = r.Intermediate
		renamed = true
	} else if r.Intermediate.ID != "" {
		// A previously confirmed rename cannot be disproved by a stale
		// listing. We have not issued the reverse rename yet.
		return nil, nil, errors.New("MOVE 中间对象曾经可见，当前原路径与已确认的改名冲突")
	}
	if !proof.matches(entry) && !(renamed && proof.ownsRenamedCopy(r.Mount.Provider, entry)) {
		return nil, nil, errors.New("MOVE 源或中间对象的身份与内容不符")
	}
	if entry.Directory {
		if r.SourceTree == "" {
			return nil, nil, errors.New("旧记录缺少移动源目录摘要")
		}
		digest, err := overwriteTreeVersion(ctx, o.mount.drive, entry.ID)
		if err != nil || digest != r.SourceTree {
			return nil, nil, errors.Join(errors.New("移动源子树发生变化"), err)
		}
		a, b, err := o.sourceEntries(ctx)
		if err != nil || !sameObservedEntry(src, a) || !sameObservedEntry(mid, b) {
			return nil, nil, errors.Join(errors.New("移动源目录核验时发生变化"), err)
		}
	}
	return src, mid, nil
}

func (r overwriteRecord) unfinishedDispatch() bool {
	return r.Phase == overwritePublishing || r.Phase == overwriteMoving || r.Phase == overwriteReturning
}

// A known staging object proves that publication has not taken place. A
// transport error may still leave a live remote request, so in that case
// only proceed after an explicit review followed by a fresh comparison.
func (o *davOverwrite) pendingEntry(ctx context.Context, s overwriteSnapshot) (*davEntry, error) {
	r := o.record
	if s.target != nil || !r.backupReady(s.backup) {
		return nil, errors.New("目标已出现或备份版本不符")
	}
	if r.Method == "MOVE" {
		if r.intermediatePath() != "" && r.Original.Directory {
			// Do not start a two-step rollback if restoring the destination
			// is already unsafe. Its root ETag does not cover descendants.
			if _, err := o.verifyOriginal(ctx, s, s.backup); err != nil {
				return nil, err
			}
		}
		src, mid, err := o.checkedMoveLocation(ctx)
		if err != nil {
			return nil, err
		}
		if mid != nil {
			return mid, nil
		}
		return src, nil
	}
	if r.Result.Directory {
		if r.ResultTree == "" || !r.Result.matches(s.partial) {
			return nil, errors.New("无法确认待发布目录身份或缺少目录摘要")
		}
		if _, err := o.verifyDirectorySnapshot(ctx, s, s.partial, r.ResultTree); err != nil {
			return nil, err
		}
		return s.partial, nil
	}
	if r.Stage == "" || !r.Result.matches(s.stage) || s.partial != nil {
		return nil, errors.New("无法核验待发布临时文件")
	}
	return s.stage, nil
}

func reviewToken(e *davEntry) string { return e.Name + "|" + overwriteValidator(*e).ETag }

func (o *davOverwrite) rollbackDispatch(ctx context.Context, s overwriteSnapshot) error {
	if o.record.Uncertain {
		return errors.New("云端执行结果未知，请核对源、暂存和备份后再恢复")
	}
	entry, err := o.pendingEntry(ctx, s)
	if err != nil {
		return err
	}
	return o.restorePending(ctx, s, entry)
}

// The caller must have verified entry with pendingEntry under this request's
// path reservations. Recheck the exact locations before the first mutation.
func (o *davOverwrite) restorePending(ctx context.Context, s overwriteSnapshot, entry *davEntry) error {
	r := o.record
	current, err := o.targetSnapshot(ctx)
	if err != nil || !s.sameAs(current) {
		return errors.Join(errors.New("目标、备份或暂存对象发生变化"), err)
	}
	if r.Method == "MOVE" {
		src, mid, err := o.sourceEntries(ctx)
		if err != nil {
			return err
		}
		if mid != nil {
			if src != nil || !sameObservedEntry(entry, mid) || entry.Name != mid.Name {
				return errors.New("MOVE 中间路径已变化")
			}
			r.Intermediate = overwriteIdentity(*mid)
			r.Phase, r.Uncertain = overwriteReturning, false
			if err := o.save(r); err != nil {
				return err
			}
			if err := ctx.Err(); err != nil {
				return err
			}
			moveErr := o.mount.drive.Move(ctx, *mid, "", path.Base(r.Source.Path))
			src, mid, err = o.checkedMoveLocation(ctx)
			if err != nil || src == nil || mid != nil {
				return fmt.Errorf("恢复 MOVE 源名称失败：%w", errors.Join(errors.New("未确认原路径"), moveErr, err))
			}
		} else if !sameObservedEntry(entry, src) || src.Name != entry.Name {
			return errors.New("MOVE 源路径已变化")
		}
	}
	if r.NewMove {
		last, err := o.targetSnapshot(ctx)
		if err != nil || !last.sameAs(current) {
			return errors.Join(errors.New("跨目录移动的目标状态已变化"), err)
		}
		return o.journal.remove(r.ID)
	}
	return o.restoreBackup(ctx, current)
}
