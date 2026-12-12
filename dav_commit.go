package main

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"os"
	"path"
	"strings"
	"time"
)

func (d *davFile) checkUploadTarget(old *davEntry) error {
	_, err := d.verifiedUploadTarget(old)
	return err
}

// Return the freshly listed entry so a resumed upload uses current parent
// evidence before renaming its original target.
func (d *davFile) verifiedUploadTarget(old *davEntry) (*davEntry, error) {
	f, m := d.fs, d.node.mount
	f.invalidate(m)
	parent, _, err := f.parent(d.ctx, d.name)
	if err != nil {
		return nil, err
	}
	if parent.entry.ID != d.node.parent {
		return nil, davLocalError(d.ctx, http.StatusConflict, "上传期间目标父目录已变化，未覆盖目标")
	}
	current, err := f.lookup(d.ctx, d.name)
	if err != nil && !os.IsNotExist(err) {
		return nil, err
	}
	if old == nil && err == nil || old != nil && os.IsNotExist(err) {
		return nil, davLocalError(d.ctx, http.StatusConflict, "上传期间目标已变化，未覆盖目标")
	}
	if old != nil {
		before, _ := (davInfo{*old}).ETag(d.ctx)
		after, _ := (davInfo{current.entry}).ETag(d.ctx)
		if before != after || current.entry.Directory {
			return nil, davLocalError(d.ctx, http.StatusConflict, "上传期间目标内容已变化，未覆盖目标")
		}
		return &current.entry, nil
	}
	return nil, nil
}

func (d *davFile) confirmCommittedObject(created davEntry, size int64) error {
	for attempt := 0; attempt < 5; attempt++ {
		d.fs.invalidate(d.node.mount)
		if err := d.verifyCommitParent(d.ctx); err != nil {
			return davCloudError(d.ctx, err)
		}
		entries, err := d.fs.listing(directoryLogContext(d.ctx), d.node.mount, d.node.parent)
		if err != nil {
			return err
		}
		entry, err := uniqueNamedEntry(entries, d.node.entry.Name)
		if err != nil {
			return davCloudError(d.ctx, err)
		}
		if entry != nil {
			if entry.Directory || entry.Size != size || !sameCloudObject(*entry, created) || created.ContentVersion != "" && entry.ContentVersion != created.ContentVersion ||
				d.node.mount.Provider == "wopan" && created.FID != "" && entry.FID != created.FID {
				return davCloudError(d.ctx, errors.New("提交目标身份、大小或内容版本不符，未确认成功"))
			}
			d.committed = entry
			return nil
		}
		if err := davWait(d.ctx, 300*time.Millisecond); err != nil {
			return err
		}
	}
	return davCloudError(d.ctx, errors.New("云端提交后未确认最终对象，未报告成功"))
}

// The vendored DAV handler asks for the verified final object after Close.
func (d *davFile) CommittedInfo() (os.FileInfo, error) {
	if d.committed == nil {
		return nil, errors.New("尚未确认最终上传对象")
	}
	return davInfo{*d.committed}, nil
}

// Names and sizes are insufficient after a lost acknowledgement. Prefer the
// cloud object ID; a supplied immutable version must also remain consistent.
func sameCloudObject(a, b davEntry) bool {
	if strings.HasPrefix(a.ID, "openlist:") || strings.HasPrefix(b.ID, "openlist:") {
		return false // OpenList exposes locations, not stable object identities.
	}
	return a.ID != "" && a.ID == b.ID && (a.FID == "" || b.FID == "" || a.FID == b.FID)
}
func uniqueNamedEntry(entries []davEntry, name string) (*davEntry, error) {
	var found *davEntry
	for i := range entries {
		if entries[i].Name == name {
			if found != nil {
				return nil, errors.New("目录存在同名条目，无法核对提交结果")
			}
			entry := entries[i]
			found = &entry
		}
	}
	return found, nil
}

// A parent ID can still be listed after the directory has been moved. Check
// the live namespace before accepting a commit or disposing of its backup.
func (d *davFile) verifyCommitParent(ctx context.Context) error {
	m := d.node.mount
	if m.Provider != "wopan" || stagedCopy(ctx, d.name) != nil {
		return nil
	}
	rel, ok := relativeDAVPath(m, d.name)
	if !ok {
		return errUploadTargetChanged
	}
	parent, err := overwriteParent(ctx, m, overwriteLocation{Path: rel})
	if err != nil || parent != d.node.parent {
		return errors.Join(errUploadTargetChanged, err)
	}
	return nil
}

func (d *davFile) commitListing() ([]davEntry, error) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(d.ctx), 10*time.Second)
	defer cancel()
	if err := d.verifyCommitParent(ctx); err != nil {
		return nil, err
	}
	return listWithNativeIdentity(directoryLogContext(ctx), d.node.mount.drive, d.node.parent)
}

var errUploadTargetChanged = errors.New("清理旧备份前目标已变化或无法核验")

// Only a verified, durably recorded commit can defer cleanup. Keep the
// checkpoint until the recovery worker has actually reconciled the backup.
func (d *davFile) finishUploadBackup(name string, original *davEntry) error {
	err := d.cleanUploadBackup(name, original)
	if err == nil {
		return nil
	}
	cp := checkpointFrom(d.ctx)
	if cp == nil || !cp.data.committedBackup() || errors.Is(err, errUploadTargetChanged) {
		return davCloudError(d.ctx, fmt.Errorf("新内容已提交，但清理旧内容备份 %s 失败：%w", name, err))
	}
	d.cleanupPending = true
	logDAV(d.ctx, runLogEntry{Operation: "清理上传备份", Source: "云盘写入接口", Result: "已提交，待清理", Detail: name, Error: err.Error()})
	return nil
}

// After a restart, use the saved IDs only as evidence. Delete the freshly
// observed backup, with its current name and parent proof, on the native drive.
func (d *davFile) cleanUploadBackup(name string, original *davEntry) error {
	if original == nil || d.committed == nil || sameCloudObject(*original, *d.committed) || name == d.node.entry.Name || safeFilename(name) != nil {
		return errors.New("旧备份与已提交目标的身份无法区分，保留现场")
	}
	drive := d.node.mount.drive
	if err := d.verifyCommitParent(d.ctx); err != nil {
		return err
	}
	entries, err := listWithNativeIdentity(directoryLogContext(d.ctx), drive, d.node.parent)
	if err != nil {
		return err
	}
	target, err := uniqueNamedEntry(entries, d.node.entry.Name)
	if err != nil || target == nil || !sameCheckpointObject(*target, *d.committed) {
		return errors.Join(errUploadTargetChanged, err)
	}
	backup, err := uniqueNamedEntry(entries, name)
	if err != nil || backup == nil {
		return err // An absent backup may have already been cleaned.
	}
	if !checkpointFrom(d.ctx).matchesBackup(d.node.mount.Provider, *original, *backup) {
		return errors.New("旧备份的身份或版本发生变化，保留备份")
	}
	return removeWithNativeIdentity(d.ctx, drive, *backup)
}

// Only the application's generated backup name may be replaced after a
// definite name rejection. A timeout or an ambiguous rename is never retried.
func backupNameRefused(provider string, err error) bool {
	return provider == "wopan" && err != nil && businessErrorCode(err) == "4444"
}

func (d *davFile) backUpUpload(old davEntry) (string, func(), error) {
	m := d.node.mount
	for attempt := 0; ; attempt++ {
		name := "CloudProbe-backup-" + randomKey()[:12] + path.Ext(old.Name)
		release := func() {}
		if m.Provider == "wopan" {
			backupPath := path.Join(path.Dir(d.name), name)
			free, err := d.fs.reserve(d.ctx, backupPath)
			if err != nil {
				return "", nil, err
			}
			unlock, err := lockMaintenancePaths(d.fs.locks, backupPath)
			if err != nil {
				free()
				return "", nil, davLocalError(d.ctx, http.StatusLocked, err.Error())
			}
			release = func() { unlock(); free() }
		}
		if cp := checkpointFrom(d.ctx); cp != nil {
			cp.mu.Lock()
			cp.data.Backup, cp.data.BackupETag, cp.data.MountRoot = name, "", m.Root
			err := cp.saveLocked()
			cp.mu.Unlock()
			if err != nil {
				release()
				return "", nil, err
			}
		}
		moveErr := m.drive.Move(d.ctx, old, "", name)
		if moveErr == nil && m.Provider != "wopan" {
			return name, release, nil
		}
		checkErr := d.confirmBackupRename(old, name)
		if checkErr == nil {
			return name, release, nil
		}
		release()
		if errors.Is(checkErr, errBackupNotMoved) && backupNameRefused(m.Provider, moveErr) {
			if attempt == 0 && d.ctx.Err() == nil {
				logDAV(d.ctx, runLogEntry{Operation: "重新生成备份名", Source: "联通云盘", Result: "原目标未变", Detail: "云端拒绝本机生成的备份名，已确认未执行改名"})
				continue
			}
			// Keep uploaded parts and the staged file, but a rejected
			// rename did not create a backup that needs recovery.
			if cp := checkpointFrom(d.ctx); cp != nil {
				if err := cp.saveRestored(&old); err != nil {
					return "", nil, errors.Join(err, moveErr)
				}
			}
			return "", nil, davCloudError(d.ctx, moveErr)
		}
		return "", nil, davCloudError(d.ctx, errors.Join(fmt.Errorf("备份未核验，保留临时文件和备份 %s：%w", name, checkErr), moveErr))
	}
}

var errBackupNotMoved = errors.New("原目标未变，未发现备份")

func (d *davFile) confirmBackupRename(old davEntry, name string) error {
	entries, err := d.commitListing()
	if err != nil {
		return err
	}
	backup, err := uniqueNamedEntry(entries, name)
	if err != nil {
		return err
	}
	target, err := uniqueNamedEntry(entries, old.Name)
	if err != nil {
		return err
	}
	if backup == nil && target != nil && sameCheckpointObject(old, *target) {
		return errBackupNotMoved
	}
	if backup != nil && sameRenamedFile(d.node.mount.Provider, old, *backup) && target == nil {
		if cp := checkpointFrom(d.ctx); cp != nil && d.node.mount.Provider == "wopan" {
			cp.mu.Lock()
			defer cp.mu.Unlock()
			cp.data.BackupETag, _ = (davInfo{*backup}).ETag(d.ctx)
			return cp.saveLocked()
		}
		return nil
	}
	return errors.New("未能按文件身份确认原文件备份，保留当前云端状态")
}

// Returns true only when the staged object is already the unique target. A
// rollback is allowed only after confirming both target absence and the original
// staged/backup objects, never merely because an RPC returned an error.
func (d *davFile) reconcileCommit(created davEntry, size int64, old *davEntry, backupName string, moveErr error) (bool, error) {
	entries, err := d.commitListing()
	if err != nil {
		return false, fmt.Errorf("提交响应失败且无法核验目录；保留临时文件及备份 %s：%v；%w", backupName, err, moveErr)
	}
	target, err := uniqueNamedEntry(entries, d.node.entry.Name)
	if err != nil {
		return false, fmt.Errorf("提交结果不唯一；备份 %s 保留：%w", backupName, err)
	}
	if target != nil {
		if !target.Directory && target.Size == size && sameCloudObject(*target, created) {
			logDAV(d.ctx, runLogEntry{Operation: "提交结果核对", Source: "云盘目录接口", Result: "已确认", Detail: "改名响应丢失，但目标 ID、版本和大小已确认；继续原提交流程"})
			return true, nil
		}
		return false, fmt.Errorf("提交后目标已被占用或版本不符；备份 %s 保留：%w", backupName, moveErr)
	}
	if old == nil {
		return false, fmt.Errorf("提交未确认，已保留唯一临时文件：%w", moveErr)
	}
	staged, err := uniqueNamedEntry(entries, created.Name)
	if err != nil {
		return false, err
	}
	backup, err := uniqueNamedEntry(entries, backupName)
	if err != nil {
		return false, err
	}
	if staged == nil || backup == nil || !sameCheckpointObject(*staged, created) || !checkpointFrom(d.ctx).matchesBackup(d.node.mount.Provider, *old, *backup) {
		return false, fmt.Errorf("无法确认可安全恢复的临时文件和备份 %s，保留云端状态：%w", backupName, moveErr)
	}
	ctx, cancel := context.WithTimeout(context.WithoutCancel(d.ctx), 10*time.Second)
	defer cancel()
	if err = d.node.mount.drive.Move(ctx, *backup, "", old.Name); err != nil {
		return false, fmt.Errorf("提交失败，恢复响应也未确认；原内容保留于 %s 或原名称，请核对：%v；%w", backupName, err, moveErr)
	}
	d.fs.invalidate(d.node.mount)
	return false, fmt.Errorf("临时文件提交失败，原内容已恢复：%w", moveErr)
}
