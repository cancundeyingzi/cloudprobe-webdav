package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"time"
)

// An explicit review is a two-step, local-only resolution for conflicts.
// The confirmation is bound to the observed versions. Never issue Remove or
// Move for an unverified backup, even with an operator's acknowledgement.
func (g *guiApp) manageUploadBackup(ctx context.Context, c *uploadCheckpoint, action, evidence string) (map[string]any, error) {
	if g.dav == nil || !c.data.recoverableBackup() {
		return nil, errors.New("需要原账号的联通覆盖记录")
	}
	g.dav.controlMu.RLock()
	defer g.dav.controlMu.RUnlock()
	s := g.dav.currentService()
	if s == nil {
		return nil, errors.New("请先启动原账号的 WebDAV 挂载")
	}
	ctx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	if action == "reset" {
		return map[string]any{"ok": true}, s.reconcileUploads(ctx, c, true)
	}
	claim, ok := s.fs.pendingPUT.Load(c.data.Key)
	if !ok || !claim.(uploadClaim).conflict {
		return nil, errors.New("记录未处于冲突状态，请刷新")
	}
	group, err := s.uploadGroup(ctx, c)
	if err != nil {
		return nil, err
	}
	defer group.close()
	d := group.file
	entries, err := listWithNativeIdentity(directoryLogContext(d.ctx), d.node.mount.drive, d.node.parent)
	if err != nil {
		return nil, err
	}
	hash := sha256.New()
	encoder := json.NewEncoder(hash)
	if err := encoder.Encode([]any{c.data.Key, c.data.Updated, c.data.Target, c.data.Backup, c.data.Stage}); err != nil {
		return nil, err
	}
	for _, name := range []string{c.data.TargetName, c.data.Backup, c.data.Stage} {
		entry, err := uniqueNamedEntry(entries, name)
		if err != nil {
			return nil, err
		}
		if entry == nil {
			if name == c.data.TargetName {
				return nil, errors.New("原路径为空，请先在云盘核对并恢复原文件")
			}
			continue
		}
		if entry.Directory || !nativeOverwriteID(entry.ID) || entry.FID == "" {
			return nil, errors.New("无法核对云端文件身份")
		}
		if err := encoder.Encode([]any{name, overwriteIdentity(*entry)}); err != nil {
			return nil, err
		}
	}
	id := hex.EncodeToString(hash.Sum(nil))
	if action == "review" {
		return map[string]any{"target": c.data.Target, "backup": c.data.Backup, "stage": c.data.Stage, "evidence": id}, nil
	}
	if action != "archive" || id != evidence {
		return nil, errors.New("记录或云端文件已经变化，请重新核对")
	}
	if err := c.archive(ctx, "用户核对后归档冲突，未改动云端文件"); err != nil {
		return nil, err
	}
	c.cloudSettled = true
	if err := c.discard(); err != nil {
		return nil, err
	}
	s.fs.pendingPUT.Delete(c.data.Key)
	return map[string]any{"ok": true}, nil
}
