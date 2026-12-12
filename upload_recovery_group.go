package main

import (
	"context"
	"errors"
	"os"
	"path"
	"path/filepath"
	"slices"
	"strings"
)

// Checkpoints are keyed by content. A recovery job is keyed by destination.
// Never infer a generation order from timestamps: only a proven object chain
// ending at the real target permits automated retirement of earlier receipts.
type uploadRecoveryGroup struct {
	file    *davFile
	records []*uploadCheckpointData
	leases  []*keyLease
	release func()
}

func (g *uploadRecoveryGroup) close() {
	if g.release != nil {
		g.release()
	}
	for _, l := range g.leases {
		_ = l.Close()
	}
}

// Resolve a changed alias only on the original account and writable mount.
// The caller must additionally verify the native parent ID before mutation.
func (f *davFS) uploadPath(v *uploadCheckpointData) (string, error) {
	if v.Provider != "wopan" || v.Account == "" || v.TargetName == "" {
		return v.Target, nil
	}
	_, tail, ok := strings.Cut(strings.TrimPrefix(v.Target, "/"), "/")
	if !ok || path.Clean("/"+tail) != "/"+tail || path.Base(tail) != v.TargetName {
		return "", os.ErrInvalid
	}
	result := ""
	for _, m := range f.mountSnapshot() {
		if m.Writable && m.Provider == v.Provider && m.Identity == v.Account && (v.MountRoot == "" || m.Root == v.MountRoot) {
			if result != "" {
				return "", errors.New("原账号存在多个可写挂载，无法确定恢复路径")
			}
			rel := "/" + tail
			if v.MountRoot == "" {
				rel = legacyUploadTarget(rel, v.Parent, m.Root)
			}
			result = "/" + m.Alias + rel
		}
	}
	if result == "" {
		return "", errors.New("等待原账号和根目录挂载")
	}
	return result, nil
}

func (s *davService) uploadGroup(ctx context.Context, c *uploadCheckpoint) (*uploadRecoveryGroup, error) {
	target, err := s.fs.uploadPath(&c.data)
	if err != nil {
		return nil, err
	}
	c.data.Target = target
	g := &uploadRecoveryGroup{records: []*uploadCheckpointData{&c.data}}
	ok := false
	defer func() {
		if !ok {
			g.close()
		}
	}()
	var peers []string
	s.fs.pendingPUT.Range(func(k, v any) bool {
		p := v.(uploadClaim)
		if k != c.data.Key && p.Account == c.data.Account && p.Parent == c.data.Parent && path.Base(p.Target) == c.data.TargetName {
			peers = append(peers, k.(string))
		}
		return true
	})
	slices.Sort(peers)
	dir := filepath.Dir(c.file)
	for _, key := range peers {
		lease, err := acquireKeyLease(ctx, dir, key)
		if err != nil {
			return nil, err
		}
		g.leases = append(g.leases, lease)
		next, err := readUploadCheckpoint(filepath.Join(dir, key+".bin"))
		if os.IsNotExist(err) {
			s.fs.pendingPUT.Delete(key)
			continue
		}
		if err != nil {
			return nil, err
		}
		summary := next.data
		v := &summary
		mapped, err := s.fs.uploadPath(v)
		if err != nil || mapped != target || v.Account != c.data.Account || v.Parent != c.data.Parent || !v.recoverableBackup() || v.Channel != "" {
			return nil, errors.Join(errUploadConflict, errors.New("同路径续传资源身份不一致"), err)
		}
		v.Target = mapped
		// Retain only evidence while coordinating the group. Open each full
		// checkpoint under its existing lease immediately before retirement.
		v.Session = nil
		v.Hashes = nil
		v.Parts = nil
		g.records = append(g.records, v)
	}
	// The driver uses the HTTP verb to forbid read-only fallback during
	// mutations. Keep the localized operation label exclusively in the trace.
	ctx = context.WithValue(ctx, davRequestKey{}, &davRequestState{method: "PUT"})
	if s.manager != nil && s.manager.app != nil {
		ctx = newRunTrace(ctx, s.manager.app.runLog, "PUT 恢复", target)
	}
	g.release, err = s.reserveCheckpointPaths(ctx, g.records...)
	if err != nil {
		return nil, err
	}
	s.fs.refreshPath(target)
	p, name, err := s.fs.parent(ctx, target)
	if err != nil {
		return nil, err
	}
	m := p.mount
	if m == nil || !m.Writable || m.Provider != "wopan" || m.Identity != c.data.Account || p.entry.ID != c.data.Parent || name != c.data.TargetName || c.data.Channel != "" {
		return nil, errors.New("等待原账号和父目录挂载")
	}
	g.file = &davFile{fs: s.fs, ctx: scopedDAV(ctx, m, target), name: target, node: davNode{mount: m, parent: p.entry.ID, entry: davEntry{Item: Item{Name: name}}}}
	if err := g.file.verifyCommitParent(ctx); err != nil {
		return nil, err
	}
	for _, v := range g.records {
		s.fs.pinUploadRoot(v, m.Root)
	}
	ok = true
	return g, nil
}

func (s *davService) reconcileUploads(ctx context.Context, c *uploadCheckpoint, reset bool) (result error) {
	group, err := s.uploadGroup(ctx, c)
	if err != nil {
		return err
	}
	defer group.close()
	d := group.file
	defer d.fs.invalidate(d.node.mount)
	defer func() {
		if errors.Is(result, errUploadConflict) || errors.Is(result, errUploadTargetChanged) {
			for _, v := range group.records {
				s.fs.markUploadConflict(v.Key)
			}
		}
	}()
	for _, v := range group.records {
		if v.Paused && (!reset || v.Key != c.data.Key) {
			return errors.New("已暂停，保留原备份和路径保护")
		}
	}
	if len(group.records) > 1 {
		return group.settleChain(c, reset)
	}
	d.ctx = context.WithValue(d.ctx, uploadCheckpointKey{}, c)
	if reset {
		if err := c.archive(ctx, "待核验旧云端事务"); err != nil {
			return err
		}
	}
	_, err = d.resumeUploaded(c, c.data.Original)
	if errors.Is(err, errRestoredMissingStage) {
		if e := c.archive(ctx, "已恢复原文件，丢失的暂存对象未删除，请重新上传"); e != nil {
			return e
		}
		c.cloudSettled = true
		if e := c.discard(); e != nil {
			return e
		}
	} else if err != nil {
		return err
	} else if d.cleanupPending {
		return errors.New("已提交，旧备份待清理")
	} else if reset && d.committed == nil {
		if err := c.retireCloud(ctx, d.node.mount, d.node.parent, c.data.TargetName); err != nil {
			return err
		}
		if err := c.discard(); err != nil {
			return err
		}
	} else if d.committed != nil {
		if reset {
			if err := c.archive(ctx, "目标已提交，旧备份清理已核验"); err != nil {
				return err
			}
		}
		if err := c.cleanupSpool(""); err != nil {
			return err
		}
		if err := c.complete(); err != nil {
			return err
		}
	}
	s.fs.pendingPUT.Delete(c.data.Key)
	return nil
}

func (g *uploadRecoveryGroup) verifiedChain() ([]*uploadCheckpointData, error) {
	d := g.file
	entries, err := listWithNativeIdentity(directoryLogContext(d.ctx), d.node.mount.drive, d.node.parent)
	if err != nil {
		return nil, err
	}
	current, err := uniqueNamedEntry(entries, d.node.entry.Name)
	if err != nil || current == nil {
		return nil, errors.Join(errUploadConflict, errors.New("无法确认历史事务的最新目标"), err)
	}
	d.committed = current
	byVersion := make(map[string]*uploadCheckpointData, len(g.records))
	for _, v := range g.records {
		if !v.committedBackup() || v.Original.Directory || v.Uploaded.Directory || v.Uploaded.FID == "" || v.Original.FID == "" ||
			!nativeOverwriteID(v.Original.ID) || !nativeOverwriteID(v.Uploaded.ID) || v.Original.ID == v.Uploaded.ID ||
			v.Size != v.Uploaded.Size || byVersion[v.Uploaded.ID] != nil {
			return nil, errors.Join(errUploadConflict, errors.New("历史上传缺少唯一连续的版本证据"))
		}
		byVersion[v.Uploaded.ID] = v
	}
	ordered := make([]*uploadCheckpointData, 0, len(g.records))
	for len(byVersion) > 0 {
		v := byVersion[current.ID]
		if v == nil || !sameCheckpointObject(*v.Uploaded, *current) {
			return nil, errors.Join(errUploadConflict, errors.New("历史上传版本链不连续"))
		}
		delete(byVersion, current.ID)
		ordered = append(ordered, v)
		current = v.Original
	}
	slices.Reverse(ordered)
	return ordered, nil
}

func (g *uploadRecoveryGroup) settleChain(selected *uploadCheckpoint, reset bool) error {
	ordered, err := g.verifiedChain()
	if err != nil {
		return err
	}
	d := g.file
	dir := filepath.Dir(selected.file)
	// Validate the entire chain before deleting anything. Each backup is
	// checked again on the fresh native listing right before its deletion.
	baseCtx := d.ctx
	for _, v := range ordered {
		cp := &uploadCheckpoint{data: *v}
		d.ctx = context.WithValue(baseCtx, uploadCheckpointKey{}, cp)
		backup, err := d.verifiedBackup(v.Backup, *v.Original, true)
		if err != nil {
			return err
		}
		if backup == nil && !v.BackupDeleteStarted {
			return errors.Join(errUploadConflict, errors.New("历史备份缺失，无法确认已清理"))
		}
	}
	// Oldest first: any interruption leaves a verifiable suffix of the chain.
	for _, v := range ordered {
		cp := selected
		if v.Key != selected.data.Key {
			cp, err = readUploadCheckpoint(filepath.Join(dir, v.Key+".bin"))
			if err != nil {
				return err
			}
			cp.data.Target = d.name
			cp.data.MountRoot = d.node.mount.Root
		}
		if reset && cp == selected {
			if err := cp.archive(d.ctx, "放弃历史任务，已核验完整提交链"); err != nil {
				return err
			}
		}
		d.ctx = context.WithValue(baseCtx, uploadCheckpointKey{}, cp)
		if err := d.cleanUploadBackup(v.Backup, v.Original); err != nil {
			return err
		}
		if err := cp.cleanupSpool(""); err != nil {
			return err
		}
		if err := cp.complete(); err != nil {
			return err
		}
		d.fs.pendingPUT.Delete(v.Key)
	}
	return nil
}
