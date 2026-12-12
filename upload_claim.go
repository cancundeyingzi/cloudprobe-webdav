package main

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path"
	"path/filepath"
	"strings"
)

// The sidecar contains only path ownership. It never authorizes a cloud
// mutation. A damaged main checkpoint must not make an occupied path writable.
type uploadClaim struct {
	Key        string
	Account    string
	Root       string
	Parent     string
	Target     string
	Stage      string
	Backup     string
	conflict   bool
	unreadable bool
}

func claimForUpload(v *uploadCheckpointData) (uploadClaim, bool) {
	if !v.recoverableBackup() || !validOwnerID(v.Key) {
		return uploadClaim{}, false
	}
	_, tail, ok := strings.Cut(strings.TrimPrefix(v.Target, "/"), "/")
	if !ok || path.Clean("/"+tail) != "/"+tail || path.Base(tail) != v.TargetName {
		return uploadClaim{}, false
	}
	return uploadClaim{Key: v.Key, Account: v.Account, Root: v.MountRoot, Parent: v.Parent, Target: "/" + tail, Stage: v.Stage, Backup: v.Backup}, true
}

func (c *uploadCheckpoint) saveUploadClaim() error {
	p, ok := claimForUpload(&c.data)
	if !ok {
		return nil
	}
	body, err := json.Marshal(p)
	if err != nil {
		return err
	}
	encrypted, err := protectLocal(body)
	if err != nil {
		return err
	}
	return writePrivateBytes(c.file+".claim", encrypted)
}

func (c *uploadCheckpoint) dropUploadClaim() error {
	err := os.Remove(c.file + ".claim")
	if os.IsNotExist(err) {
		return nil
	}
	return err
}

func loadUploadClaim(file, key string) uploadClaim {
	unknown := uploadClaim{Key: key, unreadable: true}
	f, err := os.Open(file + ".claim")
	if err != nil {
		return unknown
	}
	defer f.Close()
	encrypted, err := io.ReadAll(io.LimitReader(f, 128<<10))
	if err != nil {
		return unknown
	}
	body, err := unprotectLocal(encrypted)
	if err != nil {
		return unknown
	}
	var p uploadClaim
	if json.Unmarshal(body, &p) != nil || p.Key != key || p.Account == "" || p.Parent == "" || path.Clean(p.Target) != p.Target ||
		!strings.HasPrefix(p.Target, "/") || safeFilename(p.Backup) != nil || safeFilename(p.Stage) != nil {
		return unknown
	}
	p.unreadable = true
	return p
}

// Claims span upload sizes. A successful PUT awaiting cleanup must not be
// mistaken for a different file's incomplete upload, even with the same size.
func (f *davFS) trackUpload(v *uploadCheckpointData) {
	if p, ok := claimForUpload(v); ok {
		f.pendingPUT.Store(v.Key, p)
	}
}

func (f *davFS) loadPendingUploads() {
	dir := filepath.Join(f.spool, "resume")
	files, _ := os.ReadDir(dir)
	for _, entry := range files {
		key, ok := strings.CutSuffix(entry.Name(), ".bin")
		if !ok || !entry.Type().IsRegular() || !validOwnerID(key) {
			continue
		}
		file := filepath.Join(dir, entry.Name())
		if c, err := readUploadHeader(file); err == nil {
			f.trackUpload(&c.data)
		} else if !os.IsNotExist(err) {
			f.pendingPUT.Store(key, loadUploadClaim(file, key))
		}
	}
}

type recoveringUploadKeys map[string]bool
type recoveringUploadKey struct{}

// Older manifests store the native parent, but not the mount root. A mount
// directly on that parent removes the historical directory prefix. Otherwise
// the old relative path is only a candidate until the native walk succeeds.
func legacyUploadTarget(rel, parent, root string) string {
	if parent == root {
		return "/" + path.Base(rel)
	}
	return rel
}

func (f *davFS) resolveLegacyClaim(ctx context.Context, m *davMount, p uploadClaim) uploadClaim {
	if m.Root == "" || p.Parent == "" || !nativeOverwriteID(p.Parent) {
		return p
	}
	rel := legacyUploadTarget(p.Target, p.Parent, m.Root)
	parent, err := overwriteParent(ctx, m, overwriteLocation{Path: rel})
	if err != nil || parent != p.Parent {
		return p
	}
	verified := p
	verified.Root, verified.Target = m.Root, rel
	if !f.pendingPUT.CompareAndSwap(p.Key, p, verified) {
		return p // The claim changed while we checked the directory.
	}
	return verified
}

// The recovery group holds each task lease and verified the resolved parent
// using the native listing. Preserve any prior operator-review requirement.
func (f *davFS) pinUploadRoot(v *uploadCheckpointData, root string) {
	if v.MountRoot != "" {
		return
	}
	v.MountRoot = root
	current, ok := f.pendingPUT.Load(v.Key)
	if !ok {
		return
	}
	if p, valid := claimForUpload(v); valid {
		p.conflict = current.(uploadClaim).conflict
		f.pendingPUT.CompareAndSwap(v.Key, current, p)
	}
}

// A maintenance group only writes files in its verified native parent.
// Another unresolved parent on this account must not deadlock its recovery.
// Ordinary WebDAV writes never carry a checkpoint owner.
func (f *davFS) independentUploadParent(owners recoveringUploadKeys, p uploadClaim) bool {
	if !nativeOverwriteID(p.Parent) || len(owners) == 0 {
		return false
	}
	for key := range owners {
		item, ok := f.pendingPUT.Load(key)
		if !ok {
			return false
		}
		owner := item.(uploadClaim)
		if owner.Account != p.Account || !nativeOverwriteID(owner.Parent) || owner.Parent == p.Parent {
			return false
		}
	}
	return true
}

func (f *davFS) checkPendingUploads(ctx context.Context, mounts []*davMount, targets []string) error {
	owners, _ := ctx.Value(recoveringUploadKey{}).(recoveringUploadKeys)
	var conflict error
	var probe context.Context
	var cancel context.CancelFunc
	f.pendingPUT.Range(func(key, value any) bool {
		if owners[key.(string)] {
			return true
		}
		p := value.(uploadClaim)
		for _, m := range mounts {
			if m.Provider != "wopan" || p.Account != "" && m.Identity != p.Account {
				continue
			}
			for _, name := range targets {
				rel, ok := relativeDAVPath(m, path.Clean(name))
				if !ok {
					continue
				}
				if p.unreadable && p.Account == "" {
					conflict = davLocalError(ctx, 423, "续传记录损坏，缺少目标索引，联通写入已暂停，请在云端上传续传中核对损坏记录")
					return false
				}
				if p.Root == "" {
					if f.independentUploadParent(owners, p) {
						continue
					}
					if probe == nil {
						// Bound all legacy directory probes in this reservation together.
						probe, cancel = context.WithTimeout(ctx, overwriteCheckTimeout)
					}
					p = f.resolveLegacyClaim(probe, m, p)
				}
				dir := path.Dir(p.Target)
				// A different root may project the protected file onto a different relative path.
				if p.Root == "" || m.Root != p.Root || pathsOverlap(rel, p.Target) || pathsOverlap(rel, path.Join(dir, p.Backup)) || pathsOverlap(rel, path.Join(dir, p.Stage)) {
					message := "上次上传的备份仍在核验，请稍后重试"
					if p.Root == "" {
						message = "旧上传记录的父目录无法核验，请恢复原联通挂载根目录后重试"
					}
					if p.unreadable || p.conflict {
						message = "上传事务需人工核对，请到云端上传续传查看原目标、备份与暂存记录"
					}
					conflict = davLocalError(ctx, 423, message)
					return false
				}
			}
		}
		return true
	})
	if cancel != nil {
		cancel()
	}
	return conflict
}

var errUploadConflict = errors.New("上传事务需人工核对")

func (f *davFS) markUploadConflict(key string) {
	if current, ok := f.pendingPUT.Load(key); ok {
		p := current.(uploadClaim)
		p.conflict = true
		f.pendingPUT.CompareAndSwap(key, current, p)
	}
}
