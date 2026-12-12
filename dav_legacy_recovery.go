package main

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"path"
	"time"
)

// A crash can leave a prepared intent before dispatch. Old intents may
// also lack a FID. Never remove a cloud object during manual review.
func (r overwriteRecord) needsReview() bool {
	reviewable := r.Phase == overwritePrepared || r.Phase == overwriteRestoring && r.Original.Proof.FID == ""
	return r.Mount.Provider == "wopan" && reviewable &&
		!r.Original.Directory && r.Result.ID == "" && r.Channel == ""
}

type backupReview struct {
	ID     string `json:"id"`
	Target string `json:"target"`
	Backup string `json:"backup"`
	Size   int64  `json:"size"`
	ETag   string `json:"etag"`
	Intact bool   `json:"intact"`
}

func (d *davManager) currentService() *davService {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.run == nil || d.run.server == nil {
		return nil
	}
	s, _ := d.run.server.Handler.(*davService)
	return s
}

func (g *guiApp) legacyBackups() []backupReview {
	if g.dav == nil {
		return nil
	}
	s := g.dav.currentService()
	if s == nil || s.fs.overwrites == nil {
		return nil
	}
	var rows []backupReview
	for _, r := range s.fs.overwrites.pending() {
		if !r.needsReview() {
			continue
		}
		for _, m := range s.fs.mountSnapshot() {
			if m.Writable && mountForOverwrite(m) == r.Mount {
				rows = append(rows, backupReview{ID: r.ID, Target: "/" + m.Alias + r.Target.Path, Backup: r.Backup})
				break
			}
		}
	}
	return rows
}

func (g *guiApp) reviewBackupAPI(w http.ResponseWriter, r *http.Request) {
	var input struct {
		ID      string `json:"id"`
		ETag    string `json:"etag"`
		Restore bool   `json:"restore"`
	}
	if json.NewDecoder(http.MaxBytesReader(w, r.Body, 4096)).Decode(&input) != nil || input.ID == "" || input.Restore != (input.ETag != "") {
		http.Error(w, "核验请求无效", 400)
		return
	}
	g.dav.controlMu.RLock()
	defer g.dav.controlMu.RUnlock()
	s := g.dav.currentService()
	if s == nil {
		http.Error(w, "请先启动原账号和根目录的 WebDAV 挂载", 409)
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 20*time.Second)
	defer cancel()
	row, err := s.reviewBackup(ctx, input.ID, input.ETag)
	if err != nil {
		http.Error(w, s.safeError(err), 409)
		return
	}
	respondJSON(w, 200, row)
}

func (s *davService) reviewBackup(ctx context.Context, id, approved string) (backupReview, error) {
	var row backupReview
	j := s.fs.overwrites
	r, ok := j.current(id)
	if !ok || !r.needsReview() {
		return row, errors.New("待核验记录已变化，请刷新")
	}
	var m *davMount
	for _, candidate := range s.fs.mountSnapshot() {
		if candidate.Writable && mountForOverwrite(candidate) == r.Mount {
			m = candidate
			break
		}
	}
	if m == nil {
		return row, errors.New("原账号和根目录未挂载")
	}
	o := &davOverwrite{mount: m, journal: j, record: r}
	ctx = context.WithValue(ctx, davRequestKey{}, &davRequestState{overwrite: o})
	target := "/" + m.Alias + r.Target.Path
	release, err := s.fs.reserveOnMounts(ctx, []*davMount{m}, []string{target, path.Join(path.Dir(target), r.Backup), path.Join(path.Dir(target), r.Partial)})
	if err != nil {
		return row, err
	}
	defer release()
	if current, ok := j.current(id); !ok || current != r {
		return row, errors.New("操作状态已变化，请刷新")
	}
	snap, err := o.targetSnapshot(ctx)
	if err != nil {
		return row, err
	}
	intact := snap.backup == nil && r.Original.identifies(snap.target) &&
		(r.Original.matches(snap.target) || r.Phase == overwriteRestoring && snap.target.FID != "")
	candidate := snap.backup
	if intact {
		candidate = snap.target
	}
	if snap.partial != nil || !intact && (snap.target != nil || r.Original.Proof.FID != "" || !r.Original.identifies(candidate) || candidate.FID == "") {
		return row, errors.New("原路径已被占用、存在暂存对象或备份身份无法核验，保留现场")
	}
	row = backupReview{ID: id, Target: target, Backup: r.Backup, Size: candidate.Size, ETag: candidate.Name + "|" + overwriteIdentity(*candidate).ETag, Intact: intact}
	if approved == "" {
		return row, nil
	}
	if approved != row.ETag {
		return row, errors.New("备份已变化，请重新核对")
	}
	unlock, err := lockMaintenancePaths(s.fs.locks, target, path.Join(path.Dir(target), r.Backup))
	if err != nil {
		return row, err
	}
	defer unlock()
	if intact {
		current, err := o.targetSnapshot(ctx)
		if err != nil || current.backup != nil || current.partial != nil || !sameObservedEntry(snap.target, current.target) {
			return row, errors.New("原目标已变化，请重新核对")
		}
		return row, j.remove(id)
	}
	if err := o.saveVerifiedBackup(snap, overwriteRestoring); err != nil {
		return row, err
	}
	defer s.fs.invalidate(m)
	return row, o.restoreBackup(ctx, snap)
}
