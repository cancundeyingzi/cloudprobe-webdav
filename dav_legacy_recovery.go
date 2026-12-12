package main

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
)

// A crash can leave a prepared intent before dispatch. Old intents may
// also lack a FID. Never remove a cloud object during manual review.
func (r overwriteRecord) needsReview() bool {
	if r.unfinishedDispatch() || r.Phase == overwriteCommitted && !r.NewMove {
		return true
	}
	reviewable := r.Phase == overwritePrepared || r.Phase == overwriteRestoring && r.Original.Proof.FID == ""
	return r.Mount.Provider == "wopan" && reviewable && r.Result.ID == "" && r.Channel == ""
}

type backupReview struct {
	ID        string `json:"id"`
	Target    string `json:"target"`
	Backup    string `json:"backup"`
	Size      int64  `json:"size"`
	ETag      string `json:"etag"`
	Intact    bool   `json:"intact"`
	Action    string `json:"action,omitempty"`
	Source    string `json:"source,omitempty"`
	Temporary string `json:"temporary,omitempty"`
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
				row := backupReview{ID: r.ID, Target: "/" + m.Alias + r.Target.Path}
				if !r.NewMove {
					row.Backup = r.Backup
				}
				rows = append(rows, row)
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
	// Join this review to the listener lifecycle, without holding controlMu
	// during a remote tree scan. Closing the listener cancels both phases.
	g.dav.mu.Lock()
	run := g.dav.run
	if run == nil || run.server == nil || run.ctx == nil || run.ctx.Err() != nil {
		g.dav.mu.Unlock()
		http.Error(w, "请先启动原账号和根目录的 WebDAV 挂载", 409)
		return
	}
	s, ok := run.server.Handler.(*davService)
	if !ok {
		g.dav.mu.Unlock()
		http.Error(w, "挂载服务不可用", 409)
		return
	}
	run.recovery.Add(1)
	g.dav.mu.Unlock()
	defer run.recovery.Done()
	ctx, cancel := context.WithTimeout(r.Context(), 5*overwriteTreeTimeout+overwriteCheckTimeout)
	defer cancel()
	stop := context.AfterFunc(run.ctx, cancel)
	defer stop()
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
	if j == nil {
		return row, errors.New("覆盖恢复未启用")
	}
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
	if err := o.bindChannel(false); err != nil {
		return row, err
	}
	ctx = o.channelContext(ctx)
	ctx = context.WithValue(ctx, davRequestKey{}, &davRequestState{overwrite: o})
	target := "/" + m.Alias + r.Target.Path
	names := r.mountedPaths(m)
	release, err := s.fs.reserveOnMounts(ctx, []*davMount{m}, names)
	if err != nil {
		return row, err
	}
	defer release()
	if current, ok := j.current(id); !ok || current != r {
		return row, errors.New("操作状态已变化，请刷新")
	}
	if approved != "" {
		unlock, err := lockRecoveryPaths(s.fs.locks, r.writePaths(names)...)
		if err != nil {
			return row, err
		}
		defer unlock()
		defer s.fs.invalidate(m)
	}
	snap, err := o.targetSnapshot(ctx)
	if err != nil {
		return row, err
	}
	row = backupReview{ID: id, Target: target, Backup: r.Backup, Source: "/" + m.Alias + r.Source.Path}
	if r.NewMove {
		row.Backup = ""
	}
	if r.Phase == overwriteCommitted {
		return o.reviewCommitted(ctx, row, snap, approved)
	}
	if r.unfinishedDispatch() {
		if r.Method == "COPY" && (r.Result.Directory && r.ResultTree == "" || !r.Result.Directory && r.Stage == "") ||
			r.Method == "MOVE" && r.From.Directory && r.SourceTree == "" {
			return o.reviewLegacyDispatch(ctx, row, snap, approved)
		}
		row.Action = "rollback"
		entry, err := o.pendingEntry(ctx, snap)
		if err != nil {
			return row, err
		}
		row.Temporary = entry.Name
		row.ETag = reviewEvidence(r, snap, reviewToken(entry))
		if approved == "" {
			return row, nil
		}
		if approved != row.ETag {
			return row, errors.New("移动源、暂存或备份发生变化，请重新核对")
		}
		return row, o.restorePending(ctx, snap, entry)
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
	if candidate.Directory {
		if _, err := o.verifyOriginal(ctx, snap, candidate); err != nil {
			return row, err
		}
	}
	row.Size, row.ETag, row.Intact = candidate.Size, reviewEvidence(r, snap, reviewToken(candidate)), intact
	if approved == "" {
		return row, nil
	}
	if approved != row.ETag {
		return row, errors.New("备份已变化，请重新核对")
	}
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
	return row, o.restoreBackup(ctx, snap)
}

// Review of a confirmed publication never issues a cloud mutation. Even a
// missing backup must be included in the evidence presented for confirmation.
func (o *davOverwrite) reviewCommitted(ctx context.Context, row backupReview, snap overwriteSnapshot, approved string) (backupReview, error) {
	r := o.record
	if !r.Result.identifies(snap.target) || snap.partial != nil || snap.stage != nil ||
		snap.backup != nil && !r.Original.identifies(snap.backup) {
		return row, errors.New("目标、暂存或原备份身份无法核验，保留记录")
	}
	row.Action = "retain"
	if snap.backup == nil {
		row.Action = "retain-missing"
	}
	var trees [2]string
	for i, item := range []*davEntry{snap.target, snap.backup} {
		if item != nil && item.Directory {
			version, err := overwriteTreeVersion(ctx, o.mount.drive, item.ID)
			if err != nil {
				return row, err
			}
			trees[i] = version
		}
	}
	current, err := o.targetSnapshot(ctx)
	if err != nil || !snap.sameAs(current) {
		return row, errors.New("核验期间目标或备份发生变化，保留记录")
	}
	row.ETag = reviewEvidence(r, snap, r.BackupDelete+"|"+trees[0]+"|"+trees[1])
	if approved == "" {
		return row, nil
	}
	if row.ETag != approved {
		return row, errors.New("目标或备份已变化，请重新核对")
	}
	return row, o.journal.remove(r.ID)
}

// Older journals did not identify the staged file or the source subtree.
// With explicit approval only the confirmed old backup may be renamed.
// Do not publish, remove or move any unverified staging object.
func (o *davOverwrite) reviewLegacyDispatch(ctx context.Context, row backupReview, snap overwriteSnapshot, approved string) (backupReview, error) {
	r := o.record
	if r.NewMove || snap.target != nil || !r.backupReady(snap.backup) {
		return row, errors.New("原路径或备份身份无法核验")
	}
	if _, err := o.verifyOriginal(ctx, snap, snap.backup); err != nil {
		return row, err
	}
	var tree string
	var err error
	if r.Method == "MOVE" {
		src, mid, e := o.sourceEntries(ctx)
		if e != nil || mid != nil || !r.From.matches(src) {
			return row, errors.New("旧记录无法核验移动源，请保留所有对象")
		}
		tree, err = overwriteTreeVersion(ctx, o.mount.drive, src.ID)
	} else if snap.partial != nil {
		if !r.Result.Directory || !r.Result.identifies(snap.partial) {
			return row, errors.New("暂存目录身份不符")
		}
		tree, err = overwriteTreeVersion(ctx, o.mount.drive, snap.partial.ID)
		row.Temporary = snap.partial.Name
	}
	if err != nil {
		return row, err
	}
	row.Action = "restore-only"
	row.ETag = reviewEvidence(r, snap, tree)
	if approved == "" {
		return row, nil
	}
	if approved != row.ETag {
		return row, errors.New("目录或备份已变化，请重新核对")
	}
	return row, o.restoreBackup(ctx, snap)
}

func reviewEvidence(r overwriteRecord, s overwriteSnapshot, extra string) string {
	objects := []string{r.ID, r.Phase, extra}
	for _, entry := range []*davEntry{s.target, s.backup, s.partial, s.stage} {
		item := ""
		if entry != nil {
			item = reviewToken(entry)
		}
		objects = append(objects, item)
	}
	b, _ := json.Marshal(objects)
	return fmt.Sprintf("%x", sha256.Sum256(b))
}
