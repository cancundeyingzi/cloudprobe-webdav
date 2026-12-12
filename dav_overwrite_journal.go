package main

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path"
	"path/filepath"
	"strings"
	"sync"
)

const (
	maxOverwriteRecords = 256
	maxOverwriteRecord  = 64 << 10

	overwritePrepared   = "prepared"
	overwriteBackedUp   = "backed_up"
	overwritePublishing = "publishing"
	overwriteMoving     = "moving"
	overwriteReturning  = "returning"
	overwriteCommitted  = "committed"
	overwriteRestoring  = "restoring"

	// Only committed replacements have a deletion step. Older records
	// have no marker and may already have dispatched the removal.
	backupDeletePending = "pending"
	backupDeleteIntent  = "intent"
)

type overwriteMount struct {
	Provider string `json:"provider"`
	Account  string `json:"account"`
	Root     string `json:"root"`
}

func mountForOverwrite(m *davMount) overwriteMount {
	return overwriteMount{Provider: m.Provider, Account: m.Identity, Root: m.Root}
}

type overwriteLocation struct {
	Path   string `json:"path"`
	Parent string `json:"parent"`
}

type overwriteObject struct {
	ID        string      `json:"id"`
	ETag      string      `json:"etag"`
	Directory bool        `json:"directory,omitempty"`
	Proof     renameProof `json:"rename_proof,omitzero"`
}

type overwriteRecord struct {
	Version      int               `json:"version"`
	ID           string            `json:"id"`
	Mount        overwriteMount    `json:"mount"`
	Method       string            `json:"method"`
	Channel      cloudChannelID    `json:"channel,omitempty"`
	Phase        string            `json:"phase"`
	Source       overwriteLocation `json:"source"`
	Target       overwriteLocation `json:"target"`
	From         overwriteObject   `json:"source_object"`
	SourceTree   string            `json:"source_tree,omitempty"`
	Intermediate overwriteObject   `json:"intermediate_object,omitzero"`
	NewMove      bool              `json:"new_move,omitempty"`  // A two-step MOVE into a previously vacant path.
	Uncertain    bool              `json:"uncertain,omitempty"` // An issued request returned without a definite outcome.
	Original     overwriteObject   `json:"original_object"`
	Result       overwriteObject   `json:"result_object"`
	ResultTree   string            `json:"result_tree,omitempty"`
	Stage        string            `json:"stage_name,omitempty"`
	Backup       string            `json:"backup_name"`
	BackupTree   string            `json:"backup_tree,omitempty"`
	BackupDelete string            `json:"backup_delete,omitempty"`
	Partial      string            `json:"partial_name"`
}

func overwriteNames(id, target string) (backup, partial string) {
	suffix := id + path.Ext(target)
	return "CloudProbe-backup-" + suffix, "CloudProbe-partial-" + suffix
}

func (r overwriteRecord) validate(id string) error {
	_, hexErr := hex.DecodeString(id)
	if r.Version != 1 || len(id) != 40 || hexErr != nil || id != r.ID {
		return errors.New("版本或操作 ID 无效")
	}
	if r.Mount.Provider == "" || r.Mount.Account == "" || r.Mount.Root == "" || (r.Method != "COPY" && r.Method != "MOVE") {
		return errors.New("挂载身份或操作类型无效")
	}
	for _, loc := range []overwriteLocation{r.Source, r.Target} {
		clean, err := davPath(loc.Path)
		if err != nil || clean == "/" || clean != loc.Path || loc.Parent == "" {
			return errors.New("云端路径或父目录无效")
		}
	}
	backup, partial := overwriteNames(id, r.Target.Path)
	if r.Backup != backup || r.Partial != partial || pathsOverlap(r.Source.Path, r.Target.Path) ||
		r.From.ID == "" || r.From.ETag == "" {
		return errors.New("源目标身份或备份名称无效")
	}
	if r.NewMove {
		if r.intermediatePath() == "" || r.Original != (overwriteObject{}) || r.Phase != overwriteMoving && r.Phase != overwriteReturning && r.Phase != overwriteCommitted {
			return errors.New("无覆盖跨目录移动记录无效")
		}
	} else if !nativeOverwriteID(r.Original.ID) || r.Original.ETag == "" {
		return errors.New("原对象身份缺失")
	}
	if r.Intermediate.ID != "" && (r.intermediatePath() == "" || r.Intermediate.ID != r.From.ID || r.Intermediate.Directory != r.From.Directory || r.Intermediate.ETag == "") {
		return errors.New("移动中间对象身份无效")
	}
	if r.Stage != "" && (r.Method != "COPY" || r.Result.Directory || !validCopyChildName(r.Stage) || !strings.HasPrefix(r.Stage, "CloudProbe-upload-") || r.Stage == path.Base(r.Target.Path)) {
		return errors.New("文件复制暂存名称无效")
	}
	if r.ResultTree != "" {
		if b, e := hex.DecodeString(r.ResultTree); e != nil || len(b) != 32 || r.Method != "COPY" || !r.Result.Directory {
			return errors.New("复制目标子树摘要无效")
		}
	}
	if !nativeOverwriteID(r.Target.Parent) || r.Method == "MOVE" && (!nativeOverwriteID(r.From.ID) || !nativeOverwriteID(r.Source.Parent)) {
		return errors.New("MOVE 源对象缺少原生身份")
	}
	if r.Result.ID != "" && (!nativeOverwriteID(r.Result.ID) || r.Result.ETag == "" || r.Result.ID == r.Original.ID) {
		return errors.New("写入结果身份无效")
	}
	if r.Original.Directory {
		if decoded, err := hex.DecodeString(r.BackupTree); err != nil || len(decoded) != 32 {
			return errors.New("备份目录缺少子树核验记录")
		}
	}
	if r.BackupDelete != "" && (r.NewMove || r.Phase != overwriteCommitted || r.BackupDelete != backupDeletePending && r.BackupDelete != backupDeleteIntent) {
		return errors.New("备份删除状态无效")
	}
	if r.SourceTree != "" {
		if decoded, err := hex.DecodeString(r.SourceTree); r.Method != "MOVE" || !r.From.Directory || err != nil || len(decoded) != 32 {
			return errors.New("MOVE 源目录的子树核验记录无效")
		}
	}
	switch r.Phase {
	case overwritePrepared, overwriteBackedUp, overwriteRestoring:
	case overwriteMoving:
		if r.Method != "MOVE" {
			return errors.New("移动阶段无效")
		}
	case overwriteReturning:
		if r.intermediatePath() == "" || r.Intermediate.ID == "" {
			return errors.New("中间路径恢复阶段无效")
		}
	case overwritePublishing:
		if r.Method != "COPY" || r.Result.ID == "" {
			return errors.New("复制提交阶段无效")
		}
	case overwriteCommitted:
		if r.Result.ID == "" {
			return errors.New("已提交记录缺少结果身份")
		}
	default:
		return errors.New("覆盖恢复阶段无效")
	}
	return nil
}

func (f *davFS) checkPendingOverwrites(ctx context.Context, mounts []*davMount, targets []string) error {
	j := f.overwrites
	if j == nil {
		return nil
	}
	if j.loadErr != nil {
		return davLocalError(ctx, http.StatusServiceUnavailable, "覆盖恢复记录无法读取，已暂停写入："+j.loadErr.Error())
	}
	owner := ""
	if state := davState(ctx); state != nil && state.overwrite != nil {
		owner = state.overwrite.record.ID
	}
	for _, name := range targets {
		clean, _ := davPath(name)
		for _, m := range mounts {
			if rel, ok := relativeDAVPath(m, clean); ok {
				if id := j.conflict(mountForOverwrite(m), rel, owner); id != "" {
					return davLocalError(ctx, http.StatusLocked, "路径有待核验的覆盖操作 "+id+"，请查看运行日志")
				}
				break
			}
		}
	}
	return nil
}

type overwriteJournal struct {
	dir          string
	loadErr      error
	reservations davReservations
	mu           sync.Mutex
	records      map[string]overwriteRecord
}

func openOverwriteJournal(dir string) *overwriteJournal {
	j := &overwriteJournal{dir: dir, records: make(map[string]overwriteRecord)}
	j.loadErr = j.load()
	return j
}

func (j *overwriteJournal) load() error {
	info, err := os.Lstat(j.dir)
	if os.IsNotExist(err) {
		return nil
	}
	if err != nil {
		return err
	}
	if !info.IsDir() {
		return errors.New("覆盖恢复目录必须是普通目录")
	}
	root, err := os.OpenRoot(j.dir)
	if err != nil {
		return err
	}
	defer root.Close()
	files, err := os.ReadDir(j.dir)
	if err != nil {
		return err
	}
	for _, entry := range files {
		id, isRecord := strings.CutSuffix(entry.Name(), ".json")
		if !isRecord {
			continue
		}
		if !entry.Type().IsRegular() || len(j.records) == maxOverwriteRecords {
			return fmt.Errorf("无法读取覆盖恢复记录 %s 或记录数量超过上限", entry.Name())
		}
		file, err := root.Open(entry.Name())
		if err != nil {
			return err
		}
		data, err := io.ReadAll(io.LimitReader(file, maxOverwriteRecord+1))
		file.Close()
		if err != nil {
			return err
		}
		var r overwriteRecord
		if len(data) > maxOverwriteRecord || json.Unmarshal(data, &r) != nil {
			return fmt.Errorf("覆盖恢复记录 %s 损坏或超过大小上限", entry.Name())
		}
		if err := r.validate(id); err != nil {
			return fmt.Errorf("覆盖恢复记录 %s：%w", entry.Name(), err)
		}
		j.records[id] = r
	}
	return nil
}

func (j *overwriteJournal) save(r overwriteRecord, create bool) error {
	if j == nil {
		return nil
	}
	if j.loadErr != nil {
		return j.loadErr
	}
	if err := r.validate(r.ID); err != nil {
		return err
	}
	data, err := json.Marshal(r)
	if err != nil {
		return err
	}
	if len(data) > maxOverwriteRecord {
		return errors.New("覆盖恢复记录超过大小上限")
	}
	j.mu.Lock()
	defer j.mu.Unlock()
	if _, exists := j.records[r.ID]; exists == create {
		return errors.New("覆盖操作 ID 已存在或原记录缺失")
	}
	if create && len(j.records) >= maxOverwriteRecords {
		return errors.New("未完成的覆盖恢复记录达到上限")
	}
	if err := writePrivateBytes(filepath.Join(j.dir, r.ID+".json"), data); err != nil {
		return err
	}
	j.records[r.ID] = r
	return nil
}

func (j *overwriteJournal) remove(id string) error {
	if j == nil {
		return nil
	}
	j.mu.Lock()
	defer j.mu.Unlock()
	if err := os.Remove(filepath.Join(j.dir, id+".json")); err != nil && !os.IsNotExist(err) {
		return err
	}
	delete(j.records, id)
	return nil
}

func (j *overwriteJournal) pending() []overwriteRecord {
	j.mu.Lock()
	defer j.mu.Unlock()
	records := make([]overwriteRecord, 0, len(j.records))
	for _, r := range j.records {
		records = append(records, r)
	}
	return records
}

func (j *overwriteJournal) current(id string) (overwriteRecord, bool) {
	j.mu.Lock()
	defer j.mu.Unlock()
	r, ok := j.records[id]
	return r, ok
}

// Wopan renames inside the source folder before changing its parent. Derive
// this extra location for both new transactions and older interrupted moves.
func wopanMoveIntermediate(source, target string) string {
	if path.Dir(source) == path.Dir(target) || path.Base(source) == path.Base(target) {
		return ""
	}
	return path.Join(path.Dir(source), path.Base(target))
}

func (r overwriteRecord) intermediatePath() string {
	if r.Method != "MOVE" || r.Mount.Provider != "wopan" {
		return ""
	}
	return wopanMoveIntermediate(r.Source.Path, r.Target.Path)
}

func (r overwriteRecord) paths() []string {
	parent := path.Dir(r.Target.Path)
	names := []string{r.Source.Path, r.Target.Path}
	if !r.NewMove {
		names = append(names, path.Join(parent, r.Backup), path.Join(parent, r.Partial))
	}
	if r.Stage != "" {
		names = append(names, path.Join(parent, r.Stage))
	}
	if mid := r.intermediatePath(); mid != "" {
		names = append(names, mid)
	}
	return names
}

func (r overwriteRecord) mountedPaths(m *davMount) []string {
	names := r.paths()
	for i := range names {
		names[i] = "/" + m.Alias + names[i]
	}
	return names
}

func (r overwriteRecord) writePaths(names []string) []string {
	if r.Method == "COPY" {
		return names[1:]
	}
	return names
}

func (j *overwriteJournal) conflict(m overwriteMount, target, owner string) string {
	j.mu.Lock()
	defer j.mu.Unlock()
	for _, r := range j.records {
		if r.ID == owner || m.Account != r.Mount.Account || m.Provider != r.Mount.Provider {
			continue
		}
		if m.Root != r.Mount.Root {
			return r.ID // A different root cannot establish disjoint paths.
		}
		for _, name := range r.paths() {
			if pathsOverlap(name, target) {
				return r.ID
			}
		}
	}
	return ""
}
