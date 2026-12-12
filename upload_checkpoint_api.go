package main

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
)

type activeCheckpoint struct {
	checkpoint *uploadCheckpoint
	cancel     context.CancelFunc
	retired    bool
}

var activeCheckpoints sync.Map

func readUploadCheckpoint(file string) (*uploadCheckpoint, error) {
	return readCheckpointFile(file, true)
}

// A valid manifest alone is enough to protect an unresolved path. Never
// mutate, retire or replay a checkpoint obtained without verifying its pages.
func readUploadHeader(file string) (*uploadCheckpoint, error) {
	return readCheckpointFile(file, false)
}

func readCheckpointFile(file string, loadPages bool) (*uploadCheckpoint, error) {
	f, err := os.Open(file)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	b, err := io.ReadAll(io.LimitReader(f, (5<<20)+1))
	if err != nil {
		return nil, err
	}
	if len(b) > 5<<20 {
		return nil, os.ErrInvalid
	}
	b, err = unprotectLocal(b)
	if err != nil {
		return nil, err
	}
	c := &uploadCheckpoint{file: file}
	if err = c.loadManifest(b, loadPages); err != nil {
		return nil, err
	}
	if filepath.Base(file) != c.data.Key+".bin" {
		return nil, os.ErrInvalid
	}
	c.restoreEntryMetadata()
	return c, nil
}

// A damaged page log does not invalidate its parent manifest or widen the
// startup path reservation. Show only evidence obtained while holding the lease.
func unreadableUploadRow(file, key string, err error) map[string]any {
	var pathError *os.PathError
	row := map[string]any{"id": key, "corrupt": true, "can_forget": !errors.As(err, &pathError)}
	if header, e := readUploadHeader(file); e == nil {
		row["target"], row["mode"], row["size"] = header.data.Target, header.data.Mode, header.data.Size
		row["state"] = "分片日志无法读取，请核对云端文件和暂存记录"
	} else if claim := loadUploadClaim(file, key); claim.Account != "" {
		row["target"], row["state"] = claim.Target, "记录无法读取，路径已保护，请核对云端原件及备份"
	} else {
		row["state"] = "记录无法定位，启动时会暂停联通写入，请核对云端文件和本地记录"
	}
	return row
}

func (g *guiApp) checkpointAPI(w http.ResponseWriter, r *http.Request) {
	dir := filepath.Join(g.data, "webdav-spool", "resume")
	if r.Method == "GET" {
		rows := []map[string]any{}
		entries, err := os.ReadDir(dir)
		if err != nil && !os.IsNotExist(err) {
			g.fail(w, err)
			return
		}
		for _, entry := range entries {
			if !entry.Type().IsRegular() || !strings.HasSuffix(entry.Name(), ".bin") {
				continue
			}
			key := strings.TrimSuffix(entry.Name(), ".bin")
			if !validOwnerID(key) {
				continue
			}
			file := filepath.Join(dir, entry.Name())
			var c *uploadCheckpoint
			active, ok := activeCheckpoints.Load(file)
			if ok {
				a := active.(*activeCheckpoint)
				c = a.checkpoint
				c.mu.Lock()
				if a.retired || c.closed || c.activity != a {
					c.mu.Unlock()
					continue
				}
			} else {
				lease, lockErr := acquireKeyLease(r.Context(), dir, key)
				if lockErr != nil {
					rows = append(rows, map[string]any{"id": key, "state": "任务正在准备或提交"})
					continue
				}
				c, err = readUploadCheckpoint(file)
				if err != nil {
					if !os.IsNotExist(err) {
						rows = append(rows, unreadableUploadRow(file, key, err))
					}
					_ = lease.Close()
					continue
				}
				_ = lease.Close()
			}
			state := "等待客户端重传并续传云端"
			if ok {
				state = "云端上传中"
			}
			if c.data.Uploaded != nil {
				state = "正文已上传，待提交核验"
			}
			if c.data.committedBackup() {
				state = "已提交，等待后台核验清理旧备份"
			}
			review := false
			if !ok && g.dav != nil && c.data.recoverableBackup() {
				if s := g.dav.currentService(); s != nil {
					if item, found := s.fs.pendingPUT.Load(key); found && item.(uploadClaim).conflict {
						review = true
						state = "云端身份或版本冲突，请核对后处理"
					}
				}
			}
			if c.data.Paused {
				state = "已暂停"
			}
			if c.data.Invalid && !c.data.Paused {
				state = "内容或会话已变化，等待完整重传重建"
			}
			var session struct{ PartSize int64 }
			_ = json.Unmarshal(c.data.Session, &session)
			var confirmed int64
			for index := range c.data.Parts {
				if index > 0 && session.PartSize > 0 {
					confirmed += max(int64(0), min(session.PartSize, c.data.Size-(index-1)*session.PartSize))
				}
			}
			rows = append(rows, map[string]any{"id": key, "target": c.data.Target, "provider": c.data.Provider, "size": c.data.Size, "confirmed": confirmed, "parts": len(c.data.Parts), "state": state, "updated": c.data.Updated, "paused": c.data.Paused, "mode": c.data.Mode, "review": review})
			if ok {
				c.mu.Unlock()
			}
		}
		respondJSON(w, 200, map[string]any{"tasks": rows, "legacy_backups": g.legacyBackups()})
		return
	}
	if r.Method != "POST" {
		http.Error(w, "POST required", 405)
		return
	}
	var input struct {
		ID       string `json:"id"`
		Action   string `json:"action"`
		Evidence string `json:"evidence"`
	}
	// On Windows, differently cased names can point to the same file but
	// different in-memory leases. Never mistake a key mismatch for corruption.
	if json.NewDecoder(io.LimitReader(r.Body, 4096)).Decode(&input) != nil || !validOwnerID(input.ID) || input.ID != strings.ToLower(input.ID) {
		http.Error(w, "invalid task", 400)
		return
	}
	if input.Action != "pause" && input.Action != "resume" && input.Action != "reset" && input.Action != "forget" && input.Action != "review" && input.Action != "archive" {
		http.Error(w, "invalid action", 400)
		return
	}
	file := filepath.Join(dir, input.ID+".bin")
	if value, ok := activeCheckpoints.Load(file); ok {
		a := value.(*activeCheckpoint)
		if input.Action != "pause" {
			respondJSON(w, 409, map[string]any{"error": "任务仍在上传，请先暂停并等待当前请求结束"})
			return
		}
		err := a.pause()
		if err != nil {
			if errors.Is(err, errCheckpointRetired) {
				respondJSON(w, 409, map[string]any{"error": err.Error()})
				return
			}
			g.fail(w, err)
			return
		}
		respondJSON(w, 200, map[string]any{"ok": true})
		return
	}
	lease, err := acquireKeyLease(r.Context(), dir, input.ID)
	if err != nil {
		respondJSON(w, 409, map[string]any{"error": "任务正在使用，请稍后重试"})
		return
	}
	defer lease.Close()
	if input.Action == "forget" {
		_, readErr := readUploadCheckpoint(file)
		var pathError *os.PathError
		if readErr == nil {
			respondJSON(w, 409, map[string]any{"error": "记录仍可读取，请使用放弃续传以清理关联正文"})
			return
		}
		if errors.As(readErr, &pathError) {
			g.fail(w, readErr)
			return
		}
		err = (&uploadCheckpoint{file: file}).removeFilesLocked()
	} else {
		var c *uploadCheckpoint
		c, err = readUploadCheckpoint(file)
		if err == nil {
			if input.Action == "review" || input.Action == "archive" || (input.Action == "reset" && c.data.recoverableBackup()) {
				info, e := g.manageUploadBackup(r.Context(), c, input.Action, input.Evidence)
				if e != nil {
					g.fail(w, e)
					return
				}
				respondJSON(w, 200, info)
				return
			} else if input.Action == "reset" {
				err = g.retireCheckpointCloud(r.Context(), c)
				if err == nil {
					err = c.discard()
				}
			} else {
				c.data.Paused = input.Action == "pause"
				err = c.saveLocked()
			}
		}
	}
	if err != nil {
		g.fail(w, err)
		return
	}
	if (input.Action == "forget" || input.Action == "reset") && g.dav != nil {
		if s := g.dav.currentService(); s != nil {
			s.fs.pendingPUT.Delete(input.ID)
		}
	}
	respondJSON(w, 200, map[string]any{"ok": true})
}
