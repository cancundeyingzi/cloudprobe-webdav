package main

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"os"
)

// Small tasks keep their v1 representation. For larger tasks the v2 manifest
// holds the last, unsealed batch and a durable prefix of a protected page log.
// A batch never contains body bytes. Each fingerprint is published before
// dispatch and every acknowledgement is published before releasing its RAM.
const (
	checkpointBatch    = 256
	maxCheckpointParts = 1 << 20 // 1 TiB at 1 MiB per part
	maxPageBytes       = 2 << 20
	maxCheckpointLog   = 512 << 20
)

type checkpointPageRef struct {
	Length int64             `json:"length"`
	Digest [sha256.Size]byte `json:"digest"`
}
type checkpointBatchData struct {
	Hashes map[int64]string `json:"hashes"`
	Parts  map[int64]string `json:"parts"`
}

func newCheckpointBatch() checkpointBatchData {
	return checkpointBatchData{Hashes: make(map[int64]string), Parts: make(map[int64]string)}
}

type checkpointPages struct {
	stage   string
	ref     checkpointPageRef
	pending checkpointBatchData
}
type checkpointManifest struct {
	uploadCheckpointData
	Pages *checkpointPageRef `json:"pages,omitempty"`
}

func validateCheckpointLayout(size, part int64) error {
	if size < 0 || part <= 0 {
		return os.ErrInvalid
	}
	if size > 0 && 1+(size-1)/part > maxCheckpointParts {
		return &davStatusError{Code: http.StatusRequestEntityTooLarge, Message: "上传分片数量超过续传记录上限，请增加分片大小"}
	}
	return nil
}

func (c *uploadCheckpoint) savePartLocked(index int64, hash bool) error {
	if index < 1 || index > maxCheckpointParts {
		return os.ErrInvalid
	}
	if c.pages == nil {
		return c.saveLocked()
	}
	var target map[int64]string
	if hash {
		target = c.pages.pending.Hashes
		target[index] = c.data.Hashes[index]
	} else {
		target = c.pages.pending.Parts
		target[index] = c.data.Parts[index]
	}
	if err := c.saveLocked(); err != nil {
		delete(target, index)
		return err
	}
	return nil
}

func (c *uploadCheckpoint) storeManifestLocked() error {
	v := checkpointManifest{uploadCheckpointData: c.data}
	pages := c.pages
	if pages != nil && pages.stage != v.Stage {
		if len(v.Parts)+len(v.Hashes) != 0 {
			return errors.New("切换上传会话前未清空旧分片记录")
		}
		pages = nil
	}
	count := len(v.Parts) + len(v.Hashes)
	if pages == nil && count >= checkpointBatch {
		// Existing v1 records can already contain many complete batches.
		pages = &checkpointPages{stage: v.Stage, pending: checkpointBatchData{Parts: v.Parts, Hashes: v.Hashes}}
	}
	if pages != nil {
		next := *pages
		if len(next.pending.Hashes)+len(next.pending.Parts) >= checkpointBatch {
			if err := next.seal(c.file); err != nil {
				return err
			}
		}
		pages = &next
		v.Version = 2
		v.Pages = &next.ref
		v.Parts, v.Hashes = next.pending.Parts, next.pending.Hashes
	}
	b, err := json.Marshal(v)
	if err != nil {
		return err
	}
	if len(b) > 4<<20 {
		return errors.New("上传续传记录超过容量上限")
	}
	b, err = protectLocal(b)
	if err != nil {
		return err
	}
	if err := c.saveUploadClaim(); err != nil {
		return err
	}
	if err := writePrivateBytes(c.file, b); err != nil {
		return err
	}
	if c.pages != nil && pages == nil {
		// The new v1 manifest no longer references this generation.
		_ = os.Remove(c.file + ".parts")
	}
	c.pages = pages
	return nil
}

func (r *checkpointPageRef) include(page []byte) {
	h := sha256.New()
	h.Write(r.Digest[:])
	h.Write(page)
	copy(r.Digest[:], h.Sum(nil))
	r.Length += 4 + int64(len(page))
}

// Append to the last committed offset. A process exit between syncing a
// page and replacing its manifest leaves an ignored suffix, not a partial ACK.
func (p *checkpointPages) seal(file string) error {
	name := file + ".parts"
	flags := os.O_WRONLY
	if p.ref.Length == 0 {
		if err := os.Remove(name); err != nil && !os.IsNotExist(err) {
			return err
		}
		flags |= os.O_CREATE | os.O_EXCL
	} else if info, err := os.Lstat(name); err != nil || !info.Mode().IsRegular() || info.Size() < p.ref.Length {
		return errors.New("续传分片日志丢失或截断")
	}
	f, err := os.OpenFile(name, flags, 0600)
	if err != nil {
		return err
	}
	defer f.Close()
	if err := f.Truncate(p.ref.Length); err != nil {
		return err
	}
	if _, err = f.Seek(p.ref.Length, io.SeekStart); err != nil {
		return err
	}
	batch := newCheckpointBatch()
	flush := func() error {
		if len(batch.Hashes)+len(batch.Parts) < checkpointBatch {
			return nil
		}
		body, err := json.Marshal(batch)
		if err != nil {
			return err
		}
		body, err = protectLocal(body)
		if err != nil {
			return err
		}
		if len(body) > maxPageBytes || p.ref.Length+int64(len(body))+4 > maxCheckpointLog {
			return errors.New("上传分片日志超出安全容量")
		}
		if err = binary.Write(f, binary.LittleEndian, uint32(len(body))); err != nil {
			return err
		}
		if _, err = f.Write(body); err != nil {
			return err
		}
		p.ref.include(body)
		batch = newCheckpointBatch()
		return nil
	}
	for index, hash := range p.pending.Hashes {
		batch.Hashes[index] = hash
		if err := flush(); err != nil {
			return err
		}
	}
	for index, tag := range p.pending.Parts {
		batch.Parts[index] = tag
		if err := flush(); err != nil {
			return err
		}
	}
	if err := f.Sync(); err != nil {
		return err
	}
	p.pending = batch
	return nil
}

func mergeCheckpointBatch(dst, src map[int64]string) error {
	for i, v := range src {
		if _, found := dst[i]; found || i < 1 || i > maxCheckpointParts {
			return os.ErrInvalid
		}
		dst[i] = v
	}
	return nil
}

// Only a missing manifest permits a new upload. Preserve transient path
// errors for the management API, which must not offer to discard them.
func checkpointPageError(err error) error {
	if os.IsNotExist(err) {
		return errors.New("续传分片日志缺失，保留原记录")
	}
	return err
}

func (c *uploadCheckpoint) loadManifest(body []byte, loadPages bool) error {
	var v checkpointManifest
	if err := json.Unmarshal(body, &v); err != nil {
		return err
	}
	if v.Parts == nil || v.Version != 1 && v.Version != 2 || (v.Version == 2) != (v.Pages != nil) {
		return os.ErrInvalid
	}
	c.data = v.uploadCheckpointData
	if v.Version == 1 {
		return nil
	}
	ref := v.Pages
	if ref.Length <= 0 || ref.Length > maxCheckpointLog || v.Hashes == nil || len(v.Hashes)+len(v.Parts) >= checkpointBatch {
		return os.ErrInvalid
	}
	c.pages = &checkpointPages{stage: v.Stage, ref: *ref, pending: checkpointBatchData{Hashes: v.Hashes, Parts: v.Parts}}
	if !loadPages {
		return nil
	}
	name := c.file + ".parts"
	info, err := os.Lstat(name)
	if err != nil {
		return checkpointPageError(err)
	}
	if !info.Mode().IsRegular() || info.Size() < ref.Length {
		return errors.New("续传分片日志损坏")
	}
	f, err := os.Open(name)
	if err != nil {
		return checkpointPageError(err)
	}
	defer f.Close()
	var seen checkpointPageRef
	all := newCheckpointBatch()
	for seen.Length < ref.Length {
		var length uint32
		if err = binary.Read(f, binary.LittleEndian, &length); err != nil {
			return err
		}
		if length == 0 || length > maxPageBytes || seen.Length+4+int64(length) > ref.Length {
			return os.ErrInvalid
		}
		page := make([]byte, length)
		if _, err = io.ReadFull(f, page); err != nil {
			return err
		}
		seen.include(page)
		plain, err := unprotectLocal(page)
		if err != nil {
			return err
		}
		var batch checkpointBatchData
		if json.Unmarshal(plain, &batch) != nil || len(batch.Parts)+len(batch.Hashes) != checkpointBatch {
			return os.ErrInvalid
		}
		if err := mergeCheckpointBatch(all.Hashes, batch.Hashes); err != nil {
			return err
		}
		if err := mergeCheckpointBatch(all.Parts, batch.Parts); err != nil {
			return err
		}
	}
	if seen != *ref {
		return errors.New("续传分片日志校验不匹配，保留记录")
	}
	if err := mergeCheckpointBatch(all.Hashes, v.Hashes); err != nil {
		return err
	}
	if err := mergeCheckpointBatch(all.Parts, v.Parts); err != nil {
		return err
	}
	c.data.Version = 1
	c.data.Parts, c.data.Hashes = all.Parts, all.Hashes
	return nil
}
