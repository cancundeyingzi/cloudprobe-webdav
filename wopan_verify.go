package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"time"
)

// A successful upload normally returns the FID used for download. Only a
// positive acknowledgement may fall back to byte verification when it omits
// that FID. A refusal or an interrupted request never enters this function.
func (d *wopanDAVDrive) verifyUploaded(ctx context.Context, parent, name string, size int64, fid string, source io.ReaderAt) (entry davEntry, err error) {
	finish := logPhase(ctx, "上传目录核验", d.source(), "核对唯一临时文件及上传回执，缺少 FID 时逐片校验内容")
	defer func() { finish(err) }()
	// Acknowledged parts can take several seconds to become visible. Poll
	// only a missing name. A conflicting identity is never retried as a miss.
	for attempt := 0; attempt < 9; attempt++ {
		entries, e := d.List(directoryLogContext(ctx), parent)
		if e != nil {
			return davEntry{}, e
		}
		candidate, e := uniqueNamedEntry(entries, name)
		if e != nil {
			return davEntry{}, e
		}
		if candidate == nil {
			if attempt < 8 {
				if e = davWait(ctx, min(200*time.Millisecond<<attempt, 2*time.Second)); e != nil {
					return davEntry{}, e
				}
			}
			continue
		}
		if candidate.Directory || !nativeOverwriteID(candidate.ID) || candidate.Size != size || candidate.FID == "" {
			return davEntry{}, errors.New("联通临时对象的身份或大小无法核验，未提交")
		}
		if fid != "" {
			if candidate.FID != fid {
				return davEntry{}, errors.New("联通临时文件与上传回执 FID 不符，未提交")
			}
			return *candidate, nil
		}
		if e = d.verifyStagedBytes(ctx, *candidate, source); e != nil {
			return davEntry{}, fmt.Errorf("联通未返回上传 FID，内容核验失败，未提交：%w", e)
		}
		current, e := d.List(directoryLogContext(ctx), parent)
		if e != nil {
			return davEntry{}, e
		}
		checked, e := uniqueNamedEntry(current, name)
		if e != nil || checked == nil || !sameCheckpointObject(*candidate, *checked) {
			return davEntry{}, errors.New("内容核验期间联通临时对象发生变化，未提交")
		}
		return *checked, nil
	}
	return davEntry{}, errors.New("联通未返回可核验的临时文件，保留上传进度")
}

func (d *wopanDAVDrive) verifyStagedBytes(ctx context.Context, entry davEntry, source io.ReaderAt) error {
	// The client may have already released every RAM buffer. Check the hashes
	// recorded before the original part requests, never a second local spool.
	check, cancel := context.WithTimeout(ctx, 10*time.Minute)
	defer cancel()
	reader := newTransferReader(check, &davMount{drive: d, Provider: "wopan"}, entry, transfersFrom(ctx))
	reader.parallel = false
	defer reader.Close()
	return matchWopanUpload(check, reader, source, entry.Size)
}

func matchWopanUpload(ctx context.Context, remote io.Reader, source io.ReaderAt, size int64) error {
	if source == nil || size <= 0 {
		return errors.New("缺少原始上传内容")
	}
	partSize := size
	memory, isMemory := source.(*memoryUploadSource)
	if isMemory {
		partSize = memory.partSize
	}
	if partSize <= 0 {
		return errors.New("分片布局无效")
	}
	buf := make([]byte, 64<<10)
	digest := func(r io.Reader, n int64) (string, error) {
		h := sha256.New()
		read, err := io.CopyBuffer(h, contextReader{ctx, io.LimitReader(r, n)}, buf)
		if err != nil {
			return "", err
		}
		if read != n {
			return "", io.ErrUnexpectedEOF
		}
		return hex.EncodeToString(h.Sum(nil)), nil
	}
	for off := int64(0); off < size; off += partSize {
		n := min(size-off, partSize)
		var want string
		if isMemory {
			var ok bool
			want, ok = checkpointFrom(ctx).partHash(1 + off/partSize)
			if !ok {
				return errors.New("原上传分片指纹不可用")
			}
		} else {
			var err error
			want, err = digest(io.NewSectionReader(source, off, n), n)
			if err != nil {
				return err
			}
		}
		got, err := digest(remote, n)
		if err != nil {
			return err
		}
		if got != want {
			return errors.New("临时对象与原始上传内容不一致")
		}
	}
	var extra [1]byte
	if n, err := io.ReadFull(remote, extra[:]); n != 0 || err != io.EOF {
		return errors.New("未确认临时文件正文结束")
	}
	return nil
}
