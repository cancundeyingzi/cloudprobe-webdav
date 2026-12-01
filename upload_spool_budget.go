package main

import (
	"context"
	"errors"
	"fmt"
	"math"
	"net/http"
	"os"
	"path/filepath"
	"sync"
)

// A single GUI instance owns each data directory. The budget is shared by
// successive WebDAV listeners, including any canceled writes still unwinding.
type spoolBudget struct {
	dir       string
	available func(string) (int64, error)
	mu        sync.Mutex
	active    map[string]struct{}
	limit     int64
	minFree   int64
	retained  int64 // Bodies without an active reservation.
	reserved  int64 // Full commitments, including bytes already written.
	unwritten int64 // Commitments that are not yet reflected in free space.
}

type spoolReservation struct {
	budget   *spoolBudget
	name     string
	capacity int64
	size     int64
	checked  int64
}

func (b *spoolBudget) configure(limit, minFree int64) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.limit, b.minFree = limit, minFree
	return b.recount()
}

func (b *spoolBudget) recount() error {
	entries, err := os.ReadDir(b.dir)
	if err != nil && !os.IsNotExist(err) {
		return err
	}
	var size int64
	for _, entry := range entries {
		if !validSpoolName(entry.Name()) || !entry.Type().IsRegular() {
			continue
		}
		if _, busy := b.active[entry.Name()]; busy {
			continue
		}
		info, err := entry.Info()
		if os.IsNotExist(err) {
			continue // A cleanup request removed the body during the scan.
		}
		if err != nil {
			return err
		}
		if info.Mode().IsRegular() {
			size += min(info.Size(), math.MaxInt64-size)
		}
	}
	b.retained = size
	return nil
}

func (b *spoolBudget) reserve(size int64) (*spoolReservation, error) {
	if b == nil {
		return nil, nil
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if err := b.recount(); err != nil {
		return nil, &davStatusError{Code: http.StatusInsufficientStorage, Message: "无法核对磁盘暂存文件：" + err.Error(), Err: err}
	}
	size = max(0, size)
	if err := b.add(size); err != nil {
		return nil, err
	}
	return &spoolReservation{budget: b, capacity: size, checked: min(size, 8<<20)}, nil
}

func (b *spoolBudget) add(size int64) error {
	if !b.fits(size) {
		return &davStatusError{Code: http.StatusInsufficientStorage, Message: "磁盘暂存达到总量上限，请等待其他传输完成或清理残留正文"}
	}
	if err := b.checkSpace(size); err != nil {
		return err
	}
	b.reserved += size
	b.unwritten += size
	return nil
}

func (b *spoolBudget) fits(size int64) bool {
	return b.retained <= b.limit && b.reserved <= b.limit-b.retained && size <= b.limit-b.retained-b.reserved
}

func (b *spoolBudget) checkSpace(size int64) error {
	free, err := b.available(b.dir)
	if err != nil {
		return &davStatusError{Code: http.StatusInsufficientStorage, Message: "无法查询磁盘暂存卷的可用空间：" + err.Error(), Err: err}
	}
	if size > free-b.minFree-b.unwritten {
		return &davStatusError{Code: http.StatusInsufficientStorage, Message: "磁盘暂存卷可用空间不足，需要保留配置的剩余空间"}
	}
	return nil
}

func (r *spoolReservation) bind(name string) {
	if r == nil {
		return
	}
	b := r.budget
	b.mu.Lock()
	defer b.mu.Unlock()
	r.name = name
	if b.active == nil {
		b.active = make(map[string]struct{})
	}
	b.active[name] = struct{}{}
}

func (r *spoolReservation) ensure(end int64) error {
	if r == nil || end <= r.checked {
		return nil
	}
	b := r.budget
	b.mu.Lock()
	defer b.mu.Unlock()
	if end > r.capacity {
		growth := end - r.capacity
		if b.retained != 0 && !b.fits(growth) {
			if err := b.recount(); err != nil {
				return &davStatusError{Code: http.StatusInsufficientStorage, Message: "无法核对磁盘暂存文件：" + err.Error(), Err: err}
			}
		}
		if err := b.add(growth); err != nil {
			return err
		}
		r.capacity = end
	} else if err := b.checkSpace(0); err != nil {
		return err
	}
	// Known lengths already hold the required bytes. Refresh the volume
	// periodically in case a different process has used its free space.
	r.checked = min(r.capacity, end+(8<<20))
	return nil
}

func (r *spoolReservation) wrote(end int64) {
	if r == nil || end <= r.size {
		return
	}
	b := r.budget
	b.mu.Lock()
	defer b.mu.Unlock()
	b.unwritten -= end - r.size
	r.size = end
}

func (r *spoolReservation) release() {
	if r == nil {
		return
	}
	b := r.budget
	b.mu.Lock()
	defer b.mu.Unlock()
	b.reserved -= r.capacity
	b.unwritten -= r.capacity - r.size
	if r.name != "" {
		delete(b.active, r.name)
		// A failed deletion still consumes space after the reservation ends.
		info, err := os.Lstat(filepath.Join(b.dir, r.name))
		var size int64
		if err == nil && info.Mode().IsRegular() {
			size = info.Size()
		} else if err != nil && !os.IsNotExist(err) {
			size = r.size
		}
		b.retained += min(size, math.MaxInt64-b.retained)
	}
}

func davSpoolError(ctx context.Context, err error) error {
	var status *davStatusError
	if diskFull(err) {
		err = &davStatusError{Code: http.StatusInsufficientStorage, Message: fmt.Sprintf("磁盘暂存写入失败：%v", err), Err: err}
	}
	if errors.As(err, &status) {
		if state := davState(ctx); state != nil {
			state.err = err
		}
	}
	return err
}
