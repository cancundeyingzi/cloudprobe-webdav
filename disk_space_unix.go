//go:build !windows

package main

import (
	"errors"
	"math"
	"syscall"
)

func diskAvailable(dir string) (int64, error) {
	var info syscall.Statfs_t
	if err := syscall.Statfs(dir, &info); err != nil {
		return 0, err
	}
	if info.Bavail <= 0 || info.Bsize <= 0 {
		return 0, nil
	}
	blocks, size := uint64(info.Bavail), uint64(info.Bsize)
	if blocks > math.MaxInt64/size {
		return math.MaxInt64, nil
	}
	return int64(blocks * size), nil
}

func diskFull(err error) bool {
	return errors.Is(err, syscall.ENOSPC) || errors.Is(err, syscall.EDQUOT)
}
