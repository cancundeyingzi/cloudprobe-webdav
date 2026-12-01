package main

import (
	"errors"
	"math"
	"syscall"
	"unsafe"
)

var getDiskFreeSpaceEx = syscall.NewLazyDLL("kernel32.dll").NewProc("GetDiskFreeSpaceExW")

func diskAvailable(dir string) (int64, error) {
	path, err := syscall.UTF16PtrFromString(dir)
	if err != nil {
		return 0, err
	}
	var available uint64
	ok, _, err := getDiskFreeSpaceEx.Call(uintptr(unsafe.Pointer(path)), uintptr(unsafe.Pointer(&available)), 0, 0)
	if ok == 0 {
		return 0, err
	}
	return int64(min(available, math.MaxInt64)), nil
}

func diskFull(err error) bool {
	const (
		handleDiskFull = syscall.Errno(39)
		volumeDiskFull = syscall.Errno(112)
		diskQuota      = syscall.Errno(1295)
	)
	return errors.Is(err, handleDiskFull) || errors.Is(err, volumeDiskFull) || errors.Is(err, diskQuota) || errors.Is(err, syscall.ENOSPC)
}
