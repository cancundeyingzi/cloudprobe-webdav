//go:build windows

package main

import (
	"errors"
	"os"
	"syscall"
	"time"
)

const lockRetryDelay = 20 * time.Millisecond

// Windows may report ACCESS_DENIED instead of a sharing violation when a
// reader temporarily denies delete sharing. Retry the same synced file for
// at most 315 ms of backoff. Never remove the last durable copy first.
func replacePrivateFile(tmp, name string) error {
	for wait := 5 * time.Millisecond; ; wait *= 2 {
		err := os.Rename(tmp, name)
		if err == nil || wait > 160*time.Millisecond || !(fileLockBusy(err) || errors.Is(err, syscall.ERROR_ACCESS_DENIED)) {
			return err
		}
		time.Sleep(wait)
	}
}

func fileLockBusy(err error) bool {
	const (
		sharingViolation = syscall.Errno(32)
		lockViolation    = syscall.Errno(33)
	)
	return errors.Is(err, sharingViolation) || errors.Is(err, lockViolation)
}

func tryLockFile(path string) (*os.File, error) {
	pointer, err := syscall.UTF16PtrFromString(path)
	if err != nil {
		return nil, err
	}
	handle, err := syscall.CreateFile(pointer, syscall.GENERIC_READ|syscall.GENERIC_WRITE, 0, nil, syscall.OPEN_ALWAYS, syscall.FILE_ATTRIBUTE_NORMAL, 0)
	if err != nil {
		return nil, err
	}
	return os.NewFile(uintptr(handle), path), nil
}
