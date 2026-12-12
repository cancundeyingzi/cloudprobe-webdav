//go:build !windows

package main

import (
	"errors"
	"os"
	"syscall"
	"time"
)

const lockRetryDelay = 20 * time.Millisecond

func replacePrivateFile(tmp, name string) error {
	return os.Rename(tmp, name)
}

func fileLockBusy(err error) bool {
	return errors.Is(err, syscall.EWOULDBLOCK)
}

func tryLockFile(path string) (*os.File, error) {
	file, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return nil, err
	}
	if err = syscall.Flock(int(file.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		file.Close()
		return nil, err
	}
	return file, nil
}
