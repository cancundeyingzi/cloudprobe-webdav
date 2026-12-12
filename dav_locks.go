package main

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"sync"
	"time"

	"golang.org/x/net/webdav"
)

// A canceled request must be able to leave a metadata lock's queue.
type contextMutex struct {
	once sync.Once
	gate chan struct{}
}

func (m *contextMutex) LockContext(ctx context.Context) error {
	m.once.Do(func() { m.gate = make(chan struct{}, 1) })
	if err := ctx.Err(); err != nil {
		return err
	}
	select {
	case m.gate <- struct{}{}:
		if err := ctx.Err(); err != nil {
			<-m.gate
			return err
		}
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
func (m *contextMutex) Lock()   { _ = m.LockContext(context.Background()) }
func (m *contextMutex) Unlock() { <-m.gate }

type davStatusError struct {
	Code    int
	Message string
	Err     error
}

func (e *davStatusError) Error() string { return e.Message }
func (e *davStatusError) Unwrap() error { return e.Err }
func davLocalError(ctx context.Context, code int, message string) error {
	err := &davStatusError{Code: code, Message: message}
	if state := davState(ctx); state != nil {
		state.err = err
	}
	return err
}

type davReservation struct {
	owner *davRequestState
	paths []davReservedPath
}
type davReservedPath struct {
	mount overwriteMount
	path  string
}

func (p davReservedPath) overlaps(other davReservedPath) bool {
	if p.mount.Provider != other.mount.Provider || p.mount.Account != other.mount.Account {
		return false
	}
	return p.mount.Root != other.mount.Root || pathsOverlap(p.path, other.path)
}

type davReservations struct {
	mu     sync.Mutex
	next   uint64
	active map[uint64]davReservation
}

func pathsOverlap(a, b string) bool {
	return a == b || a == "/" || b == "/" || strings.HasPrefix(a, b+"/") || strings.HasPrefix(b, a+"/")
}
func (r *davReservations) acquire(ctx context.Context, targets ...string) (func(), error) {
	return r.acquireForMounts(ctx, nil, targets)
}

// The outer service reserves these subtrees for the entire request, including
// post-handler publication. The DAV lock system separately checks existing tokens.
func (*davFS) MutationLockRoots(ctx context.Context) []string {
	if s := davState(ctx); s != nil {
		return s.lockRoots
	}
	return nil
}

// Background writes carry no client tokens. They must wait for all locks
// on the affected trees to expire or be released, including descendant locks.
func lockRecoveryPaths(locks webdav.LockSystem, paths ...string) (func(), error) {
	if locks == nil {
		return func() {}, nil
	}
	var tokens []string
	release := func() {
		for _, token := range tokens {
			_ = locks.Unlock(time.Now(), token)
		}
	}
	for i, name := range paths {
		covered := false
		for j, other := range paths {
			if (other == name && j < i) || (other != name && (other == "/" || strings.HasPrefix(name, other+"/"))) {
				covered = true
				break
			}
		}
		if covered {
			continue
		}
		token, err := locks.Create(time.Now(), webdav.LockDetails{Root: name, Duration: -1})
		if err != nil {
			release()
			return nil, &davStatusError{Code: 423, Message: "恢复涉及的目录或子项被客户端锁定，保留事务", Err: err}
		}
		tokens = append(tokens, token)
	}
	return release, nil
}

func (r *davReservations) acquireForMounts(ctx context.Context, mounts []*davMount, targets []string) (func(), error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	paths := make([]davReservedPath, 0, len(targets))
	for _, target := range targets {
		clean, err := davPath(target)
		if err != nil {
			return nil, err
		}
		p := davReservedPath{path: clean}
		for _, m := range mounts {
			if rel, ok := relativeDAVPath(m, clean); ok && m.Identity != "" {
				p = davReservedPath{mount: mountForOverwrite(m), path: rel}
				break
			}
		}
		paths = append(paths, p)
	}
	owner := davState(ctx)
	if owner == nil {
		owner = &davRequestState{}
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, held := range r.active {
		if held.owner == owner {
			continue
		}
		for _, a := range paths {
			for _, b := range held.paths {
				if a.overlaps(b) {
					logDAV(ctx, runLogEntry{Operation: "路径写入冲突", Source: "本机", Result: "占用", Detail: "目标或其祖先/子目录正在写入；独立文件不受影响"})
					return nil, davLocalError(ctx, http.StatusLocked, "目标或其祖先/子目录正在写入，请稍后重试")
				}
			}
		}
	}
	if r.active == nil {
		r.active = make(map[uint64]davReservation)
	}
	r.next++
	id := r.next
	r.active[id] = davReservation{owner: owner, paths: paths}
	var once sync.Once
	return func() { once.Do(func() { r.mu.Lock(); delete(r.active, id); r.mu.Unlock() }) }, nil
}
func (f *davFS) reserve(ctx context.Context, targets ...string) (func(), error) {
	return f.reserveOnMounts(ctx, f.mountSnapshot(), targets)
}

func (f *davFS) reserveOnMounts(ctx context.Context, mounts []*davMount, targets []string) (func(), error) {
	release, err := f.pathReservations().acquireForMounts(ctx, mounts, targets)
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return nil, davLocalError(ctx, http.StatusRequestTimeout, "请求已取消或超时，未执行写入")
	}
	if err == nil {
		if pendingErr := f.checkPendingUploads(ctx, mounts, targets); pendingErr != nil {
			release()
			return nil, pendingErr
		}
		if pendingErr := f.checkPendingOverwrites(ctx, mounts, targets); pendingErr != nil {
			release()
			return nil, pendingErr
		}
	}
	return release, err
}

func (f *davFS) pathReservations() *davReservations {
	if f.overwrites != nil {
		return &f.overwrites.reservations
	}
	return &f.reservations
}
