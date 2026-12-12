// Local CloudProbe extension to x/net/webdav. See third_party/webdav-quota.md.
package webdav

import (
	"context"
	"net/http"
	"net/url"
	"os"
	"strings"
	"time"
)

// The file system reserves all roots against new writes and LOCK requests for
// the lifetime of the HTTP request. Check and hold the outstanding client locks
// as one operation. COPY only supplies the destination and never the source.
type mutationLockFS interface {
	MutationLockRoots(context.Context) []string
}

func belowOrEqual(name, root string) bool {
	return root == "/" || name == root || strings.HasPrefix(name, root+"/")
}

func appliesTo(lock LockDetails, name string) bool {
	return name == lock.Root || !lock.ZeroDepth && belowOrEqual(name, lock.Root)
}

func (h *Handler) confirmMutationLocks(r *http.Request, m *memLS, roots []string) (func(), int, error) {
	var lists []ifList
	tags := make(map[string]string)
	if hdr := strings.Join(r.Header.Values("If"), " "); hdr != "" {
		ih, ok := parseIfHeader(hdr)
		if !ok {
			return nil, http.StatusBadRequest, errInvalidIfHeader
		}
		lists = ih.lists
		// Resolve ETags outside the lock table mutex. A tagged list only
		// authorizes tokens on its own resource; Not never grants a lock.
		for i, l := range lists {
			p := r.URL.Path
			if l.resourceTag != "" {
				u, err := url.Parse(l.resourceTag)
				if err != nil || u.Host != "" && !strings.EqualFold(u.Host, r.Host) || !strings.HasPrefix(u.Path, "/") {
					return nil, http.StatusPreconditionFailed, ErrLocked
				}
				p = u.Path
			}
			if h.Prefix != "" && p != h.Prefix && !strings.HasPrefix(p, strings.TrimSuffix(h.Prefix, "/")+"/") {
				return nil, http.StatusPreconditionFailed, ErrLocked
			}
			name := slashClean(strings.TrimPrefix(p, h.Prefix))
			lists[i].resourceTag = name
			for _, c := range l.conditions {
				if c.ETag == "" {
					continue
				}
				if _, exists := tags[name]; exists {
					break
				}
				fi, err := h.FileSystem.Stat(r.Context(), name)
				if os.IsNotExist(err) {
					tags[name] = ""
					break
				}
				if err != nil {
					return nil, http.StatusInternalServerError, err
				}
				tag, err := findETag(r.Context(), h.FileSystem, h.LockSystem, name, fi)
				if err != nil {
					return nil, http.StatusInternalServerError, err
				}
				tags[name] = tag
				break
			}
		}
	}

	m.mu.Lock()
	defer m.mu.Unlock()
	m.collectExpiredNodes(time.Now())
	submitted := make(map[string]bool)
	matched := len(lists) == 0
	for _, l := range lists {
		valid := true
		for _, c := range l.conditions {
			n := m.byToken[c.Token]
			match := n != nil && appliesTo(n.details, l.resourceTag)
			if c.ETag != "" {
				match = tags[l.resourceTag] == c.ETag
			}
			if match == c.Not {
				valid = false
				break
			}
		}
		if valid {
			matched = true
			for _, c := range l.conditions {
				if !c.Not && c.Token != "" {
					submitted[c.Token] = true
				}
			}
		}
	}
	if !matched {
		return nil, http.StatusPreconditionFailed, ErrLocked
	}
	var held []*memLSNode
	for token, n := range m.byToken {
		for _, root := range roots {
			name := slashClean(root)
			if !appliesTo(n.details, name) && !belowOrEqual(n.details.Root, name) {
				continue
			}
			if n.held || !submitted[token] {
				return nil, StatusLocked, ErrLocked
			}
			held = append(held, n)
			break
		}
	}
	for _, n := range held {
		m.hold(n)
	}
	return func() {
		m.mu.Lock()
		defer m.mu.Unlock()
		for _, n := range held {
			m.unhold(n)
		}
	}, 0, nil
}
