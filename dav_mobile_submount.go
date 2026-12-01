package main

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"slices"
)

// Bind only the mount's driver. Account-level GUI reads have a separate index
// and can still start at the account root.
func prepareMobileSubmount(ctx context.Context, m *davMount, prior *mobileMountRootProof) (*mobileMountRootProof, error) {
	accountDrive := m.drive
	var channels []cloudChannel
	var single cloudChannelID
	if dual, ok := accountDrive.(*cloudChannelDrive); ok {
		channels = dual.channels
	} else {
		// A saved or qualified root may outlive one of the two login methods.
		// Retain the original channel numbering when only one is available.
		channels = mobileChannels(nil, nil)
		switch accountDrive.(type) {
		case *mobileWebDrive:
			channels[0].drive = accountDrive
			single = mobileWebChannel
		case *mobileDAVDrive:
			channels[1].drive = accountDrive
			single = mobileBoundChannel
		default:
			return nil, errors.New("当前挂载无法核验移动云盘子目录的原生通道")
		}
	}
	scoped := &cloudChannelDrive{channels: channels, nodes: make(map[string]cloudChannelNode)}
	m.drive, m.accountReadDrive = scoped, accountDrive
	return scoped.bindMountRoot(ctx, m.Root, prior, single)
}

func previousMobileRoot(mounts []davSavedMount, next davSavedMount) (*mobileMountRootProof, error) {
	native, channel, err := mobileSubrootID(next.Root)
	if err != nil {
		return nil, nil
	}
	var chosen *davSavedMount
	ambiguous := false
	for i := range mounts {
		m := &mounts[i]
		p := m.MobileRoot
		if m.Identity != next.Identity || p == nil || p.NativeID != native || channel != "" && p.Channel != channel {
			continue
		}
		if m.Alias == next.Alias {
			chosen, ambiguous = m, false
			break
		}
		if chosen != nil && (chosen.MobileRoot.Channel != p.Channel || !slices.Equal(chosen.MobileRoot.Path, p.Path)) {
			ambiguous = true
		}
		if chosen == nil || m.Root == next.Root {
			chosen = m
		}
	}
	if ambiguous {
		return nil, errors.New("同一子目录 ID 有不同的历史通道或路径，请指定原挂载名称和通道")
	}
	if chosen == nil {
		return nil, nil
	}
	p := *chosen.MobileRoot
	if channel != "" {
		p.NativeIDs = false // An explicit root uses channel-qualified child IDs.
	}
	return &p, nil
}

// A COPY/MOVE journal still needs the exact root and DAV object IDs it saved.
// Protect that spelling until recovery finishes, without blocking PUT retries.
func checkMobileOverwriteRootChanges(previous, next []davSavedMount, records []overwriteRecord) error {
	for _, r := range records {
		if r.Mount.Provider != "mobile" {
			continue
		}
		original := func(m davSavedMount) bool { return m.Identity == r.Mount.Account && m.Root == r.Mount.Root }
		i := slices.IndexFunc(previous, original)
		if i < 0 || slices.ContainsFunc(next, original) {
			continue
		}
		native, channel, err := mobileSubrootID(r.Mount.Root)
		if err != nil {
			continue
		}
		if p := previous[i].MobileRoot; p != nil {
			channel = p.Channel
		}
		if r.Channel != "" {
			if channel != "" && r.Channel != channel {
				continue
			}
			channel = r.Channel
		}
		for _, m := range next {
			if m.Identity != r.Mount.Account {
				continue
			}
			id, key, err := mobileSubrootID(m.Root)
			if m.MobileRoot != nil {
				key = m.MobileRoot.Channel
			}
			if err == nil && native == id && (key == "" || key == channel) {
				return fmt.Errorf("挂载 %s 有待恢复的 %s 操作 %s，请使用原根目录 ID %s 启动并等待恢复完成后再切换写法", m.Alias, r.Method, r.ID, r.Mount.Root)
			}
		}
	}
	return nil
}

func (d *davManager) saveVerifiedMobileRoot(ctx context.Context, sel davMountInput, identity string, proof *mobileMountRootProof) error {
	d.mu.Lock()
	active := d.run != nil && d.run.ctx == ctx
	cfg := d.config
	d.mu.Unlock()
	if !active || ctx.Err() != nil {
		return context.Canceled
	}
	i := slices.IndexFunc(cfg.Mounts, func(m davSavedMount) bool {
		return m.Alias == sel.Alias && m.Root == sel.Root && m.Identity == identity
	})
	if i < 0 || !reflect.DeepEqual(cfg.Mounts[i].MobileRoot, sel.rootProof) {
		return errors.New("挂载设置在子目录核验期间已变化，请重新加载")
	}
	next := cfg
	next.Mounts = slices.Clone(cfg.Mounts)
	next.Mounts[i].MobileRoot = proof
	return d.replaceRunningConfig(ctx, cfg, next)
}
