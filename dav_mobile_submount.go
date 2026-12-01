package main

import (
	"context"
	"errors"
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
	var proof *mobileMountRootProof
	ambiguous := false
	for _, m := range mounts {
		if m.Identity != next.Identity || m.Root != next.Root || m.MobileRoot == nil {
			continue
		}
		if m.Alias == next.Alias {
			return m.MobileRoot, nil
		}
		if proof != nil && !reflect.DeepEqual(proof, m.MobileRoot) {
			ambiguous = true
		}
		proof = m.MobileRoot
	}
	if ambiguous {
		return nil, errors.New("同一子目录 ID 有不同的历史通道记录，请指定带通道前缀的目录 ID")
	}
	return proof, nil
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
