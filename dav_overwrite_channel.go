package main

import (
	"context"
	"errors"
	"fmt"
)

func legacyMobileChannel(index int) cloudChannelID {
	// Version 1 records written before the channel field used this order.
	switch index {
	case 0:
		return mobileWebChannel
	case 1:
		return mobileBoundChannel
	default:
		return ""
	}
}

func (o *davOverwrite) bindChannel(starting bool) error {
	index, wrapped := cloudChannelIndex(o.record.Original.ID)
	drive, dual := nativeDAVDrive(o.mount.drive).(*cloudChannelDrive)
	if !dual {
		if o.record.Channel != "" || (o.record.Mount.Provider == "mobile" && wrapped) {
			return errors.New("覆盖操作记录的移动云盘通道当前未启用")
		}
		return nil
	}
	if root := drive.mountRoot; root != nil && root.nativeIDs {
		// Older single-API journals have raw IDs. The persisted mount proof
		// fixes their namespace even when both logins are now available.
		key := drive.channels[root.source].key
		if o.record.Channel != "" && o.record.Channel != key {
			return errors.New("覆盖记录的通道与原生 ID 的挂载根不符")
		}
		if starting {
			o.record.Channel = key
		}
		o.channel = &cloudChannelBinding{drive: drive, source: root.source}
		return nil
	}
	if !wrapped || index >= len(drive.channels) {
		return errors.New("无法从旧目标身份核对覆盖操作的通道")
	}
	if drive.channels[index].drive == nil || drive.mountRoot != nil && drive.mountRoot.source != index {
		return errors.New("覆盖记录的通道与子目录挂载绑定不符或当前未启用")
	}
	available := drive.channels[index].key
	expected := o.record.Channel
	if starting {
		expected = available
	} else if expected == "" {
		expected = legacyMobileChannel(index)
	}
	if expected == "" || available != expected {
		return fmt.Errorf("覆盖操作记录的通道与原生对象身份不一致（%s）", expected)
	}
	if starting {
		o.record.Channel = expected
	}
	o.channel = &cloudChannelBinding{drive: drive, source: index}
	return nil
}

func (o *davOverwrite) channelContext(ctx context.Context) context.Context {
	return o.channel.context(ctx)
}

func overwriteChannelContext(ctx context.Context, m *davMount) context.Context {
	state := davState(ctx)
	if state != nil && state.overwrite != nil && state.overwrite.mount == m {
		return state.overwrite.channelContext(ctx)
	}
	return ctx
}
