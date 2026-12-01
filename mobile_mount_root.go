package main

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
)

// Each native List already drains the provider's pagination. Bound the number
// of directories queried and queued during first-time discovery per channel.
const mobileMountSearchLimit = 256

var errMobileMountRootFile = errors.New("指定的移动子目录 ID 对应文件")

type mobileMountRootProof struct {
	Channel   cloudChannelID `json:"channel"`
	NativeID  string         `json:"native_id"`
	Path      []string       `json:"path"`
	NativeIDs bool           `json:"native_ids,omitempty"` // Keep the original ID namespace for single-API mounts.
}

type mobileMountRoot struct {
	cloudChannelNode
	configured string
	nativeIDs  bool
}

func mobileSubrootID(root string) (string, cloudChannelID, error) {
	native := root
	var key cloudChannelID
	if source, wrapped := cloudChannelIndex(root); wrapped {
		key = legacyMobileChannel(source)
		if key == "" {
			return "", "", errors.New("移动子目录 ID 的通道编号无效")
		}
		_, native, _ = strings.Cut(root, ":")
	} else if strings.HasPrefix(root, "channel") && strings.Contains(root, ":") {
		return "", "", errors.New("移动子目录的通道 ID 格式无效")
	}
	if strings.TrimSpace(native) == "" || native == "/" || native == "root" || strings.ContainsAny(native, "\r\n\x00") {
		return "", "", errors.New("移动子目录缺少有效的原生目录 ID")
	}
	return native, key, nil
}

func (p *mobileMountRootProof) validate(root string) error {
	native, key, err := mobileSubrootID(root)
	if err != nil {
		return err
	}
	if p == nil || p.NativeID != native || p.Channel != mobileWebChannel && p.Channel != mobileBoundChannel || key != "" && (key != p.Channel || p.NativeIDs) {
		return errors.New("移动子目录证明与配置的通道或原生目录 ID 不符")
	}
	if len(p.Path) == 0 || len(p.Path) > mobileMountSearchLimit {
		return errors.New("移动子目录证明缺少有效路径")
	}
	for _, name := range p.Path {
		if name == "" || name == "." || name == ".." || strings.ContainsAny(name, "/\\\r\n\x00") {
			return errors.New("移动子目录证明包含无效的目录名称")
		}
	}
	return nil
}

func (d *cloudChannelDrive) mountRootSource(key cloudChannelID) (int, error) {
	for i, channel := range d.channels {
		if channel.key == key && channel.drive != nil {
			return i, nil
		}
	}
	return 0, fmt.Errorf("移动子目录所属通道 %s 未启用", key)
}

// Search from the actual account root. Listing the candidate ID itself cannot
// prove its type or parent; some native APIs return an empty list for bad IDs.
func (c cloudChannel) findMountRoot(ctx context.Context, native string) ([]string, error) {
	type directory struct {
		id   string
		path []string
	}
	queue := []directory{{id: c.root}}
	seen := map[string]bool{c.root: true}
	truncated := false
	for cursor := 0; cursor < len(queue); cursor++ {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		parent := queue[cursor]
		entries, err := c.drive.List(ctx, parent.id)
		if err != nil {
			return nil, err
		}
		for _, entry := range entries {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			if entry.ID == native {
				if !entry.Directory {
					return nil, errMobileMountRootFile
				}
				return append(slices.Clone(parent.path), entry.Name), nil
			}
			if !entry.Directory || seen[entry.ID] {
				continue
			}
			if entry.ID == "" || entry.ID == "root" || entry.ID == "/" {
				return nil, errors.New("移动目录列表含无效的子目录 ID")
			}
			if len(queue) == mobileMountSearchLimit {
				truncated = true
				continue
			}
			seen[entry.ID] = true
			queue = append(queue, directory{entry.ID, append(slices.Clone(parent.path), entry.Name)})
		}
	}
	if truncated {
		return nil, fmt.Errorf("目录查找达到 %d 个目录的上限，无法核实指定 ID", mobileMountSearchLimit)
	}
	return nil, ctx.Err()
}

func (d *cloudChannelDrive) discoverMountRoot(ctx context.Context, native string, key cloudChannelID) (*mobileMountRootProof, error) {
	keys := []cloudChannelID{mobileWebChannel, mobileBoundChannel}
	if key != "" {
		keys = []cloudChannelID{key}
	}
	// Check availability before scanning either account tree for a bare ID.
	sources := make([]int, 0, len(keys))
	for _, channelKey := range keys {
		source, err := d.mountRootSource(channelKey)
		if err != nil {
			return nil, err
		}
		sources = append(sources, source)
	}
	var proof *mobileMountRootProof
	missing := errors.New("移动通道中未找到指定的子目录 ID")
	for _, source := range sources {
		channel := d.channels[source]
		path, err := channel.findMountRoot(ctx, native)
		if errors.Is(err, errMobileMountRootFile) {
			missing = errMobileMountRootFile
			continue
		}
		if err != nil {
			return nil, fmt.Errorf("%s查找子目录失败：%w", channel.name, err)
		}
		if path == nil {
			continue
		}
		if proof != nil {
			return nil, errors.New("两个移动通道均包含该原生目录 ID，请指定 channel0: 或 channel1: 前缀")
		}
		proof = &mobileMountRootProof{Channel: channel.key, NativeID: native, Path: path}
	}
	if proof == nil {
		return nil, missing
	}
	return proof, nil
}

// bindMountRoot initializes a fresh driver before publication. A previously
// verified channel and path are enough to recheck the same directory on restart.
func (d *cloudChannelDrive) bindMountRoot(ctx context.Context, root string, proof *mobileMountRootProof, singleAPI cloudChannelID) (_ *mobileMountRootProof, err error) {
	defer func() { d.rootError = err }()
	if (root == "/" || root == "root") && proof == nil {
		return nil, nil
	}
	native, key, err := mobileSubrootID(root)
	if err != nil {
		return nil, err
	}
	if proof == nil {
		nativeIDs := key == "" && singleAPI != ""
		if nativeIDs {
			key = singleAPI
		}
		proof, err = d.discoverMountRoot(ctx, native, key)
		if err != nil {
			return nil, err
		}
		proof.NativeIDs = nativeIDs
	}
	if err := proof.validate(root); err != nil {
		return nil, err
	}
	source, err := d.mountRootSource(proof.Channel)
	if err != nil {
		return nil, err
	}
	channel := d.channels[source]
	entry, err := channel.resolvePath(ctx, proof.Path)
	if err != nil {
		return nil, fmt.Errorf("%s核对子目录路径失败：%w", channel.name, err)
	}
	if !entry.Directory || entry.ID != native {
		return nil, errors.New("移动子目录路径对应的原生目录身份已变化")
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	d.nodes = make(map[string]cloudChannelNode)
	d.mountRoot = &mobileMountRoot{cloudChannelNode: cloudChannelNode{source, entry, slices.Clone(proof.Path)}, configured: root, nativeIDs: proof.NativeIDs}
	return proof, nil
}
