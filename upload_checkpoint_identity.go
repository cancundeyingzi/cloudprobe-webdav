package main

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
)

// Checkpoints for the mobile binding API have always identified its native
// parent. The DAV representation may change when the same root is remounted.
type checkpointNamespace struct {
	nativeParent string
	davParent    string
	channel      cloudChannelID
	scoped       *cloudChannelDrive
}

func checkpointNamespaceFor(m *davMount, parent string) (checkpointNamespace, error) {
	ns := checkpointNamespace{nativeParent: parent, davParent: parent}
	if m.Provider != "mobile" {
		return ns, nil
	}
	switch drive := nativeDAVDrive(m.drive).(type) {
	case *mobileDAVDrive:
		ns.channel = mobileBoundChannel
	case *cloudChannelDrive:
		root := drive.mountRoot
		if root == nil || !resumableDrive(drive) {
			return ns, errors.New("续传任务需要原移动绑定授权通道及已核验的目录")
		}
		node, ok := drive.node(parent)
		if !ok || node.source != root.source || !node.entry.Directory || node.entry.ID == "" {
			return ns, errors.New("无法核对续传任务的移动原生父目录")
		}
		ns.channel, ns.scoped, ns.nativeParent = mobileBoundChannel, drive, node.entry.ID
	default:
		return ns, errors.New("此移动通道无法恢复绑定接口的上传任务")
	}
	return ns, nil
}

// Only the mobile binding API wrote mobile checkpoints before the channel
// field was added. Legacy records already use this same native key.
func (ns checkpointNamespace) acceptsChannel(saved cloudChannelID) bool {
	return saved == "" || saved == ns.channel
}

func uploadCheckpointKeyFor(m *davMount, nativeParent, name, signature string) string {
	b, _ := json.Marshal([]string{m.Provider, m.Identity, nativeParent, name, signature})
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}

// Convert a live object only with the owning driver's verified mapping.
// Do not infer native object IDs by removing a textual prefix.
func (ns checkpointNamespace) nativeEntry(entry *davEntry) (*davEntry, error) {
	if entry == nil || ns.scoped == nil {
		return entry, nil
	}
	n, ok := ns.scoped.node(entry.ID)
	if !ok || n.source != ns.scoped.mountRoot.source || n.entry.Parent != ns.nativeParent ||
		entry.channelParent == nil || entry.channelParent.native != ns.nativeParent || entry.Parent != ns.davParent {
		return nil, errors.New("续传对象的原生通道或父目录无法核验")
	}
	result := *entry
	result.ID, result.Parent = n.entry.ID, ns.nativeParent
	result.channelParent, result.backupPath = nil, nil
	return &result, nil
}

// A projected record is for comparison only. Mutation calls use the object
// and parent evidence returned by a fresh directory listing.
func (ns checkpointNamespace) davEntry(entry *davEntry) *davEntry {
	if entry == nil || ns.scoped == nil {
		return entry
	}
	result := *entry
	result.ID = ns.scoped.objectKey(ns.scoped.mountRoot.source, entry.ID)
	result.Parent = ns.davParent
	return &result
}
