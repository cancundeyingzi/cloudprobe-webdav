package main

import "context"

// renameProof is only used across a rename issued by this transaction. Outside
// that boundary validators must continue to include the modification time.
type renameProof struct {
	FID     string `json:"fid,omitempty"`
	Size    int64  `json:"size,omitempty"`
	Version string `json:"version,omitempty"`
}

func fileRenameProof(e davEntry) renameProof {
	if e.Directory || e.FID == "" {
		return renameProof{}
	}
	return renameProof{FID: e.FID, Size: e.Size, Version: e.ContentVersion}
}

// Wopan downloads address file content by FID, independently of the directory
// entry ID. Both must be stable. A path, size or timestamp alone proves nothing.
// The caller checks the entry ID, native parent and transaction phase.
func (p renameProof) matches(provider string, e *davEntry) bool {
	return provider == "wopan" && e != nil && !e.Directory && p.FID != "" &&
		p.Size >= 0 && p == fileRenameProof(*e)
}

func sameRenamedFile(provider string, before, after davEntry) bool {
	return sameCheckpointObject(before, after) ||
		(sameCloudObject(before, after) && fileRenameProof(before).matches(provider, &after))
}

func (c *uploadCheckpoint) matchesBackup(provider string, original, backup davEntry) bool {
	if !sameRenamedFile(provider, original, backup) {
		return false
	}
	if c == nil || c.data.BackupETag == "" {
		return true
	}
	// Once the rename has been observed, a later metadata change is no
	// longer attributable to our own operation.
	tag, _ := (davInfo{backup}).ETag(context.Background())
	return tag == c.data.BackupETag
}

func (v *uploadCheckpointData) committedBackup() bool {
	return v.Provider == "wopan" && v.Backup != "" && v.Original != nil &&
		v.Uploaded != nil && v.TargetName != "" && v.Uploaded.Name == v.TargetName
}

func (c *uploadCheckpoint) matchesPublished(provider string, uploaded, target davEntry) bool {
	if uploaded.Name == c.data.Stage {
		return sameRenamedFile(provider, uploaded, target)
	}
	return sameCheckpointObject(uploaded, target)
}
