package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"path"
	"slices"
	"strings"
	"time"
)

type davOverwrite struct {
	mount       *davMount
	journal     *overwriteJournal
	record      overwriteRecord
	channel     *cloudChannelBinding
	copyEntries map[string]overwriteObject
}

const (
	overwriteCheckTimeout = 8 * time.Second
	overwriteTreeTimeout  = 80 * time.Second
	maxOverwriteEntries   = 50000
)

func nativeOverwriteID(id string) bool {
	return id != "" && id != "virtual-root" && !strings.HasPrefix(id, "openlist:")
}

// Names and absences used for a mutation must come from the native namespace.
func nativeDAVDrive(d davDrive) davDrive {
	for {
		fallback, ok := d.(*backupDAVDrive)
		if !ok {
			return d
		}
		d = fallback.primary
	}
}

// Evidence for recovery must come from the channel that issued a recorded ID.
func listWithNativeIdentity(ctx context.Context, d davDrive, parent string) ([]davEntry, error) {
	native := nativeDAVDrive(d)
	if exact, ok := native.(interface {
		ListExact(context.Context, string) ([]davEntry, error)
	}); ok {
		return exact.ListExact(ctx, parent)
	}
	return native.List(ctx, parent)
}

func removeWithNativeIdentity(ctx context.Context, d davDrive, entry davEntry) error {
	if exact, ok := d.(interface {
		RemoveExact(context.Context, davEntry) error
	}); ok {
		return exact.RemoveExact(ctx, entry)
	}
	return d.Remove(ctx, entry)
}

func overwriteValidator(entry davEntry) overwriteObject {
	tag, _ := (davInfo{entry}).ETag(context.Background())
	return overwriteObject{ID: entry.ID, ETag: tag, Directory: entry.Directory}
}

func overwriteIdentity(entry davEntry) overwriteObject {
	obj := overwriteValidator(entry)
	obj.Proof = fileRenameProof(entry)
	return obj
}

func (o overwriteObject) identifies(entry *davEntry) bool {
	return entry != nil && nativeOverwriteID(o.ID) && o.ID == entry.ID && o.Directory == entry.Directory
}

func (o overwriteObject) matches(entry *davEntry) bool {
	return o.identifies(entry) && o.ETag == overwriteValidator(*entry).ETag
}

// Only the destination of a dispatched rename may have a new timestamp.
// Once that version has been observed, ordinary comparisons stay exact.
func (o overwriteObject) matchesRename(provider string, entry *davEntry) bool {
	return o.matches(entry) || !o.Directory && o.identifies(entry) && o.Proof.matches(provider, entry)
}

func (o overwriteObject) ownsCopy(entry *davEntry) bool {
	// The contents of a newly created directory change as recursive COPY runs.
	// A matching root is sufficient to set it aside, preserving all children.
	if o.Directory {
		return o.identifies(entry)
	}
	return o.matches(entry)
}

func (o overwriteObject) ownsRenamedCopy(provider string, entry *davEntry) bool {
	if o.Directory {
		return o.identifies(entry)
	}
	return o.matchesRename(provider, entry)
}

func (r overwriteRecord) ownsCopyTarget(entry *davEntry) bool {
	if r.Phase == overwritePublishing {
		return r.Result.ownsRenamedCopy(r.Mount.Provider, entry)
	}
	return r.Result.ownsCopy(entry)
}

// The root's name and ETag can change on rename. The digest covers descendants
// only, and callers check that the root still has the expected object ID.
func overwriteTreeVersion(ctx context.Context, drive davDrive, id string) (string, error) {
	return checkedTreeVersion(ctx, drive, id, nil)
}

// Hash exactly the observations checked against the copy manifest. Taking
// a second, unchecked snapshot for the digest would accept intervening edits.
func checkedTreeVersion(ctx context.Context, drive davDrive, id string, manifest map[string]overwriteObject) (string, error) {
	digest := sha256.New()
	encode := json.NewEncoder(digest)
	matched := 1 // The root is checked separately in the parent snapshot.
	err := walkOverwriteTree(ctx, drive, id, func(name string, entry davEntry) error {
		if manifest != nil && !manifest[name].ownsCopy(&entry) {
			return davLocalError(ctx, http.StatusConflict, "暂存目录包含未确认或已被修改的子项")
		}
		matched++
		// Keep v1 subtree digests stable. Descendants are not renamed.
		return encode.Encode([]any{name, overwriteValidator(entry)})
	})
	if err != nil {
		return "", err
	}
	if manifest != nil && matched != len(manifest) {
		return "", davLocalError(ctx, http.StatusConflict, "暂存目录缺少已复制的子项")
	}
	return hex.EncodeToString(digest.Sum(nil)), nil
}

func walkOverwriteTree(ctx context.Context, drive davDrive, id string, visit func(string, davEntry) error) error {
	ctx, cancel := context.WithTimeout(ctx, overwriteTreeTimeout)
	defer cancel()
	type folder struct{ id, path string }
	queue := []folder{{id: id, path: "/"}}
	seen := map[string]bool{id: true}
	left := maxOverwriteEntries
	for len(queue) > 0 {
		if err := ctx.Err(); err != nil {
			return err
		}
		parent := queue[0]
		queue = queue[1:]
		entries, err := listWithNativeIdentity(directoryLogContext(ctx), drive, parent.id)
		if err != nil {
			return err
		}
		left -= len(entries)
		if left < 0 {
			return errors.New("目录超过 50000 项核验上限")
		}
		slices.SortFunc(entries, func(a, b davEntry) int { return strings.Compare(a.Name, b.Name) })
		for i, entry := range entries {
			if !nativeOverwriteID(entry.ID) || !validCopyChildName(entry.Name) || i > 0 && entry.Name == entries[i-1].Name {
				return errors.New("目录包含无法核验的对象、名称或同名条目")
			}
			name := path.Join(parent.path, entry.Name)
			if entry.Directory {
				if seen[entry.ID] {
					return errors.New("无法核验重复目录身份")
				}
				seen[entry.ID] = true
				queue = append(queue, folder{entry.ID, name})
			}
			if err := visit(name, entry); err != nil {
				return err
			}
		}
	}
	return nil
}

func validCopyChildName(name string) bool {
	clean, err := davPath(name)
	return err == nil && name != "" && clean == "/"+name && !strings.Contains(name, "/")
}

func relativeDAVPath(m *davMount, clean string) (string, bool) {
	root := "/" + m.Alias
	if clean == root {
		return "/", true
	}
	if strings.HasPrefix(clean, root+"/") {
		return clean[len(root):], true
	}
	return "", false
}

type overwriteSnapshot struct {
	target  *davEntry
	backup  *davEntry
	partial *davEntry
	stage   *davEntry
}

func (o *davOverwrite) snapshot(ctx context.Context) (overwriteSnapshot, error) {
	ctx = o.channelContext(ctx)
	r := o.record
	entries, err := listWithNativeIdentity(directoryLogContext(ctx), o.mount.drive, r.Target.Parent)
	if err != nil {
		return overwriteSnapshot{}, fmt.Errorf("%w：%w", errOverwriteListing, err)
	}
	var s overwriteSnapshot
	for _, item := range []struct {
		name string
		dst  **davEntry
	}{{path.Base(r.Target.Path), &s.target}, {r.Backup, &s.backup}, {r.Partial, &s.partial}, {r.Stage, &s.stage}} {
		if item.name == "" {
			continue
		}
		it, err := uniqueNamedEntry(entries, item.name)
		if err != nil {
			return overwriteSnapshot{}, err
		}
		if it != nil {
			it.Parent = r.Target.Parent
		}
		*item.dst = it
	}
	return s, nil
}

func sameObservedEntry(before, after *davEntry) bool {
	if before == nil {
		return after == nil
	}
	return overwriteValidator(*before).matches(after)
}

func (s overwriteSnapshot) sameAs(other overwriteSnapshot) bool {
	return sameObservedEntry(s.target, other.target) && sameObservedEntry(s.backup, other.backup) &&
		sameObservedEntry(s.partial, other.partial) && sameObservedEntry(s.stage, other.stage)
}

// originalAt checks identity at a known path. A directory's saved subtree
// must also be verified before confirming its rename, restoring or deleting it.
func (o *davOverwrite) originalAt(entry *davEntry) bool {
	r := o.record
	if r.Original.Directory {
		return r.Original.identifies(entry)
	}
	if entry != nil && (r.Phase == overwritePrepared && entry.Name == r.Backup ||
		r.Phase == overwriteRestoring && entry.Name == path.Base(r.Target.Path)) {
		return r.Original.matchesRename(r.Mount.Provider, entry)
	}
	return r.Original.matches(entry)
}

func (o *davOverwrite) verifyDirectorySnapshot(ctx context.Context, s overwriteSnapshot, entry *davEntry, expectedTree string) (overwriteSnapshot, error) {
	tree, err := overwriteTreeVersion(ctx, o.mount.drive, entry.ID)
	if err != nil {
		return overwriteSnapshot{}, err
	}
	if tree != expectedTree {
		return overwriteSnapshot{}, errors.New("目录子树与记录不一致")
	}
	// Make sure the same parent, objects and names remain after the scan.
	current, err := o.targetSnapshot(ctx)
	if err != nil {
		return overwriteSnapshot{}, err
	}
	if !s.sameAs(current) {
		return overwriteSnapshot{}, errors.New("目录核验期间目标、备份或暂存对象发生变化")
	}
	return current, nil
}

func (o *davOverwrite) verifyOriginal(ctx context.Context, s overwriteSnapshot, entry *davEntry) (overwriteSnapshot, error) {
	if !o.originalAt(entry) {
		r := o.record
		if r.Mount.Provider == "wopan" && r.Original.identifies(entry) && r.Original.Proof.FID == "" {
			return overwriteSnapshot{}, errors.New("旧记录缺少联通文件改名前的内容凭据，无法确认版本，请核对备份与目标内容")
		}
		return overwriteSnapshot{}, errors.New("旧目标的对象身份或文件版本不符")
	}
	if o.record.Original.Directory {
		return o.verifyDirectorySnapshot(ctx, s, entry, o.record.BackupTree)
	}
	return s, nil
}

func (o *davOverwrite) saveVerifiedBackup(s overwriteSnapshot, phase string) error {
	r := o.record
	r.Original, r.Phase = overwriteIdentity(*s.backup), phase
	if phase == overwriteRestoring && s.target != nil {
		// A crash may have interrupted COPY after publication but before
		// saving the new ETag. Pin it before moving the result aside.
		r.Result = overwriteIdentity(*s.target)
	}
	if r == o.record {
		return nil
	}
	return o.save(r)
}

func (o *davOverwrite) save(r overwriteRecord) error {
	if err := o.journal.save(r, false); err != nil {
		return err
	}
	o.record = r
	return nil
}

func (o *davOverwrite) setPhase(phase string) error {
	if o.record.Phase == phase {
		return nil
	}
	r := o.record
	r.Phase = phase
	return o.save(r)
}

func (o *davOverwrite) error(err error) error {
	if o.record.NewMove {
		return fmt.Errorf("移动操作 %s（目标 /%s%s，中间路径 /%s%s）：%w", o.record.ID, o.mount.Alias, o.record.Target.Path, o.mount.Alias, o.record.intermediatePath(), err)
	}
	return fmt.Errorf("覆盖操作 %s（目标 %s，备份 %s）：%w", o.record.ID, "/"+o.mount.Alias+o.record.Target.Path, o.record.Backup, err)
}

func (f *davFS) backUpOverwrite(ctx context.Context, s *davRequestState, target davNode) error {
	return f.backUpOverwriteAttempt(ctx, s, target, true)
}

func (f *davFS) backUpOverwriteAttempt(ctx context.Context, s *davRequestState, target davNode, allowNewName bool) error {
	next, err := f.prepareOverwrite(ctx, s, target)
	if err != nil {
		return err
	}
	s.overwrite = next
	ctx = next.channelContext(ctx)
	defer f.invalidate(target.mount)
	original := target.entry
	original.Parent = target.parent
	moveErr := target.mount.drive.Move(ctx, original, "", next.record.Backup)
	if moveErr != nil && channelMayRetry(moveErr) {
		if err := next.journal.remove(next.record.ID); err != nil {
			return davCloudError(ctx, next.error(errors.Join(moveErr, err)))
		}
		s.overwrite = nil
		return davCloudError(ctx, moveErr)
	}
	check, cancel := context.WithTimeout(context.WithoutCancel(ctx), next.record.backupCheckTimeout())
	defer cancel()
	snapshot, err := next.targetSnapshot(check)
	if err == nil && backupNameRefused(target.mount.Provider, moveErr) && snapshot.backup == nil &&
		snapshot.partial == nil && next.record.Original.matches(snapshot.target) {
		if err := next.journal.remove(next.record.ID); err != nil {
			return davCloudError(ctx, next.error(err))
		}
		s.overwrite = nil
		if !allowNewName || ctx.Err() != nil {
			return davCloudError(ctx, moveErr)
		}
		f.invalidate(target.mount)
		logDAV(ctx, runLogEntry{Operation: "重新生成备份名", Source: "联通云盘", Result: "原目标未变", Detail: "云端拒绝本机生成的备份名，已确认未执行改名"})
		return f.backUpOverwriteAttempt(ctx, s, target, false)
	}
	if err != nil || snapshot.target != nil || snapshot.partial != nil {
		return davCloudError(ctx, next.error(errors.Join(errors.New("目标备份结果未确认"), moveErr, err)))
	}
	snapshot, err = next.verifyOriginal(check, snapshot, snapshot.backup)
	if err != nil {
		return davCloudError(ctx, next.error(errors.Join(errors.New("目标备份结果未确认"), moveErr, err)))
	}
	if err := next.saveVerifiedBackup(snapshot, overwriteBackedUp); err != nil {
		return davSpoolError(ctx, next.error(err))
	}
	return ctx.Err()
}

func (f *davFS) prepareOverwrite(ctx context.Context, s *davRequestState, target davNode) (*davOverwrite, error) {
	source, err := f.lookup(ctx, s.source)
	if err != nil {
		return nil, err
	}
	m := target.mount
	src, srcOK := relativeDAVPath(m, s.source)
	dst, dstOK := relativeDAVPath(m, s.destination)
	if !srcOK || !dstOK || source.mount != m || !nativeOverwriteID(target.entry.ID) ||
		s.method == "MOVE" && !nativeOverwriteID(source.entry.ID) {
		return nil, davLocalError(ctx, http.StatusConflict, "无法核对覆盖操作的源目标身份")
	}
	r := overwriteRecord{
		Version:  1,
		ID:       randomKey(),
		Mount:    mountForOverwrite(m),
		Method:   s.method,
		Phase:    overwritePrepared,
		Source:   overwriteLocation{Path: src, Parent: source.parent},
		Target:   overwriteLocation{Path: dst, Parent: target.parent},
		From:     overwriteIdentity(source.entry),
		Original: overwriteIdentity(target.entry),
	}
	r.Backup, r.Partial = overwriteNames(r.ID, dst)
	o := &davOverwrite{journal: f.overwrites, mount: m, record: r}
	if err := o.bindChannel(true); err != nil {
		return nil, davCloudError(ctx, o.error(err))
	}
	ctx = o.channelContext(ctx)
	if o.channel != nil {
		current, err := f.lookup(ctx, s.source)
		if err != nil {
			return nil, err
		}
		if current.mount != m || current.parent != source.parent || !sameObservedEntry(&source.entry, &current.entry) ||
			s.copySource != nil && !sameObservedEntry(s.copySource, &current.entry) {
			return nil, davLocalError(ctx, http.StatusConflict, "执行通道无法核对覆盖操作的源对象身份")
		}
	}
	r = o.record
	if err := o.checkIntermediateFree(ctx); err != nil {
		return nil, err
	}
	snapshot, err := o.targetSnapshot(ctx)
	if err != nil || !r.Original.matches(snapshot.target) || snapshot.backup != nil || snapshot.partial != nil {
		return nil, davCloudError(ctx, o.error(errors.Join(errors.New("覆盖前的目标或暂存名称发生变化"), err)))
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if r.Original.Directory {
		r.BackupTree, err = overwriteTreeVersion(ctx, m.drive, r.Original.ID)
		if err != nil {
			return nil, davCloudError(ctx, o.error(fmt.Errorf("核对旧目录失败：%w", err)))
		}
		// A tree scan can take time. Recheck the original name and parent
		// before recording the rename.
		snapshot, err = o.targetSnapshot(ctx)
		if err != nil || !r.Original.matches(snapshot.target) || snapshot.backup != nil || snapshot.partial != nil {
			return nil, davCloudError(ctx, o.error(errors.Join(errors.New("覆盖前的目标或暂存名称发生变化"), err)))
		}
	}
	o.record = r
	if err := o.journal.save(r, true); err != nil {
		return nil, davSpoolError(ctx, o.error(err))
	}
	return o, nil
}

func overwriteCopyAt(ctx context.Context, name string) *davOverwrite {
	state := davState(ctx)
	if state == nil || state.overwrite == nil || state.method != "COPY" || name != state.destination {
		return nil
	}
	return state.overwrite
}

func stagedCopy(ctx context.Context, name string) *davOverwrite {
	state := davState(ctx)
	if state == nil || state.overwrite == nil || state.overwrite.copyEntries == nil {
		return nil
	}
	if name == state.destination || strings.HasPrefix(name, state.destination+"/") {
		return state.overwrite
	}
	return nil
}

func (o *davOverwrite) copyPath(name string) string {
	target := "/" + o.mount.Alias + o.record.Target.Path
	if name == target {
		return "/"
	}
	return strings.TrimPrefix(name, target)
}

func (o *davOverwrite) lookupStaged(ctx context.Context, name string) (davNode, error) {
	ctx = o.channelContext(ctx)
	rel := o.copyPath(name)
	parent, base := o.record.Target.Parent, o.record.Partial
	if rel != "/" {
		base = path.Base(rel)
		dir := o.copyEntries[path.Dir(rel)]
		if !dir.Directory || !nativeOverwriteID(dir.ID) {
			return davNode{}, davLocalError(ctx, http.StatusConflict, "复制暂存父目录尚未核验")
		}
		parent = dir.ID
	}
	entries, err := listWithNativeIdentity(directoryLogContext(ctx), o.mount.drive, parent)
	if err != nil {
		return davNode{}, davCloudError(ctx, err)
	}
	it, err := uniqueNamedEntry(entries, base)
	if err != nil {
		return davNode{}, davCloudError(ctx, err)
	}
	if expected, created := o.copyEntries[rel]; created && !expected.ownsCopy(it) {
		return davNode{}, davLocalError(ctx, http.StatusConflict, "复制暂存对象已变化")
	}
	if it == nil {
		return davNode{}, os.ErrNotExist
	}
	it.Parent = parent
	return davNode{entry: *it, mount: o.mount, parent: parent}, nil
}

func recordCopiedChild(ctx context.Context, name string, entry davEntry) error {
	o := stagedCopy(ctx, name)
	if o == nil {
		return nil
	}
	if len(o.copyEntries)-1 >= maxOverwriteEntries {
		return davLocalError(ctx, http.StatusInsufficientStorage, "复制目录超过 50000 项核验上限")
	}
	o.copyEntries[o.copyPath(name)] = overwriteValidator(entry)
	return nil
}

func (o *davOverwrite) saveCopyResult(ctx context.Context, entry davEntry, phase string) error {
	r := o.record
	if phase == overwritePublishing && !entry.Directory {
		r.Stage = entry.Name
		// Uploading the COPY body can be slow. A backup changed since its
		// initial rename must not authorize publication at the vacant path.
		probe := *o
		probe.record = r
		s, err := probe.targetSnapshot(ctx)
		if err != nil || s.target != nil || s.partial != nil || !r.Original.matches(s.backup) || !overwriteIdentity(entry).matches(s.stage) {
			return errors.Join(davLocalError(ctx, http.StatusConflict, "COPY 发布前目标、备份或暂存名称已变化"), err)
		}
	}
	if r.Phase == overwritePublishing && !r.ownsCopyTarget(&entry) {
		return davLocalError(ctx, http.StatusConflict, "COPY 发布后的目标身份或内容已变化，保留备份")
	}
	r.Result = overwriteIdentity(entry)
	r.Phase = phase
	if err := o.save(r); err != nil {
		return davSpoolError(ctx, o.error(err))
	}
	return nil
}

func (f *davFS) stageOverwriteDirectory(ctx context.Context, o *davOverwrite) error {
	ctx = o.channelContext(ctx)
	r := o.record
	created, err := o.mount.drive.Mkdir(ctx, r.Target.Parent, r.Partial)
	f.invalidate(o.mount)
	if err != nil {
		return davCloudError(ctx, err)
	}
	s, err := o.snapshot(ctx)
	if err != nil || s.target != nil || !r.Original.matches(s.backup) || !overwriteIdentity(created).identifies(s.partial) {
		return davCloudError(ctx, o.error(errors.Join(errors.New("无法核验复制暂存目录或空目标"), err)))
	}
	if err := o.saveCopyResult(ctx, *s.partial, overwriteBackedUp); err != nil {
		return err
	}
	o.copyEntries = map[string]overwriteObject{"/": o.record.Result}
	return nil
}

func (o *davOverwrite) publishStagedDirectory(ctx context.Context) error {
	ctx = o.channelContext(ctx)
	tree, err := checkedTreeVersion(ctx, o.mount.drive, o.record.Result.ID, o.copyEntries)
	if err != nil {
		return err
	}
	r := o.record
	parent, err := overwriteParent(ctx, o.mount, r.Target)
	if err != nil || parent != r.Target.Parent {
		return errors.Join(errors.New("目标父目录已变化或无法核验"), err)
	}
	s, err := o.snapshot(ctx)
	if err != nil || s.target != nil || !r.Result.identifies(s.partial) || !r.Original.matches(s.backup) {
		return errors.Join(davLocalError(ctx, http.StatusConflict, "复制提交前目标、备份或暂存目录发生变化"), err)
	}
	r.Result, r.ResultTree, r.Phase = overwriteIdentity(*s.partial), tree, overwritePublishing
	if err := o.save(r); err != nil {
		return davSpoolError(ctx, o.error(err))
	}
	s, err = o.targetSnapshot(ctx)
	if err != nil || s.target != nil || !r.Result.identifies(s.partial) || !r.Original.matches(s.backup) {
		return errors.Join(davLocalError(ctx, http.StatusConflict, "复制提交前目标、备份或暂存目录发生变化"), err, o.setPhase(overwriteBackedUp))
	}
	moveErr := o.mount.drive.Move(ctx, *s.partial, "", path.Base(r.Target.Path))
	s, err = o.targetSnapshot(ctx)
	if err != nil || s.partial != nil || !o.record.Result.identifies(s.target) || !r.Original.matches(s.backup) {
		return davCloudError(ctx, o.error(errors.Join(errors.New("无法核验新目录已到达目标"), moveErr, err, o.resetRejectedCopy(moveErr))))
	}
	s, err = o.verifyDirectorySnapshot(ctx, s, s.target, r.ResultTree)
	if err != nil {
		return davCloudError(ctx, o.error(fmt.Errorf("复制发布后的目录内容核验失败：%w", err)))
	}
	return o.saveCopyResult(ctx, *s.target, overwriteBackedUp)
}

func (o *davOverwrite) resetRejectedCopy(err error) error {
	if channelMayRetry(err) {
		return o.setPhase(overwriteBackedUp)
	}
	// Only a definite refusal authorizes automatic rollback. This includes
	// neither a missing acknowledgement nor an acknowledged, invisible write.
	if !backupNameRefused(o.record.Mount.Provider, err) {
		return o.markUncertain()
	}
	return nil
}

func (f *davFS) finishOverwrite(ctx context.Context, state *davRequestState, success bool) error {
	o := state.overwrite
	if o == nil {
		return nil
	}
	var publishErr error
	if success && o.copyEntries != nil {
		publishErr = o.publishStagedDirectory(ctx)
		success = publishErr == nil
	}
	cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), o.record.reconcileTimeout())
	defer cancel()
	defer f.invalidate(o.mount)
	if err := o.reconcile(cleanup, success); err != nil {
		// Only the original client can treat a durable commit as success.
		// The recovery worker must keep retrying until the journal is removed.
		if success && o.journal != nil && o.record.Phase == overwriteCommitted && errors.Is(err, errOverwriteCleanupPending) {
			logDAV(ctx, runLogEntry{Operation: "清理覆盖备份", Source: "云盘写入接口", Result: "已提交，待清理", Path: state.destination, Detail: o.record.Backup, Error: err.Error()})
			return nil
		}
		return o.error(errors.Join(publishErr, err))
	}
	if publishErr != nil {
		return o.error(publishErr)
	}
	return nil
}
