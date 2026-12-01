package main

import (
	"context"
	"errors"
	"fmt"
	"iter"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
)

// Each channel owns its object IDs. Translation uses the verified account and
// an unambiguous path; never pass website IDs to the mini-app API or vice versa.
type cloudChannel struct {
	name, root string
	drive      davDrive
	key        cloudChannelID
}
type cloudChannelID string

const (
	mobileWebChannel   cloudChannelID = "mobile-web"
	mobileBoundChannel cloudChannelID = "mobile-bound"
)

type cloudChannelNode struct {
	source int
	entry  davEntry
	path   []string
}

// cloudChannelParent 是读取或创建条目时保存的不可变父目录证明，用于核对之后的路径变化。
type cloudChannelParent struct {
	wrapper, native string
	path            []string
}
type cloudChannelDrive struct {
	channels []cloudChannel
	// Set once before publishing a subdirectory mount. Paths stay relative to
	// the account root so exact mutations can verify the original parent.
	mountRoot *mobileMountRoot
	rootError error // Unverified native drives can back a read-only OpenList fallback.
	mu        sync.Mutex
	nodes     map[string]cloudChannelNode
}

func cloudChannelKey(source int, id string) string {
	return fmt.Sprintf("channel%d:%s", source, id)
}

func cloudChannelIndex(id string) (int, bool) {
	rest, ok := strings.CutPrefix(id, "channel")
	number, native, separated := strings.Cut(rest, ":")
	i, err := strconv.Atoi(number)
	return i, ok && separated && err == nil && i >= 0 && native != "" && cloudChannelKey(i, native) == id
}

type cloudChannelBinding struct {
	drive  *cloudChannelDrive
	source int
}

type cloudChannelBindingKey struct{}

func (b *cloudChannelBinding) context(ctx context.Context) context.Context {
	if b == nil || cloudChannelFromContext(ctx) == b {
		return ctx
	}
	return context.WithValue(ctx, cloudChannelBindingKey{}, b)
}

func cloudChannelFromContext(ctx context.Context) *cloudChannelBinding {
	binding, _ := ctx.Value(cloudChannelBindingKey{}).(*cloudChannelBinding)
	return binding
}

func (d *cloudChannelDrive) binding(ctx context.Context) *cloudChannelBinding {
	if bound := cloudChannelFromContext(ctx); bound != nil && bound.drive == d {
		return bound
	}
	return nil
}

func (d *cloudChannelDrive) availableRoutes(ctx context.Context) iter.Seq2[int, cloudChannel] {
	return func(yield func(int, cloudChannel) bool) {
		if root := d.mountRoot; root != nil {
			yield(root.source, d.channels[root.source])
			return
		}
		if bound := d.binding(ctx); bound != nil {
			yield(bound.source, d.channels[bound.source])
			return
		}
		for i, channel := range d.channels {
			if !yield(i, channel) {
				return
			}
		}
	}
}

func (d *cloudChannelDrive) objectKey(source int, id string) string {
	if root := d.mountRoot; root != nil && root.nativeIDs && root.source == source {
		return id
	}
	return cloudChannelKey(source, id)
}

func (d *cloudChannelDrive) rememberNode(source int, e davEntry, path []string, name string) string {
	key := d.objectKey(source, e.ID)
	d.mu.Lock()
	d.nodes[key] = cloudChannelNode{source, e, append(append([]string(nil), path...), name)}
	d.mu.Unlock()
	return key
}

func (d *cloudChannelDrive) remember(source int, e davEntry, parent *cloudChannelParent, name string) davEntry {
	e.Parent = parent.native
	e.ID = d.rememberNode(source, e, parent.path, name)
	e.Parent, e.channelParent = parent.wrapper, parent
	return e
}

func (d *cloudChannelDrive) checkMountChild(entry davEntry, parent string) error {
	if root := d.mountRoot; root != nil && (entry.ID == "" || entry.ID == "/" || entry.ID == "root" ||
		entry.ID == root.entry.ID || entry.Parent != "" && entry.Parent != parent) {
		return errors.New("子目录返回的子对象身份或父目录无效")
	}
	return nil
}

func (d *cloudChannelDrive) node(id string) (cloudChannelNode, bool) {
	if d.rootError != nil {
		return cloudChannelNode{}, false
	}
	if root := d.mountRoot; root != nil && id == root.configured {
		return root.cloudChannelNode, true
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	n, ok := d.nodes[id]
	return n, ok && id == d.objectKey(n.source, n.entry.ID)
}

func (c cloudChannel) resolvePath(ctx context.Context, path []string) (davEntry, error) {
	current := davEntry{Item: Item{ID: c.root, Directory: true}}
	for _, name := range path {
		if err := ctx.Err(); err != nil {
			return davEntry{}, err
		}
		if !current.Directory || current.ID == "" {
			return davEntry{}, errors.New("通道父路径缺少目录身份")
		}
		entries, err := c.drive.List(ctx, current.ID)
		if err != nil {
			return davEntry{}, err
		}
		next, err := uniqueNamedEntry(entries, name)
		if err != nil {
			return davEntry{}, err
		}
		if next == nil {
			return davEntry{}, errors.New("通道尚未返回同路径对象")
		}
		if next.ID == "" || next.ID == "/" || next.ID == "root" || next.Parent != "" && next.Parent != current.ID {
			return davEntry{}, errors.New("通道目录条目的身份或父目录无效")
		}
		next.Parent = current.ID
		current = *next
	}
	return current, nil
}

// Start inside the mounted directory, even if its former account path now
// leads to a replacement. Node paths and rename proofs include the prefix.
func (d *cloudChannelDrive) resolveNodePath(ctx context.Context, source int, path []string) (davEntry, error) {
	channel := d.channels[source]
	if root := d.mountRoot; root != nil {
		if source != root.source || len(path) < len(root.path) || !slices.Equal(path[:len(root.path)], root.path) {
			return davEntry{}, errors.New("对象路径不在已绑定的挂载目录内")
		}
		channel.root = root.entry.ID
		path = path[len(root.path):]
	}
	return channel.resolvePath(ctx, path)
}

func (d *cloudChannelDrive) resolve(ctx context.Context, id string, source int, write bool) (davEntry, []string, error) {
	if d.rootError != nil {
		return davEntry{}, nil, d.rootError
	}
	if root := d.mountRoot; root != nil {
		bound := d.binding(ctx)
		if source != root.source || bound != nil && bound.source != source {
			return davEntry{}, nil, errors.New("操作通道与挂载根目录不一致")
		}
		if id == "/" || id == "root" {
			return davEntry{}, nil, errors.New("子目录挂载不能访问账号根目录")
		}
	}
	c := d.channels[source]
	if id == "/" || id == "root" {
		return davEntry{Item: Item{ID: c.root, Directory: true}}, nil, nil
	}
	n, ok := d.node(id)
	if !ok {
		return davEntry{}, nil, errors.New("目录映射已失效，请刷新目录")
	}
	if n.source == source {
		if d.mountRoot == nil || id == d.mountRoot.configured {
			return n.entry, n.path, nil
		}
		// The DAV cache or an open handle may predate an upstream move.
		found, err := d.resolveNodePath(ctx, source, n.path)
		if err != nil {
			return davEntry{}, nil, err
		}
		if found.ID != n.entry.ID || found.Directory != n.entry.Directory {
			return davEntry{}, nil, errors.New("挂载目录内的原路径已更换对象")
		}
		return found, n.path, nil
	}
	if d.binding(ctx) != nil {
		return davEntry{}, nil, errors.New("对象不属于覆盖操作绑定的通道")
	}
	found, err := c.resolvePath(ctx, n.path)
	if err != nil {
		return davEntry{}, nil, err
	}
	if found.Directory != n.entry.Directory || (!found.Directory && found.Size != n.entry.Size) {
		return davEntry{}, nil, errors.New("备用渠道对象与当前目录快照不一致")
	}
	if !found.Directory && write && (n.entry.ContentVersion == "" || found.ContentVersion != n.entry.ContentVersion) {
		return davEntry{}, nil, errors.New("备用写入渠道无法核验同一文件版本，请刷新后重试")
	}
	return found, n.path, nil
}

func (d *cloudChannelDrive) list(ctx context.Context, source int, parent *cloudChannelParent) ([]davEntry, error) {
	entries, err := d.channels[source].drive.List(ctx, parent.native)
	if err != nil {
		return nil, err
	}
	out := make([]davEntry, 0, len(entries))
	for _, e := range entries {
		if err := d.checkMountChild(e, parent.native); err != nil {
			return nil, err
		}
		out = append(out, d.remember(source, e, parent, e.Name))
	}
	return out, nil
}

func (d *cloudChannelDrive) List(ctx context.Context, id string) ([]davEntry, error) {
	var failures []string
	for i, c := range d.availableRoutes(ctx) {
		parent, path, err := d.resolve(ctx, id, i, false)
		if err == nil {
			var entries []davEntry
			entries, err = d.list(ctx, i, &cloudChannelParent{id, parent.ID, path})
			if err == nil {
				return entries, nil
			}
		}
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		failures = append(failures, c.name+"："+err.Error())
	}
	return nil, errors.New(strings.Join(failures, "；"))
}

// ListExact 使用目录 ID 所属的通道。无通道 ID 的挂载根由覆盖事务指定通道。
func (d *cloudChannelDrive) ListExact(ctx context.Context, id string) ([]davEntry, error) {
	if id == "/" || id == "root" {
		return d.List(ctx, id)
	}
	n, ok := d.node(id)
	if !ok || !n.entry.Directory {
		return nil, errors.New("缺少原生目录身份，无法指定通道查询")
	}
	if bound := d.binding(ctx); bound != nil && n.source != bound.source {
		return nil, errors.New("目录不属于覆盖操作绑定的通道")
	}
	if d.mountRoot != nil {
		return d.List(ctx, id)
	}
	return d.list(ctx, n.source, &cloudChannelParent{id, n.entry.ID, n.path})
}

// A cached DAV lookup and the channel's node index may have been populated
// by different listings. Check the observed path against the request's path.
func (d *cloudChannelDrive) matchesRenameParent(root, relative string, proof *cloudChannelParent) bool {
	if proof == nil {
		return false
	}
	var rootPath []string
	if root != "/" && root != "root" {
		node, ok := d.node(root)
		if !ok || !node.entry.Directory {
			return false
		}
		rootPath = node.path
	}
	if len(proof.path) < len(rootPath) || !slices.Equal(proof.path[:len(rootPath)], rootPath) {
		return false
	}
	var expected []string
	if relative != "/" {
		expected = strings.Split(strings.TrimPrefix(relative, "/"), "/")
	}
	return slices.Equal(proof.path[len(rootPath):], expected)
}

func (d *cloudChannelDrive) ReadRoutes(ctx context.Context, e davEntry) []readRoute {
	routes := []readRoute{}
	for i, c := range d.availableRoutes(ctx) {
		routes = append(routes, readRoute{Name: c.name, Resolve: func(ctx context.Context) (readTarget, error) {
			native, _, err := d.resolve(ctx, e.ID, i, false)
			if err != nil {
				return readTarget{}, err
			}
			u, err := c.drive.URL(ctx, native)
			return readTarget{URL: u}, err
		}})
	}
	return routes
}
func (d *cloudChannelDrive) URL(ctx context.Context, e davEntry) (string, error) {
	var err error
	for _, r := range d.ReadRoutes(ctx, e) {
		var t readTarget
		t, err = r.Resolve(ctx)
		if err == nil {
			return t.URL, nil
		}
		if ctx.Err() != nil {
			return "", ctx.Err()
		}
	}
	return "", err
}
func channelMayRetry(err error) bool {
	var uncertain *davMutationError
	if errors.As(err, &uncertain) {
		return false
	}
	var not *davNotExecuted
	return errors.As(err, &not) || confirmedMutationRejection(err)
}
func (d *cloudChannelDrive) create(ctx context.Context, parent, name string, file *os.File) (davEntry, error) {
	var last error
	for i, c := range d.availableRoutes(ctx) {
		p, path, err := d.resolve(ctx, parent, i, true)
		if err != nil {
			last = err
			continue
		}
		var e davEntry
		if file == nil {
			e, err = c.drive.Mkdir(ctx, p.ID, name)
		} else {
			e, err = c.drive.Upload(ctx, p.ID, name, file)
		}
		if err == nil {
			if err := d.checkMountChild(e, p.ID); err != nil {
				return davEntry{}, mutationFailure(err, "核验子目录中的新对象", true)
			}
			return d.remember(i, e, &cloudChannelParent{parent, p.ID, path}, name), nil
		}
		last = err
		if !channelMayRetry(err) || ctx.Err() != nil {
			return davEntry{}, err
		}
	}
	return davEntry{}, last
}
func (d *cloudChannelDrive) Mkdir(ctx context.Context, p, n string) (davEntry, error) {
	return d.create(ctx, p, n, nil)
}
func (d *cloudChannelDrive) Upload(ctx context.Context, p, n string, f *os.File) (davEntry, error) {
	return d.create(ctx, p, n, f)
}
func (d *cloudChannelDrive) Remove(ctx context.Context, e davEntry) error {
	var last error
	for i, c := range d.availableRoutes(ctx) {
		native, _, err := d.resolve(ctx, e.ID, i, true)
		if err != nil {
			last = err
			continue
		}
		err = c.drive.Remove(ctx, native)
		if err == nil {
			return nil
		}
		last = err
		if !channelMayRetry(err) || ctx.Err() != nil {
			return err
		}
	}
	return last
}

func (d *cloudChannelDrive) rememberMove(source int, entry davEntry, parent, name string, path []string) {
	entry.Parent, entry.Name = parent, name
	d.rememberNode(source, entry, path, name)
}

func (d *cloudChannelDrive) exactObject(ctx context.Context, e davEntry) (cloudChannelNode, error) {
	n, ok := d.node(e.ID)
	proof := e.channelParent
	if !ok || proof == nil || e.Parent != proof.wrapper || proof.native == "" || proof.native != n.entry.Parent {
		return cloudChannelNode{}, &davNotExecuted{errors.New("原生对象或原父目录已变化，未执行写入")}
	}
	if bound := d.binding(ctx); bound != nil && n.source != bound.source {
		return cloudChannelNode{}, &davNotExecuted{errors.New("对象不属于覆盖操作绑定的通道")}
	}
	c := d.channels[n.source]
	readCtx := directoryLogContext(ctx)
	parent, err := d.resolveNodePath(readCtx, n.source, proof.path)
	if err != nil {
		return cloudChannelNode{}, &davNotExecuted{fmt.Errorf("无法核对%s的原父目录：%w", c.name, err)}
	}
	if !parent.Directory || parent.ID != proof.native {
		return cloudChannelNode{}, &davNotExecuted{errors.New("原路径的父目录已变化，未执行写入")}
	}
	entries, err := c.drive.List(readCtx, parent.ID)
	if err != nil {
		return cloudChannelNode{}, &davNotExecuted{fmt.Errorf("无法核对%s的原目录：%w", c.name, err)}
	}
	current, err := uniqueNamedEntry(entries, e.Name)
	if err != nil {
		return cloudChannelNode{}, &davNotExecuted{err}
	}
	if current == nil || current.ID != n.entry.ID || current.Directory != e.Directory ||
		e.ContentVersion != "" && current.ContentVersion != e.ContentVersion {
		return cloudChannelNode{}, &davNotExecuted{errors.New("原目录中的对象已变化，未执行写入")}
	}
	if err := ctx.Err(); err != nil {
		return cloudChannelNode{}, &davNotExecuted{err}
	}
	current.Parent = parent.ID
	n.entry = *current
	return n, nil
}

// RemoveExact 在对象 ID 所属的通道重新核验身份和版本，再删除对象。
func (d *cloudChannelDrive) RemoveExact(ctx context.Context, e davEntry) error {
	n, err := d.exactObject(ctx, e)
	if err != nil {
		return err
	}
	current := n.entry
	current.ID = e.ID
	if !sameCheckpointObject(e, current) {
		return &davNotExecuted{errors.New("对象版本已变化，未执行删除")}
	}
	return d.channels[n.source].drive.Remove(ctx, n.entry)
}

func (d *cloudChannelDrive) rename(ctx context.Context, e davEntry, name string) error {
	n, err := d.exactObject(ctx, e)
	if err != nil {
		return err
	}
	c := d.channels[n.source]
	if err := c.drive.Move(ctx, n.entry, "", name); err != nil {
		if channelMayRetry(err) {
			return &davNotExecuted{fmt.Errorf("%s未执行改名，其他通道无法核验同一对象：%w", c.name, err)}
		}
		return err
	}
	d.rememberMove(n.source, n.entry, n.entry.Parent, name, e.channelParent.path)
	return nil
}

func (d *cloudChannelDrive) Move(ctx context.Context, e davEntry, parent, name string) error {
	if parent == "" {
		return d.rename(ctx, e, name)
	}
	var last error
	for i, c := range d.availableRoutes(ctx) {
		native, _, err := d.resolve(ctx, e.ID, i, true)
		if err != nil {
			last = err
			continue
		}
		p, path, err := d.resolve(ctx, parent, i, true)
		if err != nil {
			last = err
			continue
		}
		err = c.drive.Move(ctx, native, p.ID, name)
		if err == nil {
			d.rememberMove(i, native, p.ID, name, path)
			return nil
		}
		last = err
		if !channelMayRetry(err) || ctx.Err() != nil {
			return err
		}
	}
	if last == nil {
		last = errors.New("没有可用的移动或重命名通道")
	}
	return &davNotExecuted{last}
}
