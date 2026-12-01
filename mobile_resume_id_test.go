package main

import (
	"bytes"
	"encoding/xml"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"path"
	"testing"
)

type mobileResumeTask struct {
	parent, name string
	body         []byte
}

type mobileResumeCloud struct {
	*fakeDAVDrive
	api    *httptest.Server
	tasks  map[string]*mobileResumeTask
	ranges map[string]int
}

func newMobileResumeCloud(t *testing.T) *mobileResumeCloud {
	t.Helper()
	c := &mobileResumeCloud{fakeDAVDrive: newFakeDAV(t), tasks: map[string]*mobileResumeTask{}, ranges: map[string]int{}}
	c.api = httptest.NewServer(http.HandlerFunc(c.serve))
	t.Cleanup(c.api.Close)
	return c
}

func (c *mobileResumeCloud) boundDrive(t *testing.T) *mobileDAVDrive {
	t.Helper()
	cfg := defaultConfig("mobile")
	cfg.Transport, cfg.BaseURL, cfg.IncludeDirectories = "direct", c.api.URL, true
	cfg.Mobile = MobileConfig{AppID: "fixture", AppSecret: "fixture", AccessToken: "fixture", DeviceID: "fixture"}
	client, err := newClient(cfg, "")
	if err != nil {
		t.Fatal(err)
	}
	return &mobileDAVDrive{originalDAVDrive: originalDAVDrive{client: client}, direct: client}
}

func (c *mobileResumeCloud) serve(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path == "/parts" {
		c.receivePart(w, r)
		return
	}
	var req struct {
		Catalog     string `xml:"catalogID"`
		Parent      string `xml:"parentCatalogID"`
		UploadName  string `xml:"uploadContentList>uploadContentInfo>contentName"`
		Content     string `xml:"contentID"`
		ContentName string `xml:"contentName"`
		DeleteID    string `xml:"contentIDs>ID"`
	}
	if err := xml.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	switch path.Base(r.URL.Path) {
	case "getdisk":
		items, _ := c.List(r.Context(), req.Catalog)
		var dirs, files []map[string]any
		for _, it := range items {
			if it.Directory {
				dirs = append(dirs, map[string]any{"catalogID": it.ID, "catalogName": it.Name})
			} else {
				files = append(files, map[string]any{"contentID": it.ID, "contentName": it.Name, "contentSize": it.Size})
			}
		}
		respondJSON(w, 200, map[string]any{"resultCode": "0", "getDiskResult": map[string]any{
			"isCompleted": "1", "catalogList": map[string]any{"catalogInfo": dirs}, "contentList": map[string]any{"contentInfo": files},
		}})
	case "pcUploadFileRequest":
		c.mu.Lock()
		task := fmt.Sprintf("task-%d", len(c.tasks)+1)
		c.tasks[task] = &mobileResumeTask{parent: req.Parent, name: req.UploadName}
		c.mu.Unlock()
		respondJSON(w, 200, map[string]any{"resultCode": "0", "uploadResult": map[string]any{
			"redirectionUrl": c.api.URL + "/parts", "uploadTaskID": task,
			"newContentIDList": map[string]any{"newContent": map[string]any{"contentID": task, "contentName": req.UploadName, "isNeedUpload": "1"}},
		}})
	case "updateContentInfo":
		if err := c.Move(r.Context(), davEntry{Item: Item{ID: req.Content}}, "", req.ContentName); err != nil {
			http.Error(w, err.Error(), http.StatusNotFound)
			return
		}
		io.WriteString(w, `{"resultCode":"0"}`)
	case "delCatalogContent":
		c.Remove(r.Context(), davEntry{Item: Item{ID: req.DeleteID}})
		io.WriteString(w, `{"resultCode":"0"}`)
	case "downloadRequest":
		respondJSON(w, 200, map[string]any{"resultCode": "0", "String": c.server.URL + "/" + req.Content})
	default:
		http.NotFound(w, r)
	}
}

func (c *mobileResumeCloud) receivePart(w http.ResponseWriter, r *http.Request) {
	part, err := io.ReadAll(r.Body)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	id, key := r.Header.Get("uploadtaskID"), r.Header.Get("Range")
	task := c.tasks[id]
	var start, end int
	c.ranges[key]++
	if _, err := fmt.Sscanf(key, "bytes=%d-%d", &start, &end); err != nil || task == nil || start != len(task.body) || end-start+1 != len(part) {
		http.Error(w, "invalid upload task or range", http.StatusBadRequest)
		return
	}
	if start != 0 && c.ranges[key] == 1 {
		http.Error(w, "interrupted", http.StatusBadRequest)
		return
	}
	task.body = append(task.body, part...)
	if r.Header.Get("rangeType") == "2" {
		c.entries[id] = davEntry{Item: Item{ID: id, Name: task.name, Size: int64(len(task.body))}}
		c.contents[id], c.parents[id] = task.body, task.parent
	}
	io.WriteString(w, `{"resultCode":"0"}`)
}

func TestMobileSubmountResumesFullPUTAcrossIDForms(t *testing.T) {
	for _, channels := range []string{"bound-only", "web-and-bound"} {
		for _, form := range []string{"bare-to-prefixed", "prefixed-to-bare"} {
			for _, nested := range []bool{false, true} {
				t.Run(fmt.Sprintf("%s/%s/nested=%t", channels, form, nested), func(t *testing.T) {
					testMobileResumeFullPUT(t, channels == "web-and-bound", form == "prefixed-to-bare", nested)
				})
			}
		}
	}
}

func testMobileResumeFullPUT(t *testing.T, dual, prefixedFirst, nested bool) {
	const partSize = 5 << 20
	body := append(bytes.Repeat([]byte("abcd"), partSize/4), []byte("last part")...)
	firstRange := fmt.Sprintf("bytes=0-%d", partSize-1)
	lastRange := fmt.Sprintf("bytes=%d-%d", partSize, len(body)-1)
	cloud := newMobileResumeCloud(t)
	dir, err := cloud.Mkdir(t.Context(), "root", "published")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := cloud.Mkdir(t.Context(), dir.ID, "child"); err != nil {
		t.Fatal(err)
	}
	spool := t.TempDir()
	mount := func(root string) *httptest.Server {
		t.Helper()
		server, fake, fs := testDAVService(t, true)
		fs.spool = spool
		m := fs.mounts[0]
		m.Provider, m.Alias, m.Root, m.drive = "mobile", "mobile", root, cloud.boundDrive(t)
		if dual {
			web := &mobileMountTestDrive{fakeDAVDrive: fake}
			m.drive = &cloudChannelDrive{channels: mobileChannels(web, m.drive)}
			t.Cleanup(func() {
				// Only bare-ID discovery needs to inspect the empty web account.
				wantLists := 0
				if root == dir.ID {
					wantLists = 1
				}
				if web.writes != 0 || web.urls != 0 || len(web.lists) != wantLists || wantLists == 1 && web.lists[0] != "/" {
					t.Errorf("unexpected web channel activity for %q: lists=%v writes=%d urls=%d", root, web.lists, web.writes, web.urls)
				}
			})
		}
		proof, err := prepareMobileSubmount(t.Context(), m, nil)
		if err != nil || proof == nil || proof.Channel != mobileBoundChannel || proof.NativeID != dir.ID || proof.NativeIDs != (!dual && root == dir.ID) {
			t.Fatalf("unexpected binding for %q: proof=%+v err=%v", root, proof, err)
		}
		return server
	}
	firstRoot, nextRoot := dir.ID, "channel1:"+dir.ID
	if prefixedFirst {
		firstRoot, nextRoot = nextRoot, firstRoot
	}
	target := "/mobile/file.bin"
	if nested {
		target = "/mobile/child/file.bin"
	}
	checkTraffic := func(wantLast int) {
		t.Helper()
		cloud.mu.Lock()
		defer cloud.mu.Unlock()
		if len(cloud.tasks) != 1 || len(cloud.ranges) != 2 || cloud.ranges[firstRange] != 1 || cloud.ranges[lastRange] != wantLast {
			t.Fatalf("want one task, first range once, last range %d times: tasks=%d ranges=%v", wantLast, len(cloud.tasks), cloud.ranges)
		}
	}
	first := mount(firstRoot)
	code, msg, _ := davRequest(t, first.URL, "PUT", target, bytes.NewReader(body), nil)
	first.Close()
	if code < 400 {
		t.Fatalf("interrupted PUT: %d %s", code, msg)
	}
	checkTraffic(1)
	next := mount(nextRoot)
	code, msg, _ = davRequest(t, next.URL, "PUT", target, bytes.NewReader(body), nil)
	if code != http.StatusCreated {
		t.Fatalf("replayed PUT: %d %s", code, msg)
	}
	got := wantDAV(t, next.URL, "GET", target, "", 200, nil)
	if !bytes.Equal(got, body) {
		t.Fatal("GET returned different bytes after retry")
	}
	checkTraffic(2)
}
