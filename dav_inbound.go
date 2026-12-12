package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"
)

const (
	davBodyIdleTimeout      = 90 * time.Second
	davExpectedLengthHeader = "X-Expected-Entity-Length"
	davLengthRequired       = "纯内存上传需要客户端提供文件总长度（Content-Length 或 " + davExpectedLengthHeader + "）"
)

// CD2 sends the file size separately from HTTP framing. Never change the
// transport's ContentLength: chunked requests must still reach their real EOF.
func davUploadSize(r *http.Request) (int64, error) {
	values := r.Header.Values(davExpectedLengthHeader)
	if len(values) == 0 {
		return r.ContentLength, nil
	}
	if len(values) != 1 {
		return -1, errors.New(davExpectedLengthHeader + " 不能重复")
	}
	n, err := strconv.ParseUint(values[0], 10, 63)
	if err != nil {
		return -1, errors.New(davExpectedLengthHeader + " 必须为非负十进制字节数")
	}
	if r.ContentLength >= 0 && r.ContentLength != int64(n) {
		return -1, errors.New(davExpectedLengthHeader + " 与 Content-Length 不一致")
	}
	return int64(n), nil
}

func davUploadDetail(r *http.Request, size int64) string {
	source := "Content-Length"
	if size < 0 {
		source = "未知"
	} else if r.ContentLength < 0 {
		source = davExpectedLengthHeader
	}
	detail := "文件总长度来源 " + source
	if len(r.TransferEncoding) != 0 {
		detail += "，传输编码 " + strings.Join(r.TransferEncoding, ", ")
	}
	return detail
}

type davBody struct {
	io.ReadCloser
	state         *davRequestState
	ctx           context.Context
	detail        string
	started, last time.Time
}

func (b *davBody) Read(p []byte) (int, error) {
	if b.started.IsZero() {
		b.started, b.last = time.Now(), time.Now()
		logDAV(b.ctx, runLogEntry{Operation: "接收客户端正文", Source: "第三方客户端", Result: "开始", Bytes: max(int64(0), b.state.expectedSize), Detail: b.detail})
	}
	n, e := b.readChecked(p)
	if b.ctx != nil && (time.Since(b.last) >= time.Second || e != nil) {
		b.last = time.Now()
		entry := runLogEntry{Operation: "接收客户端正文", Source: "第三方客户端", Result: "接收中", ReceivedBytes: b.state.bodyBytes, DurationMs: time.Since(b.started).Milliseconds(), BytesPerSecond: rateFor(b.state.bodyBytes, time.Since(b.started))}
		if e == io.EOF {
			entry.Result = "已接收"
		} else if e != nil {
			entry.Result, entry.Error = "失败", e.Error()
		}
		logDAV(b.ctx, entry)
	}
	if e != nil && e != io.EOF {
		b.state.aborted = true
		b.state.err = e
	}
	return n, e
}

func (b *davBody) readChecked(p []byte) (int, error) {
	n, err := b.ReadCloser.Read(p)
	s := b.state
	s.bodyBytes += int64(n)
	// Hold the last bytes until EOF. A LimitReader would hide excess chunks
	// and a missing terminator, possibly completing the last cloud part.
	if err == nil && n > 0 && s.bodyBytes == s.expectedSize {
		var extra [1]byte
		var count int
		count, err = io.ReadFull(b.ReadCloser, extra[:])
		s.bodyBytes += int64(count)
	}
	if err != nil && err != io.EOF {
		// io.Copy writes n bytes even on error. Keep the failed block out of
		// the upload and preserve the existing timeout and size-limit status.
		var status *davStatusError
		var limit *http.MaxBytesError
		var cloud *davUpstreamError
		if errors.As(err, &status) || errors.As(err, &limit) || errors.As(err, &cloud) {
			return 0, err
		}
		return 0, &davStatusError{Code: http.StatusBadRequest, Message: "客户端上传正文读取失败", Err: err}
	}
	if s.expectedSize >= 0 && (s.bodyBytes > s.expectedSize || err == io.EOF && s.bodyBytes != s.expectedSize) {
		return 0, &davStatusError{Code: http.StatusBadRequest, Message: "上传正文与声明长度不符"}
	}
	return n, err
}

// Arm the socket deadline only while waiting for client bytes. Cloud writes,
// queueing and memory backpressure between reads do not consume this timeout.
type davInboundBody struct {
	io.ReadCloser
	controller  *http.ResponseController
	writer      http.ResponseWriter
	timeout     time.Duration
	remaining   int64
	done        bool
	readMu      sync.Mutex
	reading     bool
	interrupted error
}

type davInboundKey struct{}

// A canceled uploader can be blocked inside the client socket read. Wake
// only its current Read; never set a deadline on a later keep-alive request.
func (b *davInboundBody) interrupt(err error) {
	b.readMu.Lock()
	defer b.readMu.Unlock()
	if b.interrupted == nil {
		b.interrupted = err
	}
	if b.reading {
		_ = b.controller.SetReadDeadline(time.Now())
	}
}

func newDAVInboundBody(w http.ResponseWriter, r *http.Request, timeout time.Duration) *davInboundBody {
	if timeout <= 0 {
		timeout = davBodyIdleTimeout
	}
	return &davInboundBody{ReadCloser: r.Body, controller: http.NewResponseController(w), writer: w, timeout: timeout, remaining: r.ContentLength, done: r.Body == nil || r.Body == http.NoBody}
}

func (b *davInboundBody) Read(p []byte) (int, error) {
	b.readMu.Lock()
	if b.interrupted != nil {
		b.readMu.Unlock()
		return 0, b.interrupted
	}
	if err := b.controller.SetReadDeadline(time.Now().Add(b.timeout)); err != nil && !errors.Is(err, http.ErrNotSupported) {
		b.readMu.Unlock()
		return 0, err
	}
	b.reading = true
	b.readMu.Unlock()
	n, err := b.ReadCloser.Read(p)
	b.readMu.Lock()
	b.reading = false
	_ = b.controller.SetReadDeadline(time.Time{})
	interrupted := b.interrupted
	b.readMu.Unlock()
	if interrupted != nil {
		return n, interrupted
	}
	if b.remaining >= 0 {
		b.remaining -= int64(n)
	}
	if err == io.EOF || b.remaining == 0 {
		b.done = true
	}
	var timeout net.Error
	if errors.As(err, &timeout) && timeout.Timeout() {
		b.done = false
		return n, &davStatusError{Code: http.StatusRequestTimeout, Message: fmt.Sprintf("客户端正文连续 %s 无数据，请求已终止", b.timeout), Err: err}
	}
	return n, err
}

func (b *davInboundBody) Close() error {
	b.finish()
	return b.ReadCloser.Close()
}

func (b *davInboundBody) finish() {
	if !b.done {
		b.writer.Header().Set("Connection", "close")
		// net/http closes the original body after flushing the response, even
		// with Connection: close. Bound that final drain as well.
		_ = b.controller.SetReadDeadline(time.Now())
	}
}
