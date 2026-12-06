package service

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/lanyulei/reborn/backend/cicd/internal/biz"
	cc "github.com/lanyulei/reborn/backend/kit/cicdcontract"
)

// 依赖缓存接口的传输参数。归档可达 2 GiB，远超协议监听按 JSON 接口定的超时：
//   - kratos 的单请求超时（server.runner.timeout，缺省 45s）由路由中间件写进 req.Context()，传输改用去掉取消的 ctx
//     加 cacheTransferTimeout 自己的时限（节点断开时流的读写本身会出错，不靠 ctx）；
//   - 连接级 ReadTimeout / WriteTimeout 按整个请求算，传输每读 / 写一块前经 http.ResponseController 把期限往后推 cacheIOStep。
const (
	cacheTransferTimeout = 30 * time.Minute
	cacheIOStep          = 60 * time.Second
	cacheCopyBuffer      = 256 << 10
)

// cacheBegin 缓存接口的公共前置：只接受 POST → Bearer 令牌鉴权。
func (s *RunnerService) cacheBegin(w http.ResponseWriter, req *http.Request) (*biz.Runner, bool) {
	if req.Method != http.MethodPost {
		w.Header().Set("Allow", http.MethodPost)
		writeError(w, http.StatusMethodNotAllowed, "method not allowed")
		return nil, false
	}
	runner, err := s.uc.Authenticate(req.Context(), bearerToken(req))
	if err != nil {
		s.fail(w, req, "", err)
		return nil, false
	}
	return runner, true
}

// cacheContext 传输用的 ctx（见文件头）。
func cacheContext(req *http.Request) (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.WithoutCancel(req.Context()), cacheTransferTimeout)
}

// cacheGet 按键取归档：200 + application/octet-stream（Content-Length、CacheHeaderSha256）；未命中 204。
func (s *RunnerService) cacheGet(w http.ResponseWriter, req *http.Request) {
	runner, ok := s.cacheBegin(w, req)
	if !ok {
		return
	}
	ctx, cancel := cacheContext(req)
	defer cancel()
	rc, size, sha, matched, err := s.cache.Get(ctx, runner, req.Header.Get(cc.CacheHeaderJobID), req.Header.Get(cc.CacheHeaderLease), req.Header.Get(cc.CacheHeaderKey),
		splitRestoreKeys(req.Header.Get(cc.CacheHeaderRestoreKeys)))
	if err != nil {
		s.fail(w, req, runner.ID, err)
		return
	}
	w.Header().Set("Cache-Control", "no-store")
	if rc == nil {
		w.WriteHeader(http.StatusNoContent)
		return
	}
	defer func() { _ = rc.Close() }()
	w.Header().Set("Content-Type", "application/octet-stream")
	w.Header().Set("Content-Length", strconv.FormatInt(size, 10))
	w.Header().Set(cc.CacheHeaderSha256, sha)
	w.Header().Set(cc.CacheHeaderKey, matched)
	w.WriteHeader(http.StatusOK)
	dw := &deadlineWriter{w: w, ctrl: http.NewResponseController(w), log: s.log}
	if _, err := io.CopyBuffer(dw, rc, make([]byte, cacheCopyBuffer)); err != nil {
		s.log.WarnContext(ctx, "write cache object to runner failed", "runner_id", runner.ID, "error", err)
	}
}

// splitRestoreKeys 解析备选前缀头：逗号分隔、去空白、丢空项；个数上限由用例校验（多出的也原样交给它去拒绝）。
func splitRestoreKeys(h string) []string {
	if strings.TrimSpace(h) == "" {
		return nil
	}
	var out []string
	for _, k := range strings.Split(h, ",") {
		if k = strings.TrimSpace(k); k != "" {
			out = append(out, k)
		}
	}
	return out
}

// cachePut 按键存归档：请求体即归档，须带 Content-Length（分块 / 长度未知 → 411）与 CacheHeaderSha256；
// 成功 200；超过单条上限或项目配额 413。
func (s *RunnerService) cachePut(w http.ResponseWriter, req *http.Request) {
	runner, ok := s.cacheBegin(w, req)
	if !ok {
		return
	}
	if req.ContentLength < 0 {
		writeError(w, http.StatusLengthRequired, "content length is required")
		return
	}
	ctx, cancel := cacheContext(req)
	defer cancel()
	body := &deadlineReader{r: req.Body, ctrl: http.NewResponseController(w), log: s.log}
	err := s.cache.Put(ctx, runner, req.Header.Get(cc.CacheHeaderJobID), req.Header.Get(cc.CacheHeaderLease), req.Header.Get(cc.CacheHeaderKey),
		req.ContentLength, req.Header.Get(cc.CacheHeaderSha256), body)
	if err != nil {
		s.fail(w, req, runner.ID, err)
		return
	}
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte("{}\n"))
}

// deadlineWriter 每次写之前把连接的写期限往后推 cacheIOStep；底层不支持（ErrNotSupported）时只记一次日志、不再尝试。
type deadlineWriter struct {
	w           io.Writer
	ctrl        *http.ResponseController
	log         *slog.Logger
	unsupported bool
}

func (d *deadlineWriter) Write(p []byte) (int, error) {
	if !d.unsupported {
		if err := d.ctrl.SetWriteDeadline(time.Now().Add(cacheIOStep)); err != nil {
			d.unsupported = true
			if !errors.Is(err, http.ErrNotSupported) {
				return 0, err
			}
			d.log.Warn("response writer does not support write deadlines; large cache transfers may hit the server write timeout")
		}
	}
	return d.w.Write(p)
}

// deadlineReader 每次读之前把连接的读期限往后推 cacheIOStep（同 deadlineWriter）。
type deadlineReader struct {
	r           io.Reader
	ctrl        *http.ResponseController
	log         *slog.Logger
	unsupported bool
}

func (d *deadlineReader) Read(p []byte) (int, error) {
	if !d.unsupported {
		if err := d.ctrl.SetReadDeadline(time.Now().Add(cacheIOStep)); err != nil {
			d.unsupported = true
			if !errors.Is(err, http.ErrNotSupported) {
				return 0, err
			}
			d.log.Warn("request body does not support read deadlines; large cache uploads may hit the server read timeout")
		}
	}
	return d.r.Read(p)
}
