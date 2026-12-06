package service

import (
	"io"
	"net/http"
	"strconv"

	cc "github.com/lanyulei/reborn/backend/kit/cicdcontract"
)

// 制品接口（builtin/upload-artifact / download-artifact）的传输：与依赖缓存同构（见 cache.go 文件头的超时说明），
// 作业与租约在请求头（CacheHeaderJobID / CacheHeaderLease），制品名在 ArtifactHeaderName。

// artifactGet 取同一运行里的制品：200 + application/octet-stream（Content-Length、CacheHeaderSha256）；不存在 204。
func (s *RunnerService) artifactGet(w http.ResponseWriter, req *http.Request) {
	runner, ok := s.cacheBegin(w, req)
	if !ok {
		return
	}
	ctx, cancel := cacheContext(req)
	defer cancel()
	rc, size, sha, err := s.artifacts.Get(ctx, runner, req.Header.Get(cc.CacheHeaderJobID), req.Header.Get(cc.CacheHeaderLease), req.Header.Get(cc.ArtifactHeaderName))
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
	w.WriteHeader(http.StatusOK)
	dw := &deadlineWriter{w: w, ctrl: http.NewResponseController(w), log: s.log}
	if _, err := io.CopyBuffer(dw, rc, make([]byte, cacheCopyBuffer)); err != nil {
		s.log.WarnContext(ctx, "write artifact object to runner failed", "runner_id", runner.ID, "error", err)
	}
}

// artifactPut 存制品：请求体即归档，须带 Content-Length（411）与 CacheHeaderSha256；可选 ArtifactHeaderEntries。
// 成功 200；超过单个上限或运行的制品数上限 413；引擎未配置存储 503。
func (s *RunnerService) artifactPut(w http.ResponseWriter, req *http.Request) {
	runner, ok := s.cacheBegin(w, req)
	if !ok {
		return
	}
	if req.ContentLength < 0 {
		writeError(w, http.StatusLengthRequired, "content length is required")
		return
	}
	entries, _ := strconv.ParseInt(req.Header.Get(cc.ArtifactHeaderEntries), 10, 32)
	ctx, cancel := cacheContext(req)
	defer cancel()
	body := &deadlineReader{r: req.Body, ctrl: http.NewResponseController(w), log: s.log}
	err := s.artifacts.Put(ctx, runner, req.Header.Get(cc.CacheHeaderJobID), req.Header.Get(cc.CacheHeaderLease), req.Header.Get(cc.ArtifactHeaderName),
		req.ContentLength, req.Header.Get(cc.CacheHeaderSha256), int32(entries), body)
	if err != nil {
		s.fail(w, req, runner.ID, err)
		return
	}
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte("{}\n"))
}
