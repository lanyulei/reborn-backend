package data

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"
	"unicode/utf8"

	biz "github.com/lanyulei/reborn/backend/core/internal/biz/knowledge"
	"github.com/lanyulei/reborn/backend/core/internal/conf"
	"github.com/lanyulei/reborn/backend/kit/netguard"
)

// 帮助文档来源客户端参数。
const (
	// defaultHelpTimeout 单次请求超时（含读完响应体）。
	defaultHelpTimeout = 10 * time.Second
	// helpManifestMaxBytes 清单大小上限（现状约 100 KB）。
	helpManifestMaxBytes = 4 << 20
	// helpManifestVersion 认得的清单格式版本。
	helpManifestVersion = 1
	// helpRoot 前端构建产出的目录（scripts/build-help-kb.mjs）。
	helpRoot = "help-kb"
)

// 编译期断言锁住 biz 契约。
var _ biz.HelpSource = (*HelpClient)(nil)

// HelpClient 帮助文档来源：读前端静态站点上随构建产出的清单与 Markdown 原文。
type HelpClient struct {
	// base 来源地址；nil = 未配置。
	base   *url.URL
	client *http.Client
}

// helpManifest 清单文件的形态（前端 scripts/build-help-kb.mjs 产出）。
type helpManifest struct {
	Version int `json:"version"`
	Docs    []struct {
		Locale       string `json:"locale"`
		Slug         string `json:"slug"`
		Title        string `json:"title"`
		SourceLocale string `json:"sourceLocale"`
		SHA256       string `json:"sha256"`
	} `json:"docs"`
}

// NewHelpSource new a HelpClient；base_url 为空时构造停用客户端，写了但不合法则启动失败（配置错误要在启动时暴露，
// 而不是悄悄不同步）。
//
// 地址是部署方在配置里给的前端内网地址，与各数据面地址同一信任级别，所以不套 outbound 出站策略（那是给用户 /
// 管理员在页面上填的地址用的，缺省会拒绝私网与回环）；仍经 netguard 拨号：拒绝任何策略下都不允许的地址、
// 不读环境变量代理、不跟随跳转。
func NewHelpSource(c *conf.Knowledge) (*HelpClient, error) {
	h := c.GetHelpSync()
	raw := strings.TrimSpace(h.GetBaseUrl())
	if raw == "" {
		return &HelpClient{}, nil
	}
	base, err := url.Parse(raw)
	if err != nil || (base.Scheme != "http" && base.Scheme != "https") || base.Host == "" || base.User != nil || base.RawQuery != "" || base.Fragment != "" {
		return nil, errors.New("knowledge.help_sync.base_url must be an http(s) address without credentials, query or fragment")
	}
	timeout := defaultHelpTimeout
	if d := h.GetTimeout(); d != nil && d.AsDuration() > 0 {
		timeout = d.AsDuration()
	}
	return &HelpClient{base: base, client: netguard.NewClient(netguard.Policy{}, timeout)}, nil
}

// Enabled implements biz.HelpSource.
func (c *HelpClient) Enabled() bool { return c.base != nil }

// Manifest implements biz.HelpSource：只做解码与格式版本核对；条目的形态与上限由 biz 校验。
func (c *HelpClient) Manifest(ctx context.Context) ([]biz.HelpEntry, error) {
	body, err := c.get(ctx, helpManifestMaxBytes, "manifest.json")
	if err != nil {
		return nil, err
	}
	var m helpManifest
	if err := json.Unmarshal(body, &m); err != nil {
		return nil, fmt.Errorf("decode help manifest: %w", err)
	}
	if m.Version != helpManifestVersion {
		return nil, fmt.Errorf("help manifest version %d is not supported", m.Version)
	}
	out := make([]biz.HelpEntry, 0, len(m.Docs))
	for _, d := range m.Docs {
		out = append(out, biz.HelpEntry{Locale: d.Locale, Slug: d.Slug, Title: d.Title, SourceLocale: d.SourceLocale, SHA256: d.SHA256})
	}
	return out, nil
}

// Content implements biz.HelpSource。条目须已通过 biz 的清单校验（语言与标识只含安全字符），这里把它们逐段拼进路径。
// 摘要对不上（前端正在滚动发布、单页应用把不存在的路径回落成了首页）返回 biz.ErrHelpContentMismatch。
func (c *HelpClient) Content(ctx context.Context, e biz.HelpEntry) (string, error) {
	segments := append([]string{e.SourceLocale}, strings.Split(e.Slug+".md", "/")...)
	body, err := c.get(ctx, biz.MaxContentBytes, segments...)
	if errors.Is(err, errHelpTooLarge) {
		return "", biz.ErrContentTooLarge
	}
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(body)
	if hex.EncodeToString(sum[:]) != e.SHA256 || !utf8.Valid(body) {
		return "", biz.ErrHelpContentMismatch
	}
	return string(body), nil
}

// errHelpTooLarge 响应体超过上限。
var errHelpTooLarge = errors.New("knowledge: help source response exceeds the size limit")

// get 取 {base}/help-kb/<segments…>，响应体至多 limit 字节（按解压后的大小计）。
func (c *HelpClient) get(ctx context.Context, limit int64, segments ...string) ([]byte, error) {
	if c.base == nil {
		return nil, errors.New("knowledge: help source not configured")
	}
	u := c.base.JoinPath(append([]string{helpRoot}, segments...)...)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u.String(), nil)
	if err != nil {
		return nil, fmt.Errorf("build help source request: %w", err)
	}
	resp, err := c.client.Do(req)
	if err != nil {
		return nil, fmt.Errorf("fetch help source %s: %w", u.Path, err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("fetch help source %s: unexpected status %d", u.Path, resp.StatusCode)
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, limit+1))
	if err != nil {
		return nil, fmt.Errorf("read help source %s: %w", u.Path, err)
	}
	if int64(len(body)) > limit {
		return nil, fmt.Errorf("%s: %w", u.Path, errHelpTooLarge)
	}
	return body, nil
}
