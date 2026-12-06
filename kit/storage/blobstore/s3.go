package blobstore

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"regexp"
	"strings"
	"time"

	"github.com/lanyulei/reborn/backend/kit/netguard"
	"github.com/lanyulei/reborn/backend/kit/sigv4"
	"github.com/lanyulei/reborn/backend/kit/storage"
)

const (
	// s3ResponseHeaderTimeout 等待响应头的上限；整次请求（流可达数 GiB）不设 http.Client.Timeout，
	// 由调用方 ctx 的 deadline 约束。
	s3ResponseHeaderTimeout = 30 * time.Second
	// s3ErrorBodyLimit 出错时为取错误码最多读取的响应体字节数。
	s3ErrorBodyLimit = 2 << 10
	// s3DrainLimit 关闭响应体前最多排空的字节数（让连接可复用，又不被超大响应拖住）。
	s3DrainLimit = 64 << 10
	s3Service    = "s3"
	// s3UnsignedPayload 上传不签请求体：流式写入无法预先算哈希；内容完整性由调用方端到端保证
	// （引擎落库 sha256、执行节点取回后校验），S3 连接上即使被改写也会在校验处暴露。
	s3UnsignedPayload = "UNSIGNED-PAYLOAD"
)

var (
	_ storage.BlobStore = (*S3)(nil)

	// s3BucketPattern 桶名：3-63 位小写字母 / 数字 / 点 / 中划线，首尾为字母或数字。
	s3BucketPattern = regexp.MustCompile(`^[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]$`)
	// s3RegionPattern 区域名。
	s3RegionPattern = regexp.MustCompile(`^[a-z0-9-]{1,32}$`)
	// s3ErrorCodePattern 从错误响应（XML）里取错误码，只用于报错信息。
	s3ErrorCodePattern = regexp.MustCompile(`<Code>([A-Za-z0-9.]{1,64})</Code>`)
)

// S3Config S3 驱动配置（与 core 的文件驱动同一口径）。
type S3Config struct {
	// Endpoint 服务端点（含协议，不含桶与路径），如 https://s3.ap-east-1.amazonaws.com。
	Endpoint string
	// Region 签名用的区域；MinIO 等不分区域的服务填其配置的区域（默认 us-east-1）。
	Region string
	// Bucket 桶名（须已存在；驱动不建桶）。
	Bucket string
	// AccessKey / SecretKey 访问凭据。
	AccessKey string
	SecretKey string
	// PathStyle 路径式寻址（<endpoint>/<bucket>/<key>）；false 为虚拟主机式（<bucket>.<endpoint>/<key>）。
	PathStyle bool
	// Prefix 对象键前缀，可空（多个环境共用一个桶时区分）。
	Prefix string
	// Policy endpoint 的出站策略（kit/netguard）：每次建连对解析出的地址判定。零值 = 只拒绝任何策略下都不允许的地址。
	Policy netguard.Policy
}

// S3 S3 兼容对象存储：手写的最小 SigV4 客户端（PUT / GET / DELETE Object），不引入第三方 SDK。
// 上传以 Content-Length 流式写入（UNSIGNED-PAYLOAD，见 s3UnsignedPayload），下载直接返回响应体。
// 无进程内可变状态，多实例直接共用同一个桶。
type S3 struct {
	cfg    S3Config
	scheme string
	host   string // 实际请求的主机（虚拟主机式时带桶名）
	base   string // 对象路径前缀：路径式为 /<bucket>[/<prefix>]，虚拟主机式为 [/<prefix>]
	client *http.Client
	now    func() time.Time
}

// NewS3 校验配置并构造 S3。
func NewS3(cfg S3Config) (*S3, error) {
	u, err := url.Parse(cfg.Endpoint)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" ||
		(u.Path != "" && u.Path != "/") || u.RawQuery != "" || u.User != nil {
		return nil, errors.New("s3 blob store: endpoint must be http(s)://host[:port] without path, query or credentials")
	}
	if !s3RegionPattern.MatchString(cfg.Region) {
		return nil, errors.New("s3 blob store: invalid region")
	}
	if !s3BucketPattern.MatchString(cfg.Bucket) {
		return nil, errors.New("s3 blob store: invalid bucket name")
	}
	if cfg.AccessKey == "" || cfg.SecretKey == "" {
		return nil, errors.New("s3 blob store: access key and secret key are required")
	}
	cfg.Prefix = strings.Trim(cfg.Prefix, "/")
	if cfg.Prefix != "" && validKey(cfg.Prefix) != nil {
		return nil, errors.New("s3 blob store: invalid key prefix")
	}
	s := &S3{cfg: cfg, scheme: u.Scheme, host: u.Host, now: time.Now}
	if cfg.PathStyle {
		s.base = "/" + cfg.Bucket
	} else {
		s.host = cfg.Bucket + "." + u.Host
	}
	if cfg.Prefix != "" {
		s.base += "/" + cfg.Prefix
	}
	transport := netguard.Transport(cfg.Policy, nil)
	transport.ResponseHeaderTimeout = s3ResponseHeaderTimeout
	s.client = &http.Client{
		Transport: transport,
		// 已签名的请求不跟随重定向：换了主机签名即失效，也不把凭据派生的签名带去别处。
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
	return s, nil
}

// objectPath 校验键并解析为请求路径。键、前缀、桶名的字符集都不需要转义，路径即规范 URI。
func (s *S3) objectPath(key string) (string, error) {
	if err := validKey(key); err != nil {
		return "", err
	}
	return s.base + "/" + key, nil
}

// sign 按 AWS Signature Version 4 给请求加签（kit/sigv4）：签 host、x-amz-content-sha256、x-amz-date 三个头；无查询串。
func (s *S3) sign(req *http.Request, payloadHash string) {
	now := s.now().UTC()
	amzDate := now.Format(sigv4.DateFormat)
	req.Header.Set("X-Amz-Date", amzDate)
	req.Header.Set("X-Amz-Content-Sha256", payloadHash)
	req.Header.Set("Authorization", sigv4.Authorization(req.Method, req.URL.EscapedPath(), "",
		map[string]string{"host": req.Host, "x-amz-content-sha256": payloadHash, "x-amz-date": amzDate},
		payloadHash, now, s.cfg.Region, s3Service, s.cfg.AccessKey, s.cfg.SecretKey))
}

// do 发出一次已签名的请求；body 非 nil 时以 size 作 Content-Length 流式发送。调用方负责关闭响应体。
func (s *S3) do(ctx context.Context, method, key string, body io.Reader, size int64) (*http.Response, error) {
	path, err := s.objectPath(key)
	if err != nil {
		return nil, err
	}
	req, err := http.NewRequestWithContext(ctx, method, s.scheme+"://"+s.host+path, body)
	if err != nil {
		return nil, fmt.Errorf("s3 blob store: build request: %w", err)
	}
	payloadHash := sigv4.HashHex(nil)
	if body != nil {
		req.ContentLength = size
		payloadHash = s3UnsignedPayload
	}
	s.sign(req, payloadHash)
	resp, err := s.client.Do(req)
	if err != nil {
		return nil, fmt.Errorf("s3 blob store: %s object: %w", strings.ToLower(method), err)
	}
	return resp, nil
}

// closeBody 排空（有上限）并关闭响应体，使连接可被复用。
func closeBody(resp *http.Response) {
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, s3DrainLimit))
	_ = resp.Body.Close()
}

// statusError 把非预期的响应转成错误：只带状态码与服务端错误码，不带响应原文。
func statusError(op string, resp *http.Response) error {
	raw, _ := io.ReadAll(io.LimitReader(resp.Body, s3ErrorBodyLimit))
	code := ""
	if m := s3ErrorCodePattern.FindSubmatch(raw); m != nil {
		code = " " + string(m[1])
	}
	return fmt.Errorf("s3 blob store: %s object: unexpected status %d%s", op, resp.StatusCode, code)
}

// PutStream implements storage.BlobStore：PutObject 对读者整体原子可见，同键覆盖。读者提前结束或超过 size
// 时请求在半途失败，服务端收不满 Content-Length 不会落成对象。
func (s *S3) PutStream(ctx context.Context, key string, size int64, r io.Reader) error {
	if size < 0 {
		return errors.New("s3 blob store: negative size")
	}
	var body io.Reader = newExactReader(r, size)
	if size == 0 {
		body = http.NoBody // 让客户端发 Content-Length: 0 而不是分块
	}
	resp, err := s.do(ctx, http.MethodPut, key, body, size)
	if err != nil {
		return err
	}
	defer closeBody(resp)
	if resp.StatusCode != http.StatusOK {
		return statusError("put", resp)
	}
	return nil
}

// GetStream implements storage.BlobStore：不存在返回 ErrObjectNotFound；返回的流即响应体，读完或放弃都须 Close。
func (s *S3) GetStream(ctx context.Context, key string) (io.ReadCloser, int64, error) {
	resp, err := s.do(ctx, http.MethodGet, key, nil, 0)
	if err != nil {
		return nil, 0, err
	}
	switch resp.StatusCode {
	case http.StatusOK:
	case http.StatusNotFound:
		closeBody(resp)
		return nil, 0, storage.ErrObjectNotFound
	default:
		defer closeBody(resp)
		return nil, 0, statusError("get", resp)
	}
	if resp.ContentLength < 0 {
		closeBody(resp)
		return nil, 0, errors.New("s3 blob store: get object: response has no content length")
	}
	return resp.Body, resp.ContentLength, nil
}

// Delete implements storage.BlobStore：不存在视为成功（DeleteObject 本身幂等，个别兼容实现对不存在的键返回 404，
// 同样按成功处理）。
func (s *S3) Delete(ctx context.Context, key string) error {
	resp, err := s.do(ctx, http.MethodDelete, key, nil, 0)
	if err != nil {
		return err
	}
	defer closeBody(resp)
	switch resp.StatusCode {
	case http.StatusNoContent, http.StatusOK, http.StatusNotFound:
		return nil
	default:
		return statusError("delete", resp)
	}
}
