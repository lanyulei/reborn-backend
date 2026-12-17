package data

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/lanyulei/reborn/backend/kit/cloudsign"
	"github.com/lanyulei/reborn/backend/kit/netguard"
	"github.com/lanyulei/reborn/backend/kit/provisioncontract"
	"github.com/lanyulei/reborn/backend/provision/internal/biz"
)

// 云操作审计的查询接口。地址由固定的域名模板与地域拼出，地域的形状在 biz 已校验（只含小写字母、数字、连字符）。
//
// 这两个接口的请求与应答字段是按云厂商的公开文档写的，没有用真实账号验证过：解析一律宽松（字段缺失、类型不同
// 都不报错，只是那条事件取不到相应的信息），云返回的错误原样（限长）记进游标的失败原因，便于对照文档排查。
const (
	aliyunAuditHost    = "actiontrail.%s.aliyuncs.com"
	aliyunAuditVersion = "2020-07-06"
	aliyunAuditAction  = "LookupEvents"
	tencentAuditHost   = "cloudaudit.tencentcloudapi.com"
	tencentAuditVer    = "2019-03-19"
	tencentAuditAction = "DescribeEvents"

	// auditTimeout 单次查询的超时（AGENTS.md §7：出站请求 ≤ 3s）；不在这里重试，失败留给下一轮。
	auditTimeout = 3 * time.Second
	// auditMaxBody 应答体上限：一页至多 50 条事件，单条事件几千字节。
	auditMaxBody = 4 << 20
	// auditPageSize 每页条数（两家云的上限都是 50）。
	auditPageSize = 50
)

// AuditClient implements biz.AuditSource：阿里云操作审计 LookupEvents、腾讯云操作审计 DescribeEvents。
// 凭据只用于签名；错误里只带云返回的错误码与说明。
type AuditClient struct {
	client *http.Client
	// aliyunURL / tencentURL 由地域得出接入地址；只有测试会改。
	aliyunURL  func(region string) string
	tencentURL string
	now        func() time.Time
}

var _ biz.AuditSource = (*AuditClient)(nil)

// NewAuditClient new an AuditClient。不跟随重定向；出站经 kit/netguard 的拨号器（目标是固定的云厂商公网域名，
// 用零值策略：只拒绝任何策略下都不允许的地址）。
func NewAuditClient() *AuditClient {
	return &AuditClient{
		client: &http.Client{
			Timeout:       auditTimeout,
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
			Transport:     netguard.NewDialer(netguard.Policy{}, auditTimeout).Transport(nil),
		},
		aliyunURL:  func(region string) string { return "https://" + fmt.Sprintf(aliyunAuditHost, region) + "/" },
		tencentURL: "https://" + tencentAuditHost + "/",
		now:        time.Now,
	}
}

// Lookup implements biz.AuditSource.
func (c *AuditClient) Lookup(ctx context.Context, q biz.AuditQuery) ([]biz.CloudEvent, string, error) {
	switch q.Kind {
	case provisioncontract.STSAliyun:
		return c.lookupAliyun(ctx, q)
	case provisioncontract.STSTencent:
		return c.lookupTencent(ctx, q)
	}
	return nil, "", fmt.Errorf("%w: unknown kind %q", biz.ErrAuditDenied, q.Kind)
}

// ---------------------------------------------------------------------------
// 阿里云
// ---------------------------------------------------------------------------

// aliyunEvent 操作审计事件里用得到的字段（事件结构见阿里云「操作事件结构定义」）。
type aliyunEvent struct {
	EventID      string `json:"eventId"`
	EventName    string `json:"eventName"`
	EventTime    string `json:"eventTime"`
	EventType    string `json:"eventType"`
	EventRW      string `json:"eventRW"`
	EventSource  string `json:"eventSource"`
	ServiceName  string `json:"serviceName"`
	Region       string `json:"acsRegion"`
	SourceIP     string `json:"sourceIpAddress"`
	UserAgent    string `json:"userAgent"`
	RequestID    string `json:"requestId"`
	ErrorCode    string `json:"errorCode"`
	ResourceName string `json:"resourceName"`
	ResourceType string `json:"resourceType"`
	// Referenced 事件涉及的资源：资源类型 → 标识列表。
	Referenced   map[string]json.RawMessage `json:"referencedResources"`
	UserIdentity struct {
		Type        string `json:"type"`
		PrincipalID string `json:"principalId"`
		AccessKeyID string `json:"accessKeyId"`
		UserName    string `json:"userName"`
		InvokedBy   string `json:"invokedBy"`
	} `json:"userIdentity"`
}

// lookupAliyun 阿里云 LookupEvents（RPC 风格，表单体）。只查写操作。
func (c *AuditClient) lookupAliyun(ctx context.Context, q biz.AuditQuery) ([]biz.CloudEvent, string, error) {
	nonce, err := stsNonce()
	if err != nil {
		return nil, "", err
	}
	params := map[string]string{
		"Action": aliyunAuditAction, "Version": aliyunAuditVersion, "Format": "JSON",
		"AccessKeyId": q.KeyID, "SignatureMethod": "HMAC-SHA1", "SignatureVersion": "1.0",
		"SignatureNonce": nonce, "Timestamp": c.now().UTC().Format("2006-01-02T15:04:05Z"),
		"StartTime": q.From.UTC().Format("2006-01-02T15:04:05Z"), "EndTime": q.To.UTC().Format("2006-01-02T15:04:05Z"),
		"MaxResults": strconv.Itoa(auditPageSize), "EventRW": "Write",
	}
	if q.Token != "" {
		params["SecurityToken"] = q.Token
	}
	if q.NextToken != "" {
		params["NextToken"] = q.NextToken
	}
	params["Signature"] = cloudsign.AliyunRPC(http.MethodPost, params, q.Secret)
	header := http.Header{"Content-Type": {"application/x-www-form-urlencoded"}, "Accept": {"application/json"}}
	status, raw, err := c.post(ctx, c.aliyunURL(q.Region), header, []byte(cloudsign.AliyunQuery(params)))
	if err != nil {
		return nil, "", err
	}
	var out struct {
		Code      string            `json:"Code"`
		Message   string            `json:"Message"`
		Events    []json.RawMessage `json:"Events"`
		NextToken string            `json:"NextToken"`
	}
	if jerr := json.Unmarshal(raw, &out); jerr != nil {
		return nil, "", auditFailure(status, "", "unexpected response", false)
	}
	if status >= 300 || out.Code != "" {
		return nil, "", auditFailure(status, out.Code, out.Message, aliyunTransient(out.Code))
	}
	events := make([]biz.CloudEvent, 0, len(out.Events))
	for _, item := range out.Events {
		var e aliyunEvent
		if json.Unmarshal(item, &e) != nil {
			continue // 读不懂的单条事件跳过，不让它挡住整页
		}
		if e.ErrorCode != "" || strings.EqualFold(e.EventRW, "Read") {
			continue
		}
		at, perr := time.Parse(time.RFC3339, e.EventTime)
		if perr != nil {
			continue
		}
		id := e.UserIdentity
		ev := biz.CloudEvent{
			ID: e.EventID, Name: e.EventName, Service: firstNonEmpty(e.ServiceName, e.EventSource), Region: e.Region, Time: at,
			ActorType: id.Type, ActorID: id.PrincipalID, ActorName: id.UserName, AccessKeyID: id.AccessKeyID,
			SourceIP: e.SourceIP, RequestID: e.RequestID, UserAgent: e.UserAgent,
			// 云服务自身发起的操作：身份类型是 system，或事件类型标明是云服务事件，或经由某个云服务代为调用。
			ServiceActor: strings.EqualFold(id.Type, "system") || strings.EqualFold(e.EventType, "AliyunServiceEvent") || id.InvokedBy != "",
		}
		// 扮演角色时 principalId 形如「角色 ID:会话名」。
		if i := strings.LastIndexByte(id.PrincipalID, ':'); i >= 0 {
			ev.Session = id.PrincipalID[i+1:]
		}
		ev.Resources = aliyunResources(&e)
		events = append(events, ev)
	}
	return events, out.NextToken, nil
}

// aliyunResources 事件涉及的资源：优先取 referencedResources（类型 → 标识列表），没有再取 resourceName / resourceType
// （多个时以逗号分隔）。
func aliyunResources(e *aliyunEvent) []biz.CloudResource {
	var out []biz.CloudResource
	for typ, raw := range e.Referenced {
		var ids []string
		if json.Unmarshal(raw, &ids) != nil {
			var one string
			if json.Unmarshal(raw, &one) != nil {
				continue
			}
			ids = strings.Split(one, ",")
		}
		for _, id := range ids {
			if id = strings.TrimSpace(id); id != "" {
				out = append(out, biz.CloudResource{Type: typ, ID: id})
			}
		}
	}
	if len(out) > 0 {
		return out
	}
	types := strings.Split(e.ResourceType, ",")
	for i, id := range strings.Split(e.ResourceName, ",") {
		if id = strings.TrimSpace(id); id != "" {
			typ := types[0]
			if i < len(types) {
				typ = types[i]
			}
			out = append(out, biz.CloudResource{Type: strings.TrimSpace(typ), ID: id})
		}
	}
	return out
}

// ---------------------------------------------------------------------------
// 腾讯云
// ---------------------------------------------------------------------------

// tencentEvent 操作审计事件里用得到的字段。EventTime 是 Unix 秒（文档里是字符串，这里数字、字符串都接受）。
type tencentEvent struct {
	EventID     string      `json:"EventId"`
	EventName   string      `json:"EventName"`
	EventTime   json.Number `json:"EventTime"`
	EventSource string      `json:"EventSource"`
	EventRegion string      `json:"EventRegion"`
	Username    string      `json:"Username"`
	SecretID    string      `json:"SecretId"`
	SourceIP    string      `json:"SourceIPAddress"`
	RequestID   string      `json:"RequestID"`
	ErrorCode   json.Number `json:"ErrorCode"`
	Resources   *struct {
		ResourceType string `json:"ResourceType"`
		ResourceName string `json:"ResourceName"`
	} `json:"Resources"`
}

// lookupTencent 腾讯云 DescribeEvents（API 3.0，TC3-HMAC-SHA256）。只查写操作。
func (c *AuditClient) lookupTencent(ctx context.Context, q biz.AuditQuery) ([]biz.CloudEvent, string, error) {
	req := map[string]any{
		"StartTime": q.From.Unix(), "EndTime": q.To.Unix(), "MaxResults": auditPageSize,
		"LookupAttributes": []map[string]string{{"AttributeKey": "ActionType", "AttributeValue": "Write"}},
	}
	if q.NextToken != "" {
		next, perr := strconv.ParseUint(q.NextToken, 10, 64)
		if perr != nil {
			return nil, "", fmt.Errorf("%w: malformed page token", biz.ErrAuditDenied)
		}
		req["NextToken"] = next
	}
	body, err := json.Marshal(req)
	if err != nil {
		return nil, "", fmt.Errorf("encode audit request: %w", err)
	}
	now := c.now()
	sign := cloudsign.TC3{
		SecretID: q.KeyID, SecretKey: q.Secret, Service: "cloudaudit", Host: tencentAuditHost,
		ContentType: tencentContentType, Action: tencentAuditAction,
	}
	header := http.Header{
		"Content-Type":   {tencentContentType},
		"X-TC-Action":    {tencentAuditAction},
		"X-TC-Version":   {tencentAuditVer},
		"X-TC-Region":    {q.Region},
		"X-TC-Timestamp": {strconv.FormatInt(now.Unix(), 10)},
		"Authorization":  {sign.Authorization(body, now)},
	}
	if q.Token != "" {
		header.Set("X-TC-Token", q.Token)
	}
	status, raw, err := c.post(ctx, c.tencentURL, header, body)
	if err != nil {
		return nil, "", err
	}
	var out struct {
		Response *struct {
			Error *struct {
				Code    string `json:"Code"`
				Message string `json:"Message"`
			} `json:"Error"`
			Events    []json.RawMessage `json:"Events"`
			ListOver  *bool             `json:"ListOver"`
			NextToken json.Number       `json:"NextToken"`
		} `json:"Response"`
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	if jerr := dec.Decode(&out); jerr != nil || out.Response == nil {
		return nil, "", auditFailure(status, "", "unexpected response", false)
	}
	if e := out.Response.Error; e != nil {
		return nil, "", auditFailure(status, e.Code, e.Message, tencentTransient(e.Code))
	}
	if status >= 300 {
		return nil, "", auditFailure(status, "", "", false)
	}
	events := make([]biz.CloudEvent, 0, len(out.Response.Events))
	for _, item := range out.Response.Events {
		var e tencentEvent
		if json.Unmarshal(item, &e) != nil {
			continue
		}
		if code := e.ErrorCode.String(); code != "" && code != "0" {
			continue
		}
		sec, perr := strconv.ParseInt(e.EventTime.String(), 10, 64)
		if perr != nil || sec <= 0 {
			continue
		}
		// 同一个接口不分地域返回时，只留本地域的事件：别的地域由它自己的游标负责。
		if e.EventRegion != "" && e.EventRegion != q.Region {
			continue
		}
		ev := biz.CloudEvent{
			ID: e.EventID, Name: e.EventName, Service: e.EventSource, Region: e.EventRegion, Time: time.Unix(sec, 0).UTC(),
			ActorID: e.Username, ActorName: e.Username, AccessKeyID: e.SecretID, Session: e.Username,
			SourceIP: e.SourceIP, RequestID: e.RequestID,
		}
		if r := e.Resources; r != nil {
			for _, id := range strings.Split(r.ResourceName, ",") {
				if id = strings.TrimSpace(id); id != "" {
					ev.Resources = append(ev.Resources, biz.CloudResource{Type: r.ResourceType, ID: id})
				}
			}
		}
		events = append(events, ev)
	}
	next := out.Response.NextToken.String()
	if (out.Response.ListOver != nil && *out.Response.ListOver) || next == "0" {
		next = ""
	}
	return events, next, nil
}

// ---------------------------------------------------------------------------
// 公共
// ---------------------------------------------------------------------------

// post 发一次请求并把应答体（限长）读出来。错误里只留错误的种类，不带请求内容。
func (c *AuditClient) post(ctx context.Context, endpoint string, header http.Header, body []byte) (int, []byte, error) {
	ctx, cancel := context.WithTimeout(ctx, auditTimeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(body))
	if err != nil {
		return 0, nil, errors.New("build audit request failed")
	}
	req.Header = header
	resp, err := c.client.Do(req)
	if err != nil {
		var ue *url.Error
		if errors.As(err, &ue) {
			err = ue.Err
		}
		return 0, nil, fmt.Errorf("audit request failed: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, auditMaxBody+1))
	if err != nil {
		return 0, nil, fmt.Errorf("read audit response: %w", err)
	}
	if len(raw) > auditMaxBody {
		return 0, nil, errors.New("audit response is too large")
	}
	return resp.StatusCode, raw, nil
}

// auditFailure 组出查询失败的错误：HTTP 5xx / 429 或云标明的暂时性错误码照常返回（下一轮再试），
// 其余包装 biz.ErrAuditDenied。云端的说明文字限长并去掉控制字符。
func auditFailure(status int, code, message string, transient bool) error {
	detail := "HTTP " + strconv.Itoa(status)
	if code != "" {
		detail += " " + stsText(code)
	}
	if message != "" {
		detail += ": " + stsText(message)
	}
	if transient || status >= 500 || status == http.StatusTooManyRequests {
		return errors.New("audit query temporarily unavailable: " + detail)
	}
	return fmt.Errorf("%w: %s", biz.ErrAuditDenied, detail)
}

// firstNonEmpty 返回第一个非空的字符串。
func firstNonEmpty(a, b string) string {
	if a != "" {
		return a
	}
	return b
}
