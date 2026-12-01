package server

// 插件包登记 e2e：路由注册、边界校验、规格变更计数（revision）、启停与重启、删除。
// 接口没有手工录入的入口：插件包只能来自宿主发现的文件，用例先在内存仓储里预置发现结果
// （SetDiscoveries），再走「登记已发现的文件」。

import (
	"encoding/json"
	"net/http"
	"strings"
	"testing"

	bizplugin "github.com/lanyulei/reborn/backend/core/internal/biz/plugin"
)

// pluginFile 返回一条在线的发现结果：分组 group 的宿主在插件目录里发现了文件 file（摘要 sha），
// manifest 是它自带清单的 JSON 原文。
func pluginFile(group, file, sha, manifest string) *bizplugin.DiscoveryRecord {
	return &bizplugin.DiscoveryRecord{
		Group: group, FileName: file, SHA256: sha, SizeBytes: 1024,
		Manifest: []byte(manifest), InstanceIDs: []string{group + "@a"},
	}
}

func TestHTTPServer_PluginBundleEndToEnd(t *testing.T) {
	t.Parallel()
	ts, svc := newTestHTTPServerWithServices(t)
	bearer := testBearer(t, svc.signer, e2eActorID)
	base := ts.URL + "/api/v1/plugin/bundle"
	register := ts.URL + "/api/v1/plugin/discovery:register"
	sha, otherSHA, nextSHA := strings.Repeat("ab", 32), strings.Repeat("cd", 32), strings.Repeat("ef", 32)

	// 匿名请求被 auth 中间件拦截。
	if code, _ := doRequest(t, http.MethodGet, base+"?page=1&page_size=10", ""); code != http.StatusUnauthorized {
		t.Fatalf("anonymous list: status = %d, want 401", code)
	}

	// 手工录入的入口已下线：POST /plugin/bundle 不再是路由，什么也建不出来。
	code, body := doRequestWithToken(t, http.MethodPost, base, bearer,
		`{"group":"cmdb","name":"manual","version":"1.0.0","fileName":"manual","sha256":"`+sha+`","items":[{"name":"manual_x","models":["host"]}]}`)
	if code != http.StatusNotFound && code != http.StatusMethodNotAllowed {
		t.Fatalf("manual create: status = %d body = %s, want 404 / 405", code, body)
	}
	if code, body = doRequestWithToken(t, http.MethodGet, base+"?page=1&page_size=10", bearer, ""); code != http.StatusOK || !strings.Contains(body, `"total":"0"`) {
		t.Fatalf("list after manual create: status = %d body = %s, want an empty registry", code, body)
	}

	// 登记宿主发现的文件：大写摘要落库转小写；缺省启用、revision = 1；版本与插件清单取自清单。
	svc.pluginStore.SetDiscoveries(pluginFile("cmdb", "collector-linux-amd64", sha,
		`{"bundle":"collector","group":"cmdb","version":"1.0.0","plugins":[{"name":"huawei","title":"华为云","models":["host"]}]}`))
	code, body = doRequestWithToken(t, http.MethodPost, register, bearer,
		`{"group":"cmdb","fileName":"collector-linux-amd64","sha256":"`+strings.ToUpper(sha)+`","limits":{"memoryMb":"128"},"remark":"采集器"}`)
	if code != http.StatusOK {
		t.Fatalf("register bundle: status = %d body = %s", code, body)
	}
	var created struct {
		Bundle struct {
			Id string `json:"id"`
		} `json:"bundle"`
	}
	if err := json.Unmarshal([]byte(body), &created); err != nil || created.Bundle.Id == "" {
		t.Fatalf("register bundle unmarshal %q: %v", body, err)
	}
	for _, want := range []string{
		`"created":true`, `"sha256":"` + sha + `"`, `"enabled":true`, `"revision":"1"`, `"group":"cmdb"`, `"name":"collector"`,
		`"version":"1.0.0"`, `"models":["host"]`, `"memoryMb":"128"`,
	} {
		if !strings.Contains(body, want) {
			t.Fatalf("register bundle body %q missing %s", body, want)
		}
	}
	one := base + "/" + created.Bundle.Id

	// 清单不合法的文件登记不了：400；请求里的未知分组：400。
	for name, manifest := range map[string]string{
		"bad name":            `{"bundle":"Bad","group":"cmdb","version":"1","plugins":[{"name":"a","models":["host"]}]}`,
		"no plugins":          `{"bundle":"empty","group":"cmdb","version":"1","plugins":[]}`,
		"cmdb without models": `{"bundle":"bare","group":"cmdb","version":"1","plugins":[{"name":"a"}]}`,
		"group mismatch":      `{"bundle":"mon","group":"notify","version":"1","plugins":[{"name":"a"}]}`,
	} {
		svc.pluginStore.SetDiscoveries(pluginFile("cmdb", "x", otherSHA, manifest))
		code, body := doRequestWithToken(t, http.MethodPost, register, bearer, `{"group":"cmdb","fileName":"x","sha256":"`+otherSHA+`"}`)
		if code != http.StatusBadRequest || !strings.Contains(body, "PLUGIN_BUNDLE_INVALID") {
			t.Fatalf("register (%s): status = %d body = %s, want 400 PLUGIN_BUNDLE_INVALID", name, code, body)
		}
	}
	if code, body := doRequestWithToken(t, http.MethodPost, register, bearer, `{"group":"monitor","fileName":"x","sha256":"`+otherSHA+`"}`); code != http.StatusBadRequest {
		t.Fatalf("register (unknown group): status = %d body = %s, want 400", code, body)
	}
	// 包名已在别的分组登记 / 插件名被别的包占用：409。
	svc.pluginStore.SetDiscoveries(
		pluginFile("notify", "collector-notify", otherSHA, `{"bundle":"collector","group":"notify","version":"1","plugins":[{"name":"other"}]}`),
		pluginFile("cmdb", "second", otherSHA, `{"bundle":"second","group":"cmdb","version":"1","plugins":[{"name":"huawei","models":["host"]}]}`),
	)
	code, body = doRequestWithToken(t, http.MethodPost, register, bearer, `{"group":"notify","fileName":"collector-notify","sha256":"`+otherSHA+`"}`)
	if code != http.StatusConflict || !strings.Contains(body, "PLUGIN_BUNDLE_NAME_EXISTS") {
		t.Fatalf("register dup name: status = %d body = %s, want 409 PLUGIN_BUNDLE_NAME_EXISTS", code, body)
	}
	code, body = doRequestWithToken(t, http.MethodPost, register, bearer, `{"group":"cmdb","fileName":"second","sha256":"`+otherSHA+`"}`)
	if code != http.StatusConflict || !strings.Contains(body, "PLUGIN_ITEM_NAME_EXISTS") {
		t.Fatalf("register dup item: status = %d body = %s, want 409 PLUGIN_ITEM_NAME_EXISTS", code, body)
	}

	// 更新：空请求体被 CEL 规则拒绝；登记信息字段已不在请求里（只传它们等于什么都没传，
	// 夹带在合法请求里则被忽略）；只改备注不动 revision；改限额 +1。
	if code, body := doRequestWithToken(t, http.MethodPut, one, bearer, `{}`); code != http.StatusBadRequest {
		t.Fatalf("update without fields: status = %d body = %s, want 400", code, body)
	}
	if code, body := doRequestWithToken(t, http.MethodPut, one, bearer,
		`{"version":"9.9.9","fileName":"evil","sha256":"`+otherSHA+`","items":{"items":[{"name":"evil","models":["host"]}]}}`); code != http.StatusBadRequest {
		t.Fatalf("update spec fields only: status = %d body = %s, want 400", code, body)
	}
	code, body = doRequestWithToken(t, http.MethodPut, one, bearer,
		`{"remark":"新备注","version":"9.9.9","fileName":"evil","sha256":"`+otherSHA+`","items":{"items":[{"name":"evil","models":["host"]}]}}`)
	if code != http.StatusOK || !strings.Contains(body, `"revision":"1"`) || !strings.Contains(body, `"remark":"新备注"`) ||
		!strings.Contains(body, `"version":"1.0.0"`) || !strings.Contains(body, `"fileName":"collector-linux-amd64"`) ||
		!strings.Contains(body, `"sha256":"`+sha+`"`) || strings.Contains(body, "evil") {
		t.Fatalf("update remark: status = %d body = %s", code, body)
	}
	code, body = doRequestWithToken(t, http.MethodPut, one, bearer, `{"limits":{"memoryMb":"256"}}`)
	if code != http.StatusOK || !strings.Contains(body, `"revision":"2"`) || !strings.Contains(body, `"memoryMb":"256"`) ||
		!strings.Contains(body, `"remark":"新备注"`) {
		t.Fatalf("update limits: status = %d body = %s", code, body)
	}
	// 换版本只能靠登记一份新发现的文件：升级已有的包，revision 再 +1，限额与备注不动。
	svc.pluginStore.SetDiscoveries(pluginFile("cmdb", "collector-v1.1", nextSHA,
		`{"bundle":"collector","group":"cmdb","version":"1.1.0","plugins":[{"name":"huawei","models":["host"]},{"name":"ucloud","models":["host","disk"]}]}`))
	code, body = doRequestWithToken(t, http.MethodPost, register, bearer, `{"group":"cmdb","fileName":"collector-v1.1","sha256":"`+nextSHA+`"}`)
	if code != http.StatusOK || !strings.Contains(body, `"created":false`) || !strings.Contains(body, `"revision":"3"`) ||
		!strings.Contains(body, `"name":"ucloud"`) || !strings.Contains(body, `"version":"1.1.0"`) ||
		!strings.Contains(body, `"memoryMb":"256"`) || !strings.Contains(body, `"remark":"新备注"`) {
		t.Fatalf("upgrade: status = %d body = %s", code, body)
	}

	// 重启 → 停用 → 再重启 409 → 启用。
	code, body = doRequestWithToken(t, http.MethodPost, one+":restart", bearer, `{}`)
	if code != http.StatusOK || !strings.Contains(body, `"restartSeq":"1"`) {
		t.Fatalf("restart: status = %d body = %s", code, body)
	}
	code, body = doRequestWithToken(t, http.MethodPut, one+"/enabled", bearer, `{"enabled":false}`)
	if code != http.StatusOK || !strings.Contains(body, `"enabled":false`) || !strings.Contains(body, `"revision":"3"`) {
		t.Fatalf("disable: status = %d body = %s", code, body)
	}
	code, body = doRequestWithToken(t, http.MethodPost, one+":restart", bearer, `{}`)
	if code != http.StatusConflict || !strings.Contains(body, "PLUGIN_BUNDLE_DISABLED") {
		t.Fatalf("restart disabled: status = %d body = %s, want 409 PLUGIN_BUNDLE_DISABLED", code, body)
	}
	if code, body = doRequestWithToken(t, http.MethodPut, one+"/enabled", bearer, `{"enabled":true}`); code != http.StatusOK {
		t.Fatalf("enable: status = %d body = %s", code, body)
	}

	// 详情与列表。
	code, body = doRequestWithToken(t, http.MethodGet, one, bearer, "")
	if code != http.StatusOK || !strings.Contains(body, `"version":"1.1.0"`) || !strings.Contains(body, `"instances":[]`) {
		t.Fatalf("get: status = %d body = %s", code, body)
	}
	code, body = doRequestWithToken(t, http.MethodGet, base+"?page=1&page_size=10&group=cmdb&keyword=collect", bearer, "")
	if code != http.StatusOK || !strings.Contains(body, `"total":"1"`) || !strings.Contains(body, `"name":"collector"`) {
		t.Fatalf("list: status = %d body = %s", code, body)
	}
	if code, body = doRequestWithToken(t, http.MethodGet, base+"?page=1&page_size=10&group=monitor", bearer, ""); code != http.StatusBadRequest {
		t.Fatalf("list unknown group: status = %d body = %s, want 400", code, body)
	}

	// 删除后 404。
	if code, body = doRequestWithToken(t, http.MethodDelete, one, bearer, ""); code != http.StatusOK {
		t.Fatalf("delete: status = %d body = %s", code, body)
	}
	if code, body = doRequestWithToken(t, http.MethodGet, one, bearer, ""); code != http.StatusNotFound {
		t.Fatalf("get deleted: status = %d body = %s, want 404", code, body)
	}
}

// 发现 / 宿主 / 操作记录接口的路由注册与边界校验（内存仓储里没有宿主上报的数据）。
func TestHTTPServer_PluginDiscoveryRoutes(t *testing.T) {
	t.Parallel()
	ts, svc := newTestHTTPServerWithServices(t)
	bearer := testBearer(t, svc.signer, e2eActorID)
	base := ts.URL + "/api/v1/plugin"
	sha := strings.Repeat("ef", 32)

	for _, path := range []string{"/discovery", "/host", "/audit?page=1&page_size=10"} {
		if code, _ := doRequest(t, http.MethodGet, base+path, ""); code != http.StatusUnauthorized {
			t.Fatalf("anonymous GET %s: status = %d, want 401", path, code)
		}
	}
	// 边界校验先于鉴权，匿名请求要带合法的请求体才走到 auth 中间件。
	if code, _ := doRequest(t, http.MethodPost, base+"/discovery:register",
		`{"group":"cmdb","fileName":"collector","sha256":"`+sha+`"}`); code != http.StatusUnauthorized {
		t.Fatalf("anonymous register: status = %d, want 401", code)
	}

	// 只读列表：空结果 200；未知分组 / 缺分页参数 / 非法 ID 400。
	for _, path := range []string{"/discovery", "/discovery?group=cmdb", "/host", "/host?group=notify"} {
		if code, body := doRequestWithToken(t, http.MethodGet, base+path, bearer, ""); code != http.StatusOK || !strings.Contains(body, `"items":[]`) {
			t.Fatalf("GET %s: status = %d body = %s", path, code, body)
		}
	}
	for _, path := range []string{"/discovery?group=monitor", "/host?group=monitor", "/audit", "/audit?page=1&page_size=10&bundle_id=nope"} {
		if code, body := doRequestWithToken(t, http.MethodGet, base+path, bearer, ""); code != http.StatusBadRequest {
			t.Fatalf("GET %s: status = %d body = %s, want 400", path, code, body)
		}
	}

	// 登记：边界校验 400；没有宿主上报过这份文件 404。
	if code, body := doRequestWithToken(t, http.MethodPost, base+"/discovery:register", bearer,
		`{"group":"cmdb","fileName":"bin/x","sha256":"`+sha+`"}`); code != http.StatusBadRequest {
		t.Fatalf("register bad file name: status = %d body = %s, want 400", code, body)
	}
	code, body := doRequestWithToken(t, http.MethodPost, base+"/discovery:register", bearer,
		`{"group":"cmdb","fileName":"collector","sha256":"`+sha+`"}`)
	if code != http.StatusNotFound || !strings.Contains(body, "PLUGIN_DISCOVERY_NOT_FOUND") {
		t.Fatalf("register unknown file: status = %d body = %s, want 404 PLUGIN_DISCOVERY_NOT_FOUND", code, body)
	}

	// 操作记录：经接口的变更各留一条，按时间倒序；同一份文件（摘要相同）换个名字再登记 409。
	svc.pluginStore.SetDiscoveries(
		pluginFile("notify", "sms", sha, `{"bundle":"sms_pack","group":"notify","version":"1.0.0","plugins":[{"name":"sms_acme"}]}`),
		pluginFile("notify", "sms2", sha, `{"bundle":"sms_copy","group":"notify","version":"1.0.0","plugins":[{"name":"sms_other"}]}`),
	)
	code, body = doRequestWithToken(t, http.MethodPost, base+"/discovery:register", bearer, `{"group":"notify","fileName":"sms","sha256":"`+sha+`"}`)
	if code != http.StatusOK {
		t.Fatalf("register bundle: status = %d body = %s", code, body)
	}
	var created struct {
		Bundle struct {
			Id string `json:"id"`
		} `json:"bundle"`
	}
	if err := json.Unmarshal([]byte(body), &created); err != nil || created.Bundle.Id == "" {
		t.Fatalf("register bundle unmarshal %q: %v", body, err)
	}
	code, body = doRequestWithToken(t, http.MethodPost, base+"/discovery:register", bearer, `{"group":"notify","fileName":"sms2","sha256":"`+sha+`"}`)
	if code != http.StatusConflict || !strings.Contains(body, "PLUGIN_BUNDLE_DIGEST_EXISTS") {
		t.Fatalf("register dup digest: status = %d body = %s, want 409 PLUGIN_BUNDLE_DIGEST_EXISTS", code, body)
	}
	if code, body = doRequestWithToken(t, http.MethodPut, base+"/bundle/"+created.Bundle.Id+"/enabled", bearer, `{"enabled":false}`); code != http.StatusOK {
		t.Fatalf("disable: status = %d body = %s", code, body)
	}
	code, body = doRequestWithToken(t, http.MethodGet, base+"/audit?page=1&page_size=10&bundle_id="+created.Bundle.Id, bearer, "")
	if code != http.StatusOK || !strings.Contains(body, `"total":"2"`) || !strings.Contains(body, `"operatorId":"`+e2eActorID+`"`) ||
		!strings.Contains(body, `"plugins":["sms_acme"]`) || strings.Index(body, `"action":"disable"`) > strings.Index(body, `"action":"create"`) ||
		!strings.Contains(body, `"action":"disable"`) {
		t.Fatalf("list audits: status = %d body = %s", code, body)
	}
}
