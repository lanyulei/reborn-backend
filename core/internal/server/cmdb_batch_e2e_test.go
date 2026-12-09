package server

import (
	"encoding/json"
	"net/http"
	"strings"
	"testing"
	"time"
)

type batchJSON struct {
	Succeeded int `json:"succeeded"`
	Failed    int `json:"failed"`
	Results   []struct {
		ID      string `json:"id"`
		Name    string `json:"name"`
		Ok      bool   `json:"ok"`
		Message string `json:"message"`
	} `json:"results"`
}

// 回收站 / 恢复、批量操作、负责人（HTTP 全链路）。
func TestCmdb_RecycleBatchOwner(t *testing.T) {
	t.Parallel()
	ts, svc := newTestHTTPServerWithServices(t)
	admin := testBearer(t, svc.signer, e2eActorID)
	cmdbSetup(t, ts, admin) // host：ip（规则 IP）、cores；part：kind
	do := func(method, url, body string) (int, string) {
		return doRequestWithToken(t, method, ts.URL+url, admin, body)
	}
	mustOK := func(method, url, body string) string {
		t.Helper()
		code, resp := do(method, url, body)
		if code != http.StatusOK {
			t.Fatalf("%s %s: status = %d body = %s", method, url, code, resp)
		}
		return resp
	}
	batch := func(url, body string) batchJSON {
		t.Helper()
		var b batchJSON
		if err := json.Unmarshal([]byte(mustOK(http.MethodPost, url, body)), &b); err != nil {
			t.Fatal(err)
		}
		return b
	}
	ids := func(items ...ciJSON) string {
		out := make([]string, 0, len(items))
		for _, c := range items {
			out = append(out, `"`+c.ID+`"`)
		}
		return "[" + strings.Join(out, ",") + "]"
	}
	const missing = "01a1b987-129c-7186-9a25-000000000000"

	h1 := createCI(t, ts, admin, `{"modelCode":"host","name":"h1","env":"prod","tags":["web"],"attrs":{"ip":"10.0.0.1"}}`)
	h2 := createCI(t, ts, admin, `{"modelCode":"host","name":"h2","env":"prod","tags":["web","old"],"attrs":{"ip":"10.0.0.2"}}`)
	h3 := createCI(t, ts, admin, `{"modelCode":"host","name":"h3","env":"test","attrs":{"ip":"10.0.0.3"}}`)

	// ---- 负责人：候选只含 ID 与显示名；按负责人筛选。
	owners := mustOK(http.MethodGet, "/api/v1/cmdb/owner-candidate", "")
	if !strings.Contains(owners, `"name"`) || strings.Contains(owners, "email") || strings.Contains(owners, "phone") {
		t.Fatalf("owner candidates must only expose id and name: %s", owners)
	}

	// ---- 批量编辑：负责人 + 标签增删 + 属性；不存在的 ID 单独失败、不影响其它条。
	res := batch("/api/v1/cmdb/ci:batchUpdate", `{"ids":["`+h1.ID+`","`+h2.ID+`","`+missing+`"],"owner":"`+e2eActorID+`","addTags":["batch"],"removeTags":["old"],"attrs":{"cores":8}}`)
	if res.Succeeded != 2 || res.Failed != 1 || len(res.Results) != 3 || res.Results[2].Ok || res.Results[2].Message == "" || res.Results[0].Name != "h1" {
		t.Fatalf("batch update = %+v", res)
	}
	g2, _ := getCI(t, ts, admin, h2.ID)
	if g2.Attrs["cores"] != float64(8) || g2.Attrs["ip"] != "10.0.0.2" {
		t.Fatalf("h2 after batch = %+v", g2)
	}
	body := mustOK(http.MethodGet, "/api/v1/cmdb/ci/"+h2.ID, "")
	norm := strings.ReplaceAll(body, ", ", ",")
	if !strings.Contains(norm, `"tags":["web","batch"]`) || !strings.Contains(norm, `"owner":"`+e2eActorID+`"`) {
		t.Fatalf("h2 tags/owner after batch: %s", body)
	}
	list := mustOK(http.MethodGet, "/api/v1/cmdb/ci?page=1&pageSize=20&owner="+e2eActorID, "")
	if !strings.Contains(list, `"total":"2"`) || strings.Contains(list, `"name":"h3"`) {
		t.Fatalf("filter by owner: %s", list)
	}
	// 属性不合法（未知字段）逐条报错；撞唯一规则逐条报错并指明规则。
	res = batch("/api/v1/cmdb/ci:batchUpdate", `{"ids":`+ids(h1, h2)+`,"attrs":{"nope":1}}`)
	if res.Failed != 2 || !strings.Contains(res.Results[0].Message, "nope") {
		t.Fatalf("batch invalid attrs = %+v", res)
	}
	res = batch("/api/v1/cmdb/ci:batchUpdate", `{"ids":`+ids(h1, h2)+`,"attrs":{"ip":"10.0.0.9"}}`)
	if res.Succeeded != 1 || res.Failed != 1 || !strings.Contains(res.Results[1].Message, "IP") {
		t.Fatalf("batch unique conflict = %+v", res)
	}
	// 请求校验：空 / 重复 / 超过 100 个 ID。
	for name, b := range map[string]string{"empty": `{"ids":[]}`, "dup": `{"ids":["` + h1.ID + `","` + h1.ID + `"]}`, "bad id": `{"ids":["x"]}`} {
		if code, resp := do(http.MethodPost, "/api/v1/cmdb/ci:batchDelete", b); code != http.StatusBadRequest {
			t.Fatalf("%s: status = %d body = %s", name, code, resp)
		}
	}

	// ---- 批量状态流转：非法流转逐条失败；已在目标状态视为成功。
	res = batch("/api/v1/cmdb/ci:batchTransition", `{"ids":`+ids(h1, h2, h3)+`,"status":"maintenance"}`)
	if res.Succeeded != 3 {
		t.Fatalf("batch transition = %+v", res)
	}
	res = batch("/api/v1/cmdb/ci:batchTransition", `{"ids":`+ids(h1)+`,"status":"maintenance"}`)
	if res.Succeeded != 1 {
		t.Fatalf("batch transition to same status = %+v", res)
	}
	res = batch("/api/v1/cmdb/ci:batchTransition", `{"ids":`+ids(h1)+`,"status":"planning"}`)
	if res.Failed != 1 || res.Results[0].Message == "" {
		t.Fatalf("batch invalid transition = %+v", res)
	}

	// ---- 批量删除：有关联的资源拒绝，其余进回收站。
	p1 := createCI(t, ts, admin, `{"modelCode":"part","name":"p1","attrs":{"kind":"memory"}}`)
	mustOK(http.MethodPost, "/api/v1/cmdb/ci/"+h1.ID+"/relation", `{"relationType":"host_has_part","direction":"outgoing","targetIds":["`+p1.ID+`"]}`)
	res = batch("/api/v1/cmdb/ci:batchDelete", `{"ids":`+ids(h1, h2, h3)+`}`)
	if res.Succeeded != 2 || res.Failed != 1 || res.Results[0].Ok || !strings.Contains(res.Results[0].Message, "relation") {
		t.Fatalf("batch delete = %+v", res)
	}
	if code, _ := do(http.MethodGet, "/api/v1/cmdb/ci/"+h2.ID, ""); code != http.StatusNotFound {
		t.Fatalf("deleted ci get: status = %d", code)
	}

	// ---- 回收站：只列已删除；缺省列表不含已删除。
	bin := mustOK(http.MethodGet, "/api/v1/cmdb/ci?page=1&pageSize=20&deleted=true&modelCode=host", "")
	if !strings.Contains(bin, `"total":"2"`) || !strings.Contains(bin, `"name":"h2"`) || !strings.Contains(bin, `"name":"h3"`) || strings.Contains(bin, `"name":"h1"`) {
		t.Fatalf("recycle bin: %s", bin)
	}
	if live := mustOK(http.MethodGet, "/api/v1/cmdb/ci?page=1&pageSize=20&modelCode=host", ""); !strings.Contains(live, `"total":"1"`) {
		t.Fatalf("live list: %s", live)
	}

	// ---- 恢复：名称 / 唯一规则被占用时拒绝；否则恢复并记历史；未删除的资源不能"恢复"。
	taker := createCI(t, ts, admin, `{"modelCode":"host","name":"h2","attrs":{"ip":"10.0.9.9"}}`)
	if code, resp := do(http.MethodPost, "/api/v1/cmdb/ci/"+h2.ID+":restore", `{}`); code != http.StatusConflict || !strings.Contains(resp, "CMDB_CI_DUPLICATE") || !strings.Contains(resp, "name") {
		t.Fatalf("restore with taken name: status = %d body = %s", code, resp)
	}
	mustOK(http.MethodPut, "/api/v1/cmdb/ci/"+taker.ID, `{"version":1,"name":"h2-new","attrs":{"ip":"10.0.0.2"}}`)
	if code, resp := do(http.MethodPost, "/api/v1/cmdb/ci/"+h2.ID+":restore", `{}`); code != http.StatusConflict || !strings.Contains(resp, "IP") {
		t.Fatalf("restore with taken unique value: status = %d body = %s", code, resp)
	}
	mustOK(http.MethodPost, "/api/v1/cmdb/ci/"+h3.ID+":restore", `{}`)
	if code, _ := do(http.MethodGet, "/api/v1/cmdb/ci/"+h3.ID, ""); code != http.StatusOK {
		t.Fatalf("restored ci get: status = %d", code)
	}
	if hist := mustOK(http.MethodGet, "/api/v1/cmdb/ci/"+h3.ID+"/history?page=1&pageSize=20", ""); !strings.Contains(hist, `"action":"restore"`) || !strings.Contains(hist, `"action":"delete"`) {
		t.Fatalf("restore history: %s", hist)
	}
	if code, _ := do(http.MethodPost, "/api/v1/cmdb/ci/"+h3.ID+":restore", `{}`); code != http.StatusNotFound {
		t.Fatalf("restore a live ci: status = %d", code)
	}
	// 恢复后的值重新受唯一规则保护。
	if code, _ := do(http.MethodPost, "/api/v1/cmdb/ci", `{"modelCode":"host","name":"h3b","attrs":{"ip":"10.0.0.3"}}`); code != http.StatusConflict {
		t.Fatalf("restored value must be protected again: status = %d", code)
	}

	// ---- 导出与列表同一组筛选（含负责人）。
	if csv := mustOK(http.MethodGet, "/api/v1/cmdb/ci:export?modelCode=host&owner="+e2eActorID, ""); !strings.Contains(csv, "h1") || strings.Contains(csv, "h3") {
		t.Fatalf("export must honour the owner filter: %s", csv)
	}

	// ---- 数据范围：只能看 part 的用户，对 host 的回收站 / 恢复 / 批量操作一律不可见、不可改。
	scoped := createUser(t, ts, admin, "batch_scoped")
	sb := testBearer(t, svc.signer, scoped.Id)
	srole := createRole(t, ts, admin, "配件管理", "batch_scoped")
	apis := make([]string, 0, 8)
	for _, op := range []string{"ListCIs", "RestoreCI", "BatchUpdateCIs", "BatchTransitionCIs", "BatchDeleteCIs"} {
		apis = append(apis, `"`+opCode("/cmdb.v1.CmdbCIService/"+op)+`"`)
	}
	mustOK(http.MethodPut, "/api/v1/system/role/"+srole.Id+"/permission", `{"menus":["cmdb.ci"],"apis":[`+strings.Join(apis, ",")+`]}`)
	mustOK(http.MethodPut, "/api/v1/system/user/"+scoped.Id+"/role", `{"role_ids":["`+srole.Id+`"]}`)
	mustOK(http.MethodPut, "/api/v1/cmdb/scope/role/"+srole.Id, `{"modelCodes":["part"]}`)
	if code, resp := doRequestWithToken(t, http.MethodGet, ts.URL+"/api/v1/cmdb/ci?page=1&pageSize=20&deleted=true&modelCode=host", sb, ""); code != http.StatusOK || strings.Contains(resp, "h2") {
		t.Fatalf("scoped recycle bin must hide out-of-scope resources: %d %s", code, resp)
	}
	if code, _ := doRequestWithToken(t, http.MethodPost, ts.URL+"/api/v1/cmdb/ci/"+h2.ID+":restore", sb, `{}`); code != http.StatusForbidden {
		t.Fatalf("scoped restore: status = %d", code)
	}
	for _, req := range [][2]string{
		{"/api/v1/cmdb/ci:batchUpdate", `{"ids":["` + h1.ID + `"],"env":"x"}`},
		{"/api/v1/cmdb/ci:batchTransition", `{"ids":["` + h1.ID + `"],"status":"active"}`},
		{"/api/v1/cmdb/ci:batchDelete", `{"ids":["` + h1.ID + `"]}`},
	} {
		code, resp := doRequestWithToken(t, http.MethodPost, ts.URL+req[0], sb, req[1])
		var b batchJSON
		_ = json.Unmarshal([]byte(resp), &b)
		if code != http.StatusOK || b.Failed != 1 || b.Results[0].Ok || b.Results[0].Name != "" {
			t.Fatalf("scoped %s must fail per item without leaking the name: %d %s", req[0], code, resp)
		}
	}
	if g, _ := getCI(t, ts, admin, h1.ID); g.Status != "maintenance" {
		t.Fatalf("out-of-scope batch must not change the resource: %+v", g)
	}

	// ---- 授权：只读角色不能批量写 / 恢复，但能取负责人候选。
	viewer := createUser(t, ts, admin, "batch_viewer")
	vb := testBearer(t, svc.signer, viewer.Id)
	role := createRole(t, ts, admin, "资源只读", "batch_viewer")
	mustOK(http.MethodPut, "/api/v1/system/role/"+role.Id+"/permission",
		`{"menus":["cmdb.ci"],"apis":["`+opCode("/cmdb.v1.CmdbCIService/ListCIs")+`","`+opCode("/cmdb.v1.CmdbCIService/ListOwnerCandidates")+`"]}`)
	mustOK(http.MethodPut, "/api/v1/system/user/"+viewer.Id+"/role", `{"role_ids":["`+role.Id+`"]}`)
	if code, _ := doRequestWithToken(t, http.MethodGet, ts.URL+"/api/v1/cmdb/owner-candidate", vb, ""); code != http.StatusOK {
		t.Fatalf("viewer owner candidates: status = %d", code)
	}
	for _, req := range [][2]string{
		{"/api/v1/cmdb/ci:batchUpdate", `{"ids":["` + h1.ID + `"],"owner":"x"}`},
		{"/api/v1/cmdb/ci:batchTransition", `{"ids":["` + h1.ID + `"],"status":"active"}`},
		{"/api/v1/cmdb/ci:batchDelete", `{"ids":["` + h1.ID + `"]}`},
		{"/api/v1/cmdb/ci/" + h2.ID + ":restore", `{}`},
	} {
		if code, _ := doRequestWithToken(t, http.MethodPost, ts.URL+req[0], vb, req[1]); code != http.StatusForbidden {
			t.Fatalf("viewer POST %s: status = %d, want 403", req[0], code)
		}
	}
}

// 数据质量：看板计数与列表的 issue 筛选同口径；退役资源不计；受数据范围约束。
func TestCmdb_Quality(t *testing.T) {
	t.Parallel()
	ts, svc := newTestHTTPServerWithServices(t)
	admin := testBearer(t, svc.signer, e2eActorID)
	cmdbSetup(t, ts, admin) // host：ip 必填；part：kind 必填
	mustOK := func(method, url, body string) string {
		t.Helper()
		code, resp := doRequestWithToken(t, method, ts.URL+url, admin, body)
		if code != http.StatusOK {
			t.Fatalf("%s %s: status = %d body = %s", method, url, code, resp)
		}
		return resp
	}
	h1 := createCI(t, ts, admin, `{"modelCode":"host","name":"q1","owner":"someone","attrs":{"ip":"10.1.0.1"}}`)
	createCI(t, ts, admin, `{"modelCode":"host","name":"q2","attrs":{"ip":"10.1.0.2"}}`)
	h3 := createCI(t, ts, admin, `{"modelCode":"host","name":"q3","attrs":{"ip":"10.1.0.3"}}`)
	p1 := createCI(t, ts, admin, `{"modelCode":"part","name":"qp","owner":"someone","attrs":{"kind":"disk"}}`)
	mustOK(http.MethodPost, "/api/v1/cmdb/ci/"+h1.ID+"/relation", `{"relationType":"host_has_part","direction":"outgoing","targetIds":["`+p1.ID+`"]}`)
	// q3 退役：不再计入任何问题。
	mustOK(http.MethodPost, "/api/v1/cmdb/ci/"+h3.ID+":transition", `{"version":1,"status":"retired"}`)

	type row struct {
		ModelCode       string `json:"modelCode"`
		Total           string `json:"total"`
		MissingRequired string `json:"missingRequired"`
		NoOwner         string `json:"noOwner"`
		Orphan          string `json:"orphan"`
		Stale           string `json:"stale"`
		Outdated        string `json:"outdated"`
	}
	var q struct {
		Items        []row `json:"items"`
		OutdatedDays int   `json:"outdatedDays"`
	}
	if err := json.Unmarshal([]byte(mustOK(http.MethodGet, "/api/v1/cmdb/quality", "")), &q); err != nil {
		t.Fatal(err)
	}
	byModel := map[string]row{}
	for _, r := range q.Items {
		byModel[r.ModelCode] = r
	}
	// host 在册 2（q1、q2）：q2 无负责人且无关联；q1 有负责人、有关联。
	if h := byModel["host"]; h.Total != "2" || h.NoOwner != "1" || h.Orphan != "1" || (h.MissingRequired != "" && h.MissingRequired != "0") {
		t.Fatalf("host quality = %+v (all: %+v)", h, q)
	}
	if p := byModel["part"]; p.Total != "1" || (p.Orphan != "" && p.Orphan != "0") || (p.NoOwner != "" && p.NoOwner != "0") {
		t.Fatalf("part quality = %+v", p)
	}
	if q.OutdatedDays != 180 || q.Items[0].ModelCode != "host" {
		t.Fatalf("quality meta / order = %+v", q)
	}
	// 列表筛选与看板同口径。
	for issue, want := range map[string]string{"no_owner": "q2", "orphan": "q2"} {
		list := mustOK(http.MethodGet, "/api/v1/cmdb/ci?page=1&pageSize=20&modelCode=host&issue="+issue, "")
		if !strings.Contains(list, `"total":"1"`) || !strings.Contains(list, `"name":"`+want+`"`) {
			t.Fatalf("issue=%s list: %s", issue, list)
		}
	}
	if code, _ := doRequestWithToken(t, http.MethodGet, ts.URL+"/api/v1/cmdb/ci?page=1&pageSize=20&issue=bogus", admin, ""); code != http.StatusBadRequest {
		t.Fatalf("unknown issue: status = %d", code)
	}

	// 数据范围：只能看 part 的用户看不到 host 的质量数据。
	user := createUser(t, ts, admin, "quality_scoped")
	role := createRole(t, ts, admin, "配件质量", "quality_scoped")
	mustOK(http.MethodPut, "/api/v1/system/role/"+role.Id+"/permission", `{"menus":["cmdb.ci"],"apis":["`+opCode("/cmdb.v1.CmdbInsightService/GetQuality")+`"]}`)
	mustOK(http.MethodPut, "/api/v1/system/user/"+user.Id+"/role", `{"role_ids":["`+role.Id+`"]}`)
	mustOK(http.MethodPut, "/api/v1/cmdb/scope/role/"+role.Id, `{"modelCodes":["part"]}`)
	code, resp := doRequestWithToken(t, http.MethodGet, ts.URL+"/api/v1/cmdb/quality", testBearer(t, svc.signer, user.Id), "")
	if code != http.StatusOK || strings.Contains(resp, `"host"`) || !strings.Contains(resp, `"part"`) {
		t.Fatalf("scoped quality: %d %s", code, resp)
	}
}

// 关联导出：CSV 的 rel: 列与 JSON 的 relations 与导入格式一致；影响分析按方向展开。
func TestCmdb_ExportRelationsAndFlow(t *testing.T) {
	t.Parallel()
	ts, svc := newTestHTTPServerWithServices(t)
	admin := testBearer(t, svc.signer, e2eActorID)
	cmdbSetup(t, ts, admin)
	mustOK := func(method, url, body string) string {
		t.Helper()
		code, resp := doRequestWithToken(t, method, ts.URL+url, admin, body)
		if code != http.StatusOK {
			t.Fatalf("%s %s: status = %d body = %s", method, url, code, resp)
		}
		return resp
	}
	h := createCI(t, ts, admin, `{"modelCode":"host","name":"eh","attrs":{"ip":"10.2.0.1"}}`)
	p1 := createCI(t, ts, admin, `{"modelCode":"part","name":"ep1","attrs":{"kind":"disk"}}`)
	p2 := createCI(t, ts, admin, `{"modelCode":"part","name":"ep2","attrs":{"kind":"memory"}}`)
	sw := createCI(t, ts, admin, `{"modelCode":"switch","name":"esw"}`)
	mustOK(http.MethodPost, "/api/v1/cmdb/ci/"+h.ID+"/relation", `{"relationType":"host_has_part","direction":"outgoing","targetIds":["`+p1.ID+`","`+p2.ID+`"]}`)
	mustOK(http.MethodPost, "/api/v1/cmdb/ci/"+h.ID+"/relation", `{"relationType":"host_uplink","direction":"outgoing","targetIds":["`+sw.ID+`"]}`)

	// 缺省不带关联列。
	if csv := mustOK(http.MethodGet, "/api/v1/cmdb/ci:export?modelCode=host", ""); strings.Contains(csv, "rel:") {
		t.Fatalf("relations must be opt-in: %s", csv)
	}
	csv := mustOK(http.MethodGet, "/api/v1/cmdb/ci:export?modelCode=host&withRelations=true", "")
	if !strings.Contains(csv, "rel:host_has_part:outgoing,rel:host_uplink:outgoing") || !strings.Contains(csv, "ep1;ep2,esw") {
		t.Fatalf("csv with relations: %s", csv)
	}
	// 对端视角：incoming 列。
	if csv := mustOK(http.MethodGet, "/api/v1/cmdb/ci:export?modelCode=part&withRelations=true", ""); !strings.Contains(csv, "rel:host_has_part:incoming") || !strings.Contains(csv, ",eh") {
		t.Fatalf("part csv with relations: %s", csv)
	}
	js := strings.ReplaceAll(mustOK(http.MethodGet, "/api/v1/cmdb/ci:export?modelCode=host&withRelations=true&format=json", ""), " ", "")
	if !strings.Contains(js, `{"relationType":"host_uplink","direction":"outgoing","targetName":"esw"}`) {
		t.Fatalf("json with relations: %s", js)
	}

	// 影响分析：从配件向上游能到主机，向下游到不了；从主机向下游到配件与交换机。
	type topo struct {
		Nodes []struct {
			Name string `json:"name"`
		} `json:"nodes"`
	}
	names := func(id, q string) string {
		var tp topo
		if err := json.Unmarshal([]byte(mustOK(http.MethodGet, "/api/v1/cmdb/ci/"+id+"/neighbors?depth=3"+q, "")), &tp); err != nil {
			t.Fatal(err)
		}
		out := make([]string, 0, len(tp.Nodes))
		for _, n := range tp.Nodes {
			out = append(out, n.Name)
		}
		return strings.Join(out, ",")
	}
	if got := names(p1.ID, "&flow=upstream"); got != "ep1,eh" {
		t.Fatalf("upstream of part = %s", got)
	}
	if got := names(p1.ID, "&flow=downstream"); got != "ep1" {
		t.Fatalf("downstream of part = %s", got)
	}
	if got := names(h.ID, "&flow=downstream"); !strings.Contains(got, "ep1") || !strings.Contains(got, "esw") {
		t.Fatalf("downstream of host = %s", got)
	}
	// 不分方向时，配件能经主机到达其它配件与交换机。
	if got := names(p1.ID, ""); !strings.Contains(got, "ep2") || !strings.Contains(got, "esw") {
		t.Fatalf("undirected from part = %s", got)
	}
	if code, _ := doRequestWithToken(t, http.MethodGet, ts.URL+"/api/v1/cmdb/ci/"+h.ID+"/neighbors?flow=sideways", admin, ""); code != http.StatusBadRequest {
		t.Fatalf("bad flow: status = %d", code)
	}
}

// 时间点回溯：按变更历史倒推资源在各时刻的状态。
func TestCmdb_StateAt(t *testing.T) {
	t.Parallel()
	ts, svc := newTestHTTPServerWithServices(t)
	admin := testBearer(t, svc.signer, e2eActorID)
	cmdbSetup(t, ts, admin)
	mustOK := func(method, url, body string) string {
		t.Helper()
		code, resp := doRequestWithToken(t, method, ts.URL+url, admin, body)
		if code != http.StatusOK {
			t.Fatalf("%s %s: status = %d body = %s", method, url, code, resp)
		}
		return resp
	}
	h := createCI(t, ts, admin, `{"modelCode":"host","name":"t0","env":"prod","tags":["a"],"attrs":{"ip":"10.3.0.1","cores":4}}`)
	step := func() { time.Sleep(15 * time.Millisecond) }
	step()
	mustOK(http.MethodPut, "/api/v1/cmdb/ci/"+h.ID, `{"version":1,"name":"t1","tags":{"items":["a","b"]},"attrs":{"ip":"10.3.0.2","cores":null}}`)
	step()
	mustOK(http.MethodPost, "/api/v1/cmdb/ci/"+h.ID+":transition", `{"version":2,"status":"maintenance"}`)
	step()
	mustOK(http.MethodDelete, "/api/v1/cmdb/ci/"+h.ID, "")
	step()
	mustOK(http.MethodPost, "/api/v1/cmdb/ci/"+h.ID+":restore", `{}`)

	// 各条变更的发生时间（倒序：restore, delete, transition, update, create）。
	var hist struct {
		Items []struct {
			Action     string `json:"action"`
			CreateTime string `json:"createTime"`
		} `json:"items"`
	}
	if err := json.Unmarshal([]byte(mustOK(http.MethodGet, "/api/v1/cmdb/ci/"+h.ID+"/history?page=1&pageSize=20", "")), &hist); err != nil || len(hist.Items) != 5 {
		t.Fatalf("history = %+v err=%v", hist, err)
	}
	at := map[string]string{}
	for _, it := range hist.Items {
		at[it.Action] = it.CreateTime
	}
	type state struct {
		Ci struct {
			Name   string         `json:"name"`
			Status string         `json:"status"`
			Tags   []string       `json:"tags"`
			Attrs  map[string]any `json:"attrs"`
		} `json:"ci"`
		Deleted bool `json:"deleted"`
	}
	get := func(when string) state {
		t.Helper()
		var s state
		if err := json.Unmarshal([]byte(mustOK(http.MethodGet, "/api/v1/cmdb/ci/"+h.ID+"/at?time="+when, "")), &s); err != nil {
			t.Fatal(err)
		}
		return s
	}
	// 刚创建完：原始名称 / 属性 / 标签。
	if s := get(at["create"]); s.Ci.Name != "t0" || s.Ci.Status != "active" || s.Ci.Attrs["ip"] != "10.3.0.1" || s.Ci.Attrs["cores"] != float64(4) || strings.Join(s.Ci.Tags, ",") != "a" || s.Deleted {
		t.Fatalf("state after create = %+v", s)
	}
	// 更新之后、流转之前：新名称与属性（cores 已清空），状态仍为在用。
	if s := get(at["update"]); s.Ci.Name != "t1" || s.Ci.Status != "active" || s.Ci.Attrs["ip"] != "10.3.0.2" || s.Ci.Attrs["cores"] != nil || strings.Join(s.Ci.Tags, ",") != "a,b" {
		t.Fatalf("state after update = %+v", s)
	}
	if s := get(at["transition"]); s.Ci.Status != "maintenance" || s.Deleted {
		t.Fatalf("state after transition = %+v", s)
	}
	// 删除之后、恢复之前：标记为已删除。
	if s := get(at["delete"]); !s.Deleted || s.Ci.Name != "t1" {
		t.Fatalf("state while deleted = %+v", s)
	}
	if s := get(at["restore"]); s.Deleted || s.Ci.Status != "maintenance" {
		t.Fatalf("state after restore = %+v", s)
	}
	// 创建之前：不存在。缺少时间参数：400。
	if code, body := doRequestWithToken(t, http.MethodGet, ts.URL+"/api/v1/cmdb/ci/"+h.ID+"/at?time=2000-01-01T00:00:00Z", admin, ""); code != http.StatusNotFound {
		t.Fatalf("before creation: status = %d body = %s", code, body)
	}
	if code, _ := doRequestWithToken(t, http.MethodGet, ts.URL+"/api/v1/cmdb/ci/"+h.ID+"/at", admin, ""); code != http.StatusBadRequest {
		t.Fatalf("missing time: status = %d", code)
	}
}

// 一批加固项：必填字段空串、CSV 防公式注入、关联名称转义、导入不受行序影响、认领须有编辑资源权限、
// 解除同步托管的前置条件。
func TestCmdb_Hardening(t *testing.T) {
	t.Parallel()
	ts, svc := newTestHTTPServerWithServices(t)
	admin := testBearer(t, svc.signer, e2eActorID)
	cmdbSetup(t, ts, admin)
	do := func(method, url, body string) (int, string) {
		return doRequestWithToken(t, method, ts.URL+url, admin, body)
	}
	mustOK := func(method, url, body string) string {
		t.Helper()
		code, resp := do(method, url, body)
		if code != http.StatusOK {
			t.Fatalf("%s %s: status = %d body = %s", method, url, code, resp)
		}
		return resp
	}

	// ---- 必填字段写入空串视为未填（新建 / 更新 / 导入）；非必填字段允许空串。
	mustOK(http.MethodPost, "/api/v1/cmdb/model/host/field", `{"code":"note","name":"备注","type":"string"}`)
	mustOK(http.MethodPost, "/api/v1/cmdb/model/host/field", `{"code":"site","name":"站点","type":"string","required":true}`)
	if code, body := do(http.MethodPost, "/api/v1/cmdb/ci", `{"modelCode":"host","name":"r0","attrs":{"ip":"10.4.0.1","site":""}}`); code != http.StatusBadRequest || !strings.Contains(body, "site") {
		t.Fatalf("create with empty required string: %d %s", code, body)
	}
	r1 := createCI(t, ts, admin, `{"modelCode":"host","name":"r1","attrs":{"ip":"10.4.0.1","site":"bj","note":""}}`)
	if code, body := do(http.MethodPut, "/api/v1/cmdb/ci/"+r1.ID, `{"version":1,"attrs":{"site":""}}`); code != http.StatusBadRequest || !strings.Contains(body, "site") {
		t.Fatalf("update required to empty string: %d %s", code, body)
	}
	mustOK(http.MethodPut, "/api/v1/cmdb/ci/"+r1.ID, `{"version":1,"attrs":{"note":"x"}}`)

	// ---- CSV：以 = + - @ 开头的文本单元格前置单引号；数值不受影响。
	createCI(t, ts, admin, `{"modelCode":"host","name":"=HYPERLINK(\"http://x\")","env":"+env","owner":"@who","tags":["-t"],"attrs":{"ip":"10.4.0.2","site":"=1+1","cores":8}}`)
	csv := mustOK(http.MethodGet, "/api/v1/cmdb/ci:export?modelCode=host", "")
	for _, want := range []string{`"'=HYPERLINK(""http://x"")"`, `'+env`, `'@who`, `'-t`, `'=1+1`, `,8,`} {
		if !strings.Contains(csv, want) {
			t.Fatalf("csv must neutralise formula cells, missing %s in:\n%s", want, csv)
		}
	}
	if strings.Contains(csv, "\n=") || strings.Contains(csv, ",=") || strings.Contains(csv, ",@") {
		t.Fatalf("csv still has a formula-leading cell:\n%s", csv)
	}

	// ---- 同步只读字段：只对由采集源维护的资源禁止人工修改；人工资源可以维护。
	mustOK(http.MethodPost, "/api/v1/cmdb/model/host/field", `{"code":"agent","name":"Agent","type":"string","owner":"sync"}`)
	mustOK(http.MethodPut, "/api/v1/cmdb/ci/"+r1.ID, `{"version":2,"attrs":{"agent":"v1"}}`)

	// ---- 关联列：对端名称含分号时，该关系改用单值列（rel1:，一列一个名称、不拆分、不转义）。
	sw1 := createCI(t, ts, admin, `{"modelCode":"switch","name":"sw;a"}`)
	sw2 := createCI(t, ts, admin, `{"modelCode":"switch","name":"sw-b"}`)
	mustOK(http.MethodPost, "/api/v1/cmdb/ci/"+r1.ID+"/relation", `{"relationType":"host_uplink","direction":"outgoing","targetIds":["`+sw1.ID+`","`+sw2.ID+`"]}`)
	if csv := mustOK(http.MethodGet, "/api/v1/cmdb/ci:export?modelCode=host&withRelations=true&keyword=r1", ""); !strings.Contains(csv, "rel1:host_uplink:outgoing,rel1:host_uplink:outgoing") ||
		!strings.Contains(csv, ",sw-b,sw;a") || strings.Contains(csv, `\`) {
		t.Fatalf("names with a separator must use single-value columns, unescaped:\n%s", csv)
	}

	// ---- 导入：同一批内互相引用（先出现的行引用后出现的行）不受行序影响；试运行与正式结果一致。
	mustOK(http.MethodPost, "/api/v1/cmdb/relation-type", `{"code":"host_peer","name":"互备","forwardName":"互备于","backwardName":"被互备","srcModel":"host","dstModel":"host","cardinality":"many_to_many"}`)
	rows := `[{"name":"imp-a","attrs":{"ip":"10.4.1.1","site":"bj"},"relations":[{"relationType":"host_peer","direction":"outgoing","targetName":"imp-b"}]},
	          {"name":"imp-b","attrs":{"ip":"10.4.1.2","site":"bj"}}]`
	for _, dry := range []string{"true", "false"} {
		resp := mustOK(http.MethodPost, "/api/v1/cmdb/ci:import", `{"modelCode":"host","dryRun":`+dry+`,"rows":`+rows+`}`)
		if !strings.Contains(resp, `"created":2`) || strings.Contains(resp, "relation failed") || !strings.Contains(resp, "relations linked: 1") {
			t.Fatalf("import (dryRun=%s) with a forward reference: %s", dry, resp)
		}
	}
	if list := mustOK(http.MethodGet, "/api/v1/cmdb/ci?page=1&pageSize=10&modelCode=host&relType=host_peer&relDirection=outgoing", ""); !strings.Contains(list, `"name":"imp-a"`) {
		t.Fatalf("forward-referenced relation must exist: %s", list)
	}

	// ---- 认领：只有采集源权限、没有"编辑资源"权限的用户 403；两者都有才进入业务校验。
	mustOK(http.MethodPost, "/api/v1/cmdb/sync/source", `{"name":"h-src","provider":"vmware","config":{"url":"https://vc/sdk","username":"u"},"credential":"p"}`)
	var srcs struct {
		Items []struct {
			ID string `json:"id"`
		} `json:"items"`
	}
	_ = json.Unmarshal([]byte(mustOK(http.MethodGet, "/api/v1/cmdb/sync/source?page=1&pageSize=10", "")), &srcs)
	if len(srcs.Items) == 0 {
		t.Fatal("no sync source")
	}
	claimURL := "/api/v1/cmdb/sync/source/" + srcs.Items[0].ID + "/conflict:claim"
	claimBody := `{"modelCode":"host","externalId":"e1","ciId":"` + r1.ID + `"}`
	user := createUser(t, ts, admin, "claim_user")
	ub := testBearer(t, svc.signer, user.Id)
	role := createRole(t, ts, admin, "同步管理", "claim_user")
	// 数据范围 fail-closed：没有范围行的角色什么都看不到，这里显式配成不限，让请求走到接口权限与业务校验。
	mustOK(http.MethodPut, "/api/v1/cmdb/scope/role/"+role.Id, `{"modelCodes":[]}`)
	grant := func(ops ...string) {
		t.Helper()
		apis := make([]string, 0, len(ops))
		for _, op := range ops {
			apis = append(apis, `"`+opCode(op)+`"`)
		}
		mustOK(http.MethodPut, "/api/v1/system/role/"+role.Id+"/permission", `{"menus":["cmdb.sync"],"apis":[`+strings.Join(apis, ",")+`]}`)
	}
	grant("/cmdb.v1.CmdbSyncService/ClaimConflict")
	mustOK(http.MethodPut, "/api/v1/system/user/"+user.Id+"/role", `{"role_ids":["`+role.Id+`"]}`)
	if code, body := doRequestWithToken(t, http.MethodPost, ts.URL+claimURL, ub, claimBody); code != http.StatusForbidden {
		t.Fatalf("claim without edit-resource permission: %d %s", code, body)
	}
	grant("/cmdb.v1.CmdbSyncService/ClaimConflict", "/cmdb.v1.CmdbCIService/UpdateCI")
	if code, body := doRequestWithToken(t, http.MethodPost, ts.URL+claimURL, ub, claimBody); code != http.StatusNotFound {
		t.Fatalf("claim with both permissions must reach the business check (no such conflict): %d %s", code, body)
	}

	// ---- 解除同步托管：人工资源不适用。
	if code, body := do(http.MethodPost, "/api/v1/cmdb/ci/"+r1.ID+":unclaim", `{}`); code != http.StatusBadRequest || !strings.Contains(body, "sync") {
		t.Fatalf("unclaim a manual resource: %d %s", code, body)
	}
}

// 保存的视图：服务端存储、按用户隔离、同名覆盖、数量与大小上限、数据范围。
func TestCmdb_CIViews(t *testing.T) {
	t.Parallel()
	ts, svc := newTestHTTPServerWithServices(t)
	admin := testBearer(t, svc.signer, e2eActorID)
	cmdbSetup(t, ts, admin)
	call := func(bearer, method, url, body string) (int, string) {
		return doRequestWithToken(t, method, ts.URL+url, bearer, body)
	}
	mustOK := func(method, url, body string) string {
		t.Helper()
		code, resp := call(admin, method, url, body)
		if code != http.StatusOK {
			t.Fatalf("%s %s: status = %d body = %s", method, url, code, resp)
		}
		return resp
	}
	mustOK(http.MethodPut, "/api/v1/cmdb/ci-view", `{"modelCode":"host","name":" 生产机器 ","filters":{"env":"prod","attr_ip":"10.0.0.1"}}`)
	mustOK(http.MethodPut, "/api/v1/cmdb/ci-view", `{"modelCode":"host","name":"生产机器","filters":{"env":"prod"}}`) // 同名覆盖
	mustOK(http.MethodPut, "/api/v1/cmdb/ci-view", `{"modelCode":"host","name":"a-first","filters":{"keyword":"x"}}`)
	list := strings.ReplaceAll(mustOK(http.MethodGet, "/api/v1/cmdb/ci-view?modelCode=host", ""), " ", "")
	if strings.Count(list, `"name"`) != 2 || !strings.Contains(list, `{"name":"生产机器","filters":{"env":"prod"}}`) || strings.Index(list, "a-first") > strings.Index(list, "生产机器") {
		t.Fatalf("views = %s", list)
	}
	// 按模型隔离。
	if other := mustOK(http.MethodGet, "/api/v1/cmdb/ci-view?modelCode=part", ""); strings.Contains(other, "a-first") {
		t.Fatalf("views must be per model: %s", other)
	}
	// 校验：模型不存在、缺 filters、名称为空白、过大。
	for name, body := range map[string]string{
		"blank name": `{"modelCode":"host","name":"   ","filters":{"a":1}}`,
		"no filters": `{"modelCode":"host","name":"x"}`,
		"too large":  `{"modelCode":"host","name":"x","filters":{"k":"` + strings.Repeat("v", 5000) + `"}}`,
	} {
		if code, resp := call(admin, http.MethodPut, "/api/v1/cmdb/ci-view", body); code != http.StatusBadRequest {
			t.Fatalf("%s: status = %d body = %s", name, code, resp)
		}
	}
	if code, _ := call(admin, http.MethodPut, "/api/v1/cmdb/ci-view", `{"modelCode":"nope","name":"x","filters":{"a":1}}`); code != http.StatusNotFound {
		t.Fatalf("unknown model: status = %d", code)
	}
	// 上限：每模型 20 个；覆盖已有的不受限。
	for i := 0; i < 18; i++ {
		mustOK(http.MethodPut, "/api/v1/cmdb/ci-view", `{"modelCode":"host","name":"v`+string(rune('a'+i))+`","filters":{"a":1}}`)
	}
	if code, resp := call(admin, http.MethodPut, "/api/v1/cmdb/ci-view", `{"modelCode":"host","name":"one-too-many","filters":{"a":1}}`); code != http.StatusBadRequest || !strings.Contains(resp, "20") {
		t.Fatalf("limit: status = %d body = %s", code, resp)
	}
	mustOK(http.MethodPut, "/api/v1/cmdb/ci-view", `{"modelCode":"host","name":"a-first","filters":{"keyword":"y"}}`)
	// 删除（幂等）。
	mustOK(http.MethodPost, "/api/v1/cmdb/ci-view:delete", `{"modelCode":"host","name":"a-first"}`)
	mustOK(http.MethodPost, "/api/v1/cmdb/ci-view:delete", `{"modelCode":"host","name":"a-first"}`)
	if l := mustOK(http.MethodGet, "/api/v1/cmdb/ci-view?modelCode=host", ""); strings.Contains(l, "a-first") {
		t.Fatalf("deleted view still listed: %s", l)
	}

	// 按用户隔离：另一个用户看不到、删不掉别人的视图；范围外的模型不能保存。
	user := createUser(t, ts, admin, "view_user")
	ub := testBearer(t, svc.signer, user.Id)
	role := createRole(t, ts, admin, "视图用户", "view_user")
	apis := make([]string, 0, 3)
	for _, op := range []string{"ListCIViews", "SaveCIView", "DeleteCIView"} {
		apis = append(apis, `"`+opCode("/cmdb.v1.CmdbInsightService/"+op)+`"`)
	}
	mustOK(http.MethodPut, "/api/v1/system/role/"+role.Id+"/permission", `{"menus":["cmdb.ci"],"apis":[`+strings.Join(apis, ",")+`]}`)
	mustOK(http.MethodPut, "/api/v1/system/user/"+user.Id+"/role", `{"role_ids":["`+role.Id+`"]}`)
	mustOK(http.MethodPut, "/api/v1/cmdb/scope/role/"+role.Id, `{"modelCodes":["part"]}`)
	if code, resp := call(ub, http.MethodGet, "/api/v1/cmdb/ci-view?modelCode=host", ""); code != http.StatusOK || strings.Contains(resp, "生产机器") {
		t.Fatalf("views must be per user: %d %s", code, resp)
	}
	if code, _ := call(ub, http.MethodPost, "/api/v1/cmdb/ci-view:delete", `{"modelCode":"host","name":"生产机器"}`); code != http.StatusOK {
		t.Fatalf("delete own (missing) view: %d", code)
	}
	if l := mustOK(http.MethodGet, "/api/v1/cmdb/ci-view?modelCode=host", ""); !strings.Contains(l, "生产机器") {
		t.Fatalf("another user's delete must not remove my view: %s", l)
	}
	if code, _ := call(ub, http.MethodPut, "/api/v1/cmdb/ci-view", `{"modelCode":"host","name":"x","filters":{"a":1}}`); code != http.StatusForbidden {
		t.Fatalf("save a view on an out-of-scope model: %d", code)
	}
	if code, _ := call(ub, http.MethodPut, "/api/v1/cmdb/ci-view", `{"modelCode":"part","name":"mine","filters":{"a":1}}`); code != http.StatusOK {
		t.Fatalf("save a view in scope: %d", code)
	}
}

// 彻底删除（HTTP 全链路）：只处理回收站里的资源；数据范围与恢复同口径；需要单独的接口权限（有删除 / 恢复
// 权限也不行）；删除后不可恢复，全局审计留下一条不含属性值的 purge 记录。
func TestCmdb_Purge(t *testing.T) {
	t.Parallel()
	ts, svc := newTestHTTPServerWithServices(t)
	admin := testBearer(t, svc.signer, e2eActorID)
	cmdbSetup(t, ts, admin)
	mustOK := func(method, url, body string) string {
		t.Helper()
		code, resp := doRequestWithToken(t, method, ts.URL+url, admin, body)
		if code != http.StatusOK {
			t.Fatalf("%s %s: status = %d body = %s", method, url, code, resp)
		}
		return resp
	}
	purge := func(bearer string, ids ...string) (int, batchJSON) {
		t.Helper()
		code, resp := doRequestWithToken(t, http.MethodPost, ts.URL+"/api/v1/cmdb/ci:purge", bearer, `{"ids":["`+strings.Join(ids, `","`)+`"]}`)
		var b batchJSON
		_ = json.Unmarshal([]byte(resp), &b)
		return code, b
	}
	live := createCI(t, ts, admin, `{"modelCode":"switch","name":"sw-live"}`)
	gone := createCI(t, ts, admin, `{"modelCode":"switch","name":"sw-gone","env":"prod"}`)
	mustOK(http.MethodDelete, "/api/v1/cmdb/ci/"+gone.ID, "")

	// ---- 授权：有删除 / 恢复接口权限、但没有彻底删除权限的角色被拒。
	deleter := createUser(t, ts, admin, "purge_deleter")
	db := testBearer(t, svc.signer, deleter.Id)
	drole := createRole(t, ts, admin, "资源删除", "purge_deleter")
	apis := make([]string, 0, 4)
	for _, op := range []string{"ListCIs", "DeleteCI", "BatchDeleteCIs", "RestoreCI"} {
		apis = append(apis, `"`+opCode("/cmdb.v1.CmdbCIService/"+op)+`"`)
	}
	mustOK(http.MethodPut, "/api/v1/system/role/"+drole.Id+"/permission", `{"menus":["cmdb.ci"],"elements":["cmdb.ci.delete"],"apis":[`+strings.Join(apis, ",")+`]}`)
	mustOK(http.MethodPut, "/api/v1/system/user/"+deleter.Id+"/role", `{"role_ids":["`+drole.Id+`"]}`)
	if code, _ := purge(db, gone.ID); code != http.StatusForbidden {
		t.Fatalf("purge without the purge permission: status = %d, want 403", code)
	}

	// ---- 数据范围：有彻底删除权限但范围只含 part 的用户，对 switch 的回收站资源逐条失败且不带出名称。
	scoped := createUser(t, ts, admin, "purge_scoped")
	sb := testBearer(t, svc.signer, scoped.Id)
	srole := createRole(t, ts, admin, "配件清理", "purge_scoped")
	mustOK(http.MethodPut, "/api/v1/system/role/"+srole.Id+"/permission",
		`{"menus":["cmdb.ci"],"elements":["cmdb.ci.purge"],"apis":["`+opCode("/cmdb.v1.CmdbCIService/ListCIs")+`","`+opCode("/cmdb.v1.CmdbCIService/PurgeCIs")+`"]}`)
	mustOK(http.MethodPut, "/api/v1/system/user/"+scoped.Id+"/role", `{"role_ids":["`+srole.Id+`"]}`)
	mustOK(http.MethodPut, "/api/v1/cmdb/scope/role/"+srole.Id, `{"modelCodes":["part"]}`)
	if code, b := purge(sb, gone.ID); code != http.StatusOK || b.Failed != 1 || b.Results[0].Ok || b.Results[0].Name != "" {
		t.Fatalf("out-of-scope purge must fail per item without leaking the name: %d %+v", code, b)
	}
	if bin := mustOK(http.MethodGet, "/api/v1/cmdb/ci?page=1&pageSize=20&deleted=true&modelCode=switch", ""); !strings.Contains(bin, `"total":"1"`) {
		t.Fatalf("rejected purges must leave the recycle bin untouched: %s", bin)
	}

	// ---- 只处理回收站里的资源：在册资源按不存在失败、仍在册；回收站里的被删除。
	code, b := purge(admin, live.ID, gone.ID)
	if code != http.StatusOK || b.Succeeded != 1 || b.Failed != 1 || b.Results[0].Ok || !b.Results[1].Ok || b.Results[1].Name != "sw-gone" {
		t.Fatalf("purge live + deleted = %d %+v", code, b)
	}
	if code, _ := doRequestWithToken(t, http.MethodGet, ts.URL+"/api/v1/cmdb/ci/"+live.ID, admin, ""); code != http.StatusOK {
		t.Fatalf("a live resource must survive purge: status = %d", code)
	}
	if code, _ := doRequestWithToken(t, http.MethodPost, ts.URL+"/api/v1/cmdb/ci/"+gone.ID+":restore", admin, `{}`); code != http.StatusNotFound {
		t.Fatalf("restore after purge: status = %d, want 404", code)
	}
	if code, b := purge(admin, gone.ID); code != http.StatusOK || b.Failed != 1 {
		t.Fatalf("purge twice = %d %+v", code, b)
	}

	// ---- 留痕：全局审计里有这条 purge 记录（名称 / 类型取自记录本身），不含属性。
	hist := mustOK(http.MethodGet, "/api/v1/cmdb/history?page=1&pageSize=20&action=purge", "")
	if !strings.Contains(hist, `"total":"1"`) || !strings.Contains(hist, `"ciName":"sw-gone"`) || !strings.Contains(hist, `"modelCode":"switch"`) || strings.Contains(hist, `"attrs"`) {
		t.Fatalf("purge audit record: %s", hist)
	}
}
