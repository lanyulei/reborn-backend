package service

import (
	"reflect"
	"strings"
	"testing"
	"time"

	v1 "github.com/lanyulei/reborn/backend/core/api/provision/v1"
	biz "github.com/lanyulei/reborn/backend/core/internal/biz/provision"
	pc "github.com/lanyulei/reborn/backend/kit/provisioncontract"

	"buf.build/go/protovalidate"
)

// 三期接口的请求 → 用例入参、用例结果 → 响应的转换（纯函数）。

const (
	testStackA = "01a2490d-31cf-7c06-b524-f9bf52165ffb"
	testStackB = "01a2490d-31cf-7c06-b524-f9bf52165ffc"
)

// 状态操作：导入请求的三项原样进用例；清单项的每一列都出现在响应里。
func TestStateOpConversion(t *testing.T) {
	in := toStateOpInput(&v1.ImportProvisionResourceRequest{
		StackId: testStackA, Address: "alicloud_instance.web[0]", ExternalId: "i-1", ResourceType: "alicloud_instance", Note: "存量",
	})
	if want := (biz.StateOpInput{Address: "alicloud_instance.web[0]", ExternalID: "i-1", Note: "存量"}); in != want {
		t.Fatalf("input = %+v, want %+v", in, want)
	}
	if toProtoStateOp(nil) != nil {
		t.Fatal("a nil op must stay nil")
	}
	at := time.Date(2026, 12, 18, 8, 0, 0, 0, time.UTC)
	got := toProtoStateOp(&biz.StateOp{
		ID: "op1", StackID: testStackA, Kind: pc.OpImport, Address: "a.b", ResourceType: "a", ExternalID: "x-1",
		Source: pc.OpSourceOrphan, Status: pc.OpFailed, PlanID: "p1", DriftID: "d1", FailReason: "不在计划里", Note: "n",
		CreateUser: "u1", CreateTime: at,
	})
	if got.GetId() != "op1" || got.GetKind() != pc.OpImport || got.GetAddress() != "a.b" || got.GetResourceType() != "a" ||
		got.GetExternalId() != "x-1" || got.GetSource() != pc.OpSourceOrphan || got.GetStatus() != pc.OpFailed ||
		got.GetPlanId() != "p1" || got.GetDriftId() != "d1" || got.GetFailReason() != "不在计划里" || got.GetNote() != "n" ||
		got.GetCreateUser() != "u1" || !got.GetCreateTime().AsTime().Equal(at) {
		t.Fatalf("op = %+v", got)
	}
}

// 栈迁移：请求里的资源对按顺序进用例；迁移的两个栈、步骤、资源与当前计划 / 运行都出现在响应里，没结束时没有完成时间。
func TestTransferConversion(t *testing.T) {
	in := toTransferInput(&v1.CreateProvisionTransferRequest{
		SourceStackId: testStackA, TargetStackId: testStackB,
		Items: []*v1.ProvisionTransferTarget{{Source: "a.x", Target: "a.y"}, {Source: "b.x[0]", Target: "b.x[1]"}},
	})
	want := biz.TransferInput{
		SourceStackID: testStackA, TargetStackID: testStackB,
		Items: []biz.TransferInputItem{{Source: "a.x", Target: "a.y"}, {Source: "b.x[0]", Target: "b.x[1]"}},
	}
	if !reflect.DeepEqual(in, want) {
		t.Fatalf("input = %+v, want %+v", in, want)
	}
	if toProtoTransfer(nil) != nil {
		t.Fatal("a nil transfer must stay nil")
	}
	at := time.Date(2026, 12, 18, 8, 0, 0, 0, time.UTC)
	tr := &biz.Transfer{
		ID: "t1", SourceStackID: testStackA, TargetStackID: testStackB, SourceName: "src", TargetName: "dst",
		Status: biz.TransferImporting, Step: biz.StepPlanImport,
		Items:         []biz.TransferItem{{Source: "a.x", Target: "a.y", ExternalID: "x-1", ResourceType: "a"}},
		CurrentPlanID: "p1", CurrentRunID: "r1", FailReason: "", CreateUser: "u1", CreateTime: at,
		SourceProjectID: "proj", // 数据范围用，不出接口
	}
	got := toProtoTransfer(tr)
	if got.GetId() != "t1" || got.GetSourceStackId() != testStackA || got.GetSourceStackName() != "src" ||
		got.GetTargetStackId() != testStackB || got.GetTargetStackName() != "dst" || got.GetStatus() != biz.TransferImporting ||
		got.GetStep() != biz.StepPlanImport || got.GetCurrentPlanId() != "p1" || got.GetCurrentRunId() != "r1" ||
		got.GetCreateUser() != "u1" || !got.GetCreateTime().AsTime().Equal(at) || got.GetDoneTime() != nil {
		t.Fatalf("transfer = %+v", got)
	}
	if len(got.GetItems()) != 1 || got.GetItems()[0].GetSource() != "a.x" || got.GetItems()[0].GetTarget() != "a.y" ||
		got.GetItems()[0].GetExternalId() != "x-1" || got.GetItems()[0].GetResourceType() != "a" {
		t.Fatalf("items = %+v", got.GetItems())
	}
	tr.Status, tr.DoneTime, tr.FailReason = biz.TransferFailed, &at, "人工终止"
	if got = toProtoTransfer(tr); !got.GetDoneTime().AsTime().Equal(at) || got.GetFailReason() != "人工终止" {
		t.Fatalf("finished transfer = %+v", got)
	}
}

// 状态预检 / 迁入：资源清单与已属于别的栈的标识原样带回；迁入写下的是第 1 个状态版本、不是运行写入的。
func TestStateIOConversion(t *testing.T) {
	refs := []pc.StateResourceRef{{Address: "a.x", Type: "a", Provider: "p", ExternalID: "x-1"}, {Address: "b.y", Type: "b"}}
	ins := toProtoInspect(&pc.StateInspectResponse{Serial: 7, Lineage: "l", Resources: refs, ForeignResources: []string{"x-1"}})
	if ins.GetSerial() != 7 || len(ins.GetResources()) != 2 || ins.GetResources()[0].GetAddress() != "a.x" ||
		ins.GetResources()[0].GetType() != "a" || ins.GetResources()[0].GetExternalId() != "x-1" ||
		!reflect.DeepEqual(ins.GetForeignResources(), []string{"x-1"}) {
		t.Fatalf("inspect = %+v", ins)
	}
	if empty := toProtoInspect(&pc.StateInspectResponse{}); empty.GetResources() == nil || len(empty.GetResources()) != 0 {
		t.Fatalf("an empty state must list no resources, got %+v", empty.GetResources())
	}
	imp := toProtoImport(&biz.ImportResult{
		VersionID: "v1", ExecutorSerial: 7, Lineage: "l", ResourceCount: 2, Resources: refs, ConfirmRunID: "r1",
	})
	v := imp.GetStateVersion()
	if imp.GetResourceCount() != 2 || v.GetId() != "v1" || v.GetSerial() != 1 || v.GetExecutorSerial() != 7 ||
		v.GetLineage() != "l" || v.GetResourceCount() != 2 || v.GetRunId() != "" {
		t.Fatalf("import = %+v", imp)
	}
	if imp.GetConfirmRunId() != "r1" {
		t.Fatalf("the confirm run must be returned, got %q", imp.GetConfirmRunId())
	}
	if none := toProtoImport(&biz.ImportResult{VersionID: "v1"}); none.GetConfirmRunId() != "" {
		t.Fatalf("no confirm run submitted must stay empty, got %q", none.GetConfirmRunId())
	}
	if name := exportFilename(testStackA); name != "stack-"+testStackA+".tar.gz" {
		t.Fatalf("export filename = %q", name)
	}
}

// 实时候选项：模板版本、变量、云账号、地域与依赖项的取值进用例；栈、归属项目、环境没给时为空（按新建栈的表单查），
// 给了就原样带进用例（以哪个为准由 biz 判定）。
func TestOptionsConversion(t *testing.T) {
	region := "cn-hangzhou"
	q := toOptionsQuery(&v1.ListProvisionVariableOptionsRequest{
		VersionId: "ver", Variable: "subnet", AccountId: "acct", Region: &region, Values: map[string]string{"vpc": `"vpc-1"`},
	})
	if q.VersionID != "ver" || q.Variable != "subnet" || q.AccountID != "acct" || q.Region != region ||
		string(q.Values["vpc"]) != `"vpc-1"` || q.StackID != "" || q.ProjectID != "" || q.Production {
		t.Fatalf("query = %+v", q)
	}
	if q := toOptionsQuery(&v1.ListProvisionVariableOptionsRequest{VersionId: "ver", Variable: "zone", AccountId: "acct"}); q.Region != "" || q.Values != nil {
		t.Fatalf("query without region / values = %+v", q)
	}
	stackID, projectID := testStackA, testStackB
	q = toOptionsQuery(&v1.ListProvisionVariableOptionsRequest{
		VersionId: "ver", Variable: "vpc", StackId: &stackID, ProjectId: &projectID, Production: true,
	})
	if q.StackID != testStackA || q.ProjectID != testStackB || !q.Production || q.AccountID != "" {
		t.Fatalf("query with stack / project / production = %+v", q)
	}
	items := toProtoOptionItems([]pc.OptionItem{{Value: "ecs.g7.large", Label: "g7", Detail: "2 核 8G"}})
	if len(items) != 1 || items[0].GetValue() != "ecs.g7.large" || items[0].GetLabel() != "g7" || items[0].GetDetail() != "2 核 8G" {
		t.Fatalf("items = %+v", items)
	}
	if empty := toProtoOptionItems(nil); empty == nil || len(empty) != 0 {
		t.Fatalf("no options must be an empty list, got %+v", empty)
	}
}

// 终止栈迁移：标识须是 uuid、原因 1-500 字符（边界上的校验在 proto 里）；响应带回终止之后的迁移。
func TestAbortTransferContract(t *testing.T) {
	for _, tc := range []struct {
		name string
		req  *v1.AbortProvisionTransferRequest
		ok   bool
	}{
		{"valid", &v1.AbortProvisionTransferRequest{Id: testStackA, Reason: "卡住了"}, true},
		{"longest reason", &v1.AbortProvisionTransferRequest{Id: testStackA, Reason: strings.Repeat("x", 500)}, true},
		{"reason is required", &v1.AbortProvisionTransferRequest{Id: testStackA}, false},
		{"reason too long", &v1.AbortProvisionTransferRequest{Id: testStackA, Reason: strings.Repeat("x", 501)}, false},
		{"id must be a uuid", &v1.AbortProvisionTransferRequest{Id: "t1", Reason: "x"}, false},
	} {
		if err := protovalidate.Validate(tc.req); (err == nil) != tc.ok {
			t.Fatalf("%s: validate = %v", tc.name, err)
		}
	}
	at := time.Date(2026, 12, 18, 8, 0, 0, 0, time.UTC)
	resp := &v1.AbortProvisionTransferResponse{Transfer: toProtoTransfer(&biz.Transfer{
		ID: "t1", Status: biz.TransferFailed, FailReason: "人工终止：卡住了", CreateTime: at, DoneTime: &at,
	})}
	if got := resp.GetTransfer(); got.GetStatus() != biz.TransferFailed || got.GetFailReason() != "人工终止：卡住了" ||
		!got.GetDoneTime().AsTime().Equal(at) {
		t.Fatalf("transfer = %+v", got)
	}
}

// 实时候选项的请求校验：云账号可以不传（给了栈时以栈的为准），传了须是 uuid；栈与归属项目传了须是 uuid。
func TestOptionsRequestValidation(t *testing.T) {
	bad := "nope"
	stackID := testStackA
	for _, tc := range []struct {
		name string
		req  *v1.ListProvisionVariableOptionsRequest
		ok   bool
	}{
		{"account only", &v1.ListProvisionVariableOptionsRequest{VersionId: testStackA, Variable: "vpc", AccountId: testStackB}, true},
		{"stack without account", &v1.ListProvisionVariableOptionsRequest{VersionId: testStackA, Variable: "vpc", StackId: &stackID}, true},
		{"account must be a uuid when given", &v1.ListProvisionVariableOptionsRequest{VersionId: testStackA, Variable: "vpc", AccountId: bad}, false},
		{"stack must be a uuid", &v1.ListProvisionVariableOptionsRequest{VersionId: testStackA, Variable: "vpc", StackId: &bad}, false},
		{"project must be a uuid", &v1.ListProvisionVariableOptionsRequest{VersionId: testStackA, Variable: "vpc", AccountId: testStackB, ProjectId: &bad}, false},
	} {
		if err := protovalidate.Validate(tc.req); (err == nil) != tc.ok {
			t.Fatalf("%s: validate = %v", tc.name, err)
		}
	}
}
