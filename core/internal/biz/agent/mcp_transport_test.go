package biz

import (
	"context"
	"testing"

	"github.com/lanyulei/reborn/backend/kit/netguard"
	"github.com/lanyulei/reborn/backend/kit/secretbox"
)

// newMcpUsecaseWithPolicy 同 newMcpUsecase，出站策略由调用方给（回环地址的用例要放开回环）。
func newMcpUsecaseWithPolicy(t *testing.T, policy netguard.Policy) (*McpUsecase, *memMcpRepo) {
	t.Helper()
	repo := newMemMcpRepo()
	box, err := secretbox.New("0123456789abcdef0123456789abcdef")
	if err != nil {
		t.Fatal(err)
	}
	uc, err := NewMcpUsecase(&McpDeps{Repo: repo, Sealer: box, Discoverer: &fakeDiscoverer{}, Roles: roleStub{}, Outbound: policy})
	if err != nil {
		t.Fatal(err)
	}
	return uc, repo
}

// 新建：带凭据（Bearer / 自定义头）的服务地址必须是 https；不带凭据的 http、带凭据的 https、回环地址的 http 照常。
func TestMcpUsecase_CreateRequiresHTTPSWithCredential(t *testing.T) {
	t.Parallel()
	uc, _ := newMcpUsecaseWithPolicy(t, netguard.Policy{})
	ctx := context.Background()
	rejected := []McpServerInput{
		{Name: "b1", Title: "t", URL: "http://mcp.example.com/x", AuthType: McpAuthBearer, Credential: "tok"},
		{Name: "b2", Title: "t", URL: "http://mcp.example.com/x", AuthType: McpAuthHeader, AuthHeader: "X-Api-Key", Credential: "tok"},
		{Name: "b3", Title: "t", URL: "http://localhost.example.com/x", AuthType: McpAuthBearer, Credential: "tok"},
	}
	for i, in := range rejected {
		if _, err := uc.Create(ctx, in); reasonOf(err) != "AGENT_MCP_SERVER_INVALID" {
			t.Fatalf("rejected case %d: error = %v, want AGENT_MCP_SERVER_INVALID", i, err)
		}
	}
	accepted := []McpServerInput{
		{Name: "a1", Title: "t", URL: "http://mcp.example.com/x"},
		{Name: "a2", Title: "t", URL: "https://mcp.example.com/x", AuthType: McpAuthBearer, Credential: "tok"},
		{Name: "a3", Title: "t", URL: "http://127.0.0.1:8080/mcp", AuthType: McpAuthBearer, Credential: "tok"},
		{Name: "a4", Title: "t", URL: "http://localhost:8080/mcp", AuthType: McpAuthHeader, AuthHeader: "X-Api-Key", Credential: "tok"},
		{Name: "a5", Title: "t", URL: "http://[::1]:8080/mcp", AuthType: McpAuthBearer, Credential: "tok"},
	}
	for i, in := range accepted {
		if _, err := uc.Create(ctx, in); err != nil {
			t.Fatalf("accepted case %d: %v", i, err)
		}
	}
}

// 修改：存量的「http + 凭据」配置能读、能改标题 / 说明 / 角色范围、能启停；一旦动了地址、认证方式或凭据就要求 https。
// 不带凭据的服务改成带凭据时同样要求 https；改回 https 后正常。
func TestMcpUsecase_UpdateLegacyPlaintextServer(t *testing.T) {
	t.Parallel()
	uc, repo := newMcpUsecaseWithPolicy(t, netguard.Policy{})
	ctx := context.Background()
	// 存量：校验上线之前登记的 http + bearer 配置（直接写进仓储）。
	const legacyID = "018f3e1a-0000-7000-8000-0000000000f1"
	sealed, err := uc.seal("old-token")
	if err != nil {
		t.Fatal(err)
	}
	repo.servers[legacyID] = &McpServer{ID: legacyID, Name: "legacy", Title: "旧配置", URL: "http://mcp.example.com/x", AuthType: McpAuthBearer, Secret: sealed, SyncStatus: McpSyncNever}

	if s, err := uc.Get(ctx, legacyID); err != nil || s.URL != "http://mcp.example.com/x" {
		t.Fatalf("legacy get = %+v, %v", s, err)
	}
	title, desc, roles := "新标题", "说明", []string{roleA}
	if s, err := uc.Update(ctx, legacyID, McpServerUpdate{Title: &title, Description: &desc, RoleIDs: &roles}); err != nil || s.Title != title {
		t.Fatalf("legacy metadata update = %+v, %v", s, err)
	}
	// 前端整表提交、地址与认证方式没变：照常。
	sameURL, sameAuth := "http://mcp.example.com/x", McpAuthBearer
	if _, err := uc.Update(ctx, legacyID, McpServerUpdate{Title: &title, URL: &sameURL, AuthType: &sameAuth}); err != nil {
		t.Fatalf("legacy unchanged full-form update: %v", err)
	}
	// 重新提交凭据、换到另一个 http 地址、换认证方式：都要求 https。
	cred := "new-token"
	if _, err := uc.Update(ctx, legacyID, McpServerUpdate{Credential: &cred}); reasonOf(err) != "AGENT_MCP_SERVER_INVALID" {
		t.Fatalf("re-entering a credential over http error = %v", err)
	}
	otherPath := "http://mcp.example.com/y"
	if _, err := uc.Update(ctx, legacyID, McpServerUpdate{URL: &otherPath}); reasonOf(err) != "AGENT_MCP_SERVER_INVALID" {
		t.Fatalf("changing url over http error = %v", err)
	}
	header, headerName := McpAuthHeader, "X-Api-Key"
	if _, err := uc.Update(ctx, legacyID, McpServerUpdate{AuthType: &header, AuthHeader: &headerName, Credential: &cred}); reasonOf(err) != "AGENT_MCP_SERVER_INVALID" {
		t.Fatalf("changing auth type over http error = %v", err)
	}
	// 改成 https 并重新提交凭据（换了来源须重新提交凭据是既有规则）：通过。
	secure := "https://mcp.example.com/x"
	if s, err := uc.Update(ctx, legacyID, McpServerUpdate{URL: &secure, Credential: &cred}); err != nil || s.URL != secure {
		t.Fatalf("switch to https = %+v, %v", s, err)
	}

	// 不带凭据的 http 服务：加上凭据时要求 https。
	plain, err := uc.Create(ctx, McpServerInput{Name: "plain", Title: "t", URL: "http://mcp.example.com/p"})
	if err != nil {
		t.Fatal(err)
	}
	bearer := McpAuthBearer
	if _, err := uc.Update(ctx, plain.ID, McpServerUpdate{AuthType: &bearer, Credential: &cred}); reasonOf(err) != "AGENT_MCP_SERVER_INVALID" {
		t.Fatalf("adding a credential to an http server error = %v", err)
	}
	// 清除存量配置的凭据（改成不认证）：允许。
	repo.servers[legacyID].URL = "http://mcp.example.com/x"
	none := McpAuthNone
	if s, err := uc.Update(ctx, legacyID, McpServerUpdate{AuthType: &none, ClearSecret: true}); err != nil || s.HasCredential() {
		t.Fatalf("clearing the credential of a legacy http server = %+v, %v", s, err)
	}
}
