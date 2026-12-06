package data

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	biz "github.com/lanyulei/reborn/backend/core/internal/biz/cicd"
	cc "github.com/lanyulei/reborn/backend/kit/cicdcontract"
	"github.com/lanyulei/reborn/backend/kit/netguard"
)

// TestWriteError 写文件错误的归类：只有「文件已被改过」才是可重试的冲突；保护分支 / 规则集 / 推送规则的拒绝是无权限。
func TestWriteError(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name    string
		status  int
		body    string
		bare409 bool
		want    error
	}{
		{"gitlab stale", 400, `{"message":"You are attempting to update a file that has changed since you started editing it."}`, false, biz.ErrSCMConflict},
		{"gitlab protected", 400, `{"message":"You are not allowed to push into this branch"}`, false, biz.ErrSCMForbidden},
		{"gitlab push rule", 400, `{"message":"Commit message does not follow the pattern (push rule)"}`, false, biz.ErrSCMForbidden},
		{"github stale", 409, `{"message":"deploy/k.yaml does not match 3d21ec5"}`, false, biz.ErrSCMConflict},
		{"github moved", 409, `{"message":"is at 0d1a26e but expected 3d21ec5"}`, false, biz.ErrSCMConflict},
		{"github protected", 409, `{"message":"Could not update file: Changes must be made through a pull request."}`, false, biz.ErrSCMForbidden},
		{"github ruleset", 409, `{"message":"Repository rule violations found\n\nCannot update this protected ref."}`, false, biz.ErrSCMForbidden},
		{"github sha missing", 422, `{"message":"Invalid request.\n\n\"sha\" wasn't supplied."}`, false, biz.ErrSCMUnreachable},
		{"github other 409", 409, `{"message":"Git Repository is empty."}`, false, biz.ErrSCMUnreachable},
		{"gitea stale", 422, `{"message":"sha does not match [given: a, expected: b]"}`, false, biz.ErrSCMConflict},
		{"gitea protected", 403, `{"message":"branch main is protected from changing file k.yaml"}`, false, biz.ErrSCMForbidden},
		{"gitee conflict", 409, `{"message":"conflict"}`, true, biz.ErrSCMConflict},
		{"gitee protected", 409, `{"message":"protected branch"}`, true, biz.ErrSCMForbidden},
		{"missing", 404, `{}`, false, biz.ErrFileNotFound},
	}
	for _, c := range cases {
		if got := writeError(&httpError{Status: c.status, Body: c.body}, "", c.bare409); !errors.Is(got, c.want) {
			t.Errorf("%s: got %v, want %v", c.name, got, c.want)
		}
	}
}

// TestSCMCommitFile 四个平台「读版本标记 → 带标记更新」的请求形状、提交号的取法与错误归类。
func TestSCMCommitFile(t *testing.T) {
	t.Parallel()
	const token = "s3cr3t-token"
	content := base64.StdEncoding.EncodeToString([]byte("a: 1\n"))
	cases := []struct {
		name string
		kind int32
		// getPath / putMethod / putPath 期望的读、写请求；revField 版本标记在读取应答与写请求里的字段名。
		getPath, putMethod, putPath string
		getBody, putReply           string
		// rev 从写请求体里取出版本标记；conflict 平台表达「文件已被改过」的应答。
		rev            func(body map[string]any) any
		conflictStatus int
		conflictBody   string
	}{
		{
			name: "gitlab", kind: cc.SCMGitLab,
			getPath: "/api/v4/projects/g%2Fcfg/repository/files/deploy%2Fk.yaml", putMethod: http.MethodPost, putPath: "/api/v4/projects/g%2Fcfg/repository/commits",
			getBody: `{"encoding":"base64","content":"` + content + `","size":5,"last_commit_id":"rev1"}`, putReply: `{"id":"c0ffee"}`,
			rev:            func(b map[string]any) any { return b["actions"].([]any)[0].(map[string]any)["last_commit_id"] },
			conflictStatus: http.StatusBadRequest, conflictBody: `{"message":"You are attempting to update a file that has changed since you started editing it."}`,
		},
		{
			name: "github", kind: cc.SCMGitHub,
			getPath: "/api/v3/repos/g/cfg/contents/deploy/k.yaml", putMethod: http.MethodPut, putPath: "/api/v3/repos/g/cfg/contents/deploy/k.yaml",
			getBody: `{"type":"file","encoding":"base64","content":"` + content + `","size":5,"sha":"rev1"}`, putReply: `{"commit":{"sha":"c0ffee"}}`,
			rev:            func(b map[string]any) any { return b["sha"] },
			conflictStatus: http.StatusConflict, conflictBody: `{"message":"deploy/k.yaml does not match rev0"}`,
		},
		{
			name: "gitea", kind: cc.SCMGitea,
			getPath: "/api/v1/repos/g/cfg/contents/deploy/k.yaml", putMethod: http.MethodPut, putPath: "/api/v1/repos/g/cfg/contents/deploy/k.yaml",
			getBody: `{"type":"file","encoding":"base64","content":"` + content + `","size":5,"sha":"rev1"}`, putReply: `{"commit":{"sha":"c0ffee"}}`,
			rev:            func(b map[string]any) any { return b["sha"] },
			conflictStatus: http.StatusUnprocessableEntity, conflictBody: `{"message":"sha does not match [given: rev0, expected: rev1]"}`,
		},
		{
			name: "gitee", kind: cc.SCMGitee,
			getPath: "/api/v5/repos/g/cfg/contents/deploy/k.yaml", putMethod: http.MethodPut, putPath: "/api/v5/repos/g/cfg/contents/deploy/k.yaml",
			getBody: `{"type":"file","encoding":"base64","content":"` + content + `","size":5,"sha":"rev1"}`, putReply: `{"commit":{"sha":"c0ffee"}}`,
			rev:            func(b map[string]any) any { return b["sha"] },
			conflictStatus: http.StatusConflict, conflictBody: `{"message":"conflict"}`,
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			var put map[string]any
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				// 认证：Gitee 走 access_token 参数，其余走 Authorization 头。
				if got := r.Header.Get("Authorization"); (c.kind == cc.SCMGitee) != (got == "") || (got != "" && got != "Bearer "+token) {
					t.Errorf("Authorization = %q", got)
				}
				if c.kind == cc.SCMGitee && r.URL.Query().Get("access_token") != token {
					t.Errorf("gitee request without access_token")
				}
				switch {
				case r.Method == http.MethodGet && r.URL.EscapedPath() == c.getPath && r.URL.Query().Get("ref") == "main":
					_, _ = io.WriteString(w, c.getBody)
				case r.Method == c.putMethod && r.URL.EscapedPath() == c.putPath:
					raw, _ := io.ReadAll(r.Body)
					put = map[string]any{}
					_ = json.Unmarshal(raw, &put)
					switch c.rev(put) {
					case "rev1":
						_, _ = io.WriteString(w, c.putReply)
					case "denied":
						// 平台把令牌回显在应答体里时不能带进错误说明。
						http.Error(w, `{"message":"token `+token+` has no write access"}`, http.StatusForbidden)
					default:
						http.Error(w, c.conflictBody, c.conflictStatus)
					}
				default:
					http.NotFound(w, r)
				}
			}))
			defer srv.Close()
			client, err := NewSCMFactory(netguard.Policy{}).Client(&biz.ScmSource{Kind: c.kind, BaseURL: srv.URL}, token)
			if err != nil {
				t.Fatal(err)
			}
			ctx := context.Background()
			got, rev, err := client.GetFileRev(ctx, "g/cfg", "main", "deploy/k.yaml")
			if err != nil || string(got) != "a: 1\n" || rev != "rev1" {
				t.Fatalf("GetFileRev = %q, %q, %v", got, rev, err)
			}
			sha, err := client.CommitFile(ctx, "g/cfg", "main", "deploy/k.yaml", []byte("a: 2\n"), "msg", rev)
			if err != nil || sha != "c0ffee" {
				t.Fatalf("CommitFile = %q, %v", sha, err)
			}
			// 写请求体：分支、说明、base64 内容（GitLab 在 actions 里）。
			flat, _ := json.Marshal(put)
			for _, want := range []string{`"main"`, `"msg"`, base64.StdEncoding.EncodeToString([]byte("a: 2\n"))} {
				if !strings.Contains(string(flat), want) {
					t.Errorf("commit request misses %s: %s", want, flat)
				}
			}
			if _, err := client.CommitFile(ctx, "g/cfg", "main", "deploy/k.yaml", []byte("a: 3\n"), "msg", "rev0"); !errors.Is(err, biz.ErrSCMConflict) {
				t.Errorf("stale rev: err = %v, want ErrSCMConflict", err)
			}
			_, err = client.CommitFile(ctx, "g/cfg", "main", "deploy/k.yaml", []byte("a: 3\n"), "msg", "denied")
			if !errors.Is(err, biz.ErrSCMForbidden) || strings.Contains(err.Error(), token) {
				t.Errorf("forbidden: err = %v, want ErrSCMForbidden without the token", err)
			}
			if _, _, err := client.GetFileRev(ctx, "g/cfg", "main", "missing.yaml"); !errors.Is(err, biz.ErrFileNotFound) {
				t.Errorf("missing file: err = %v, want ErrFileNotFound", err)
			}
		})
	}
}
