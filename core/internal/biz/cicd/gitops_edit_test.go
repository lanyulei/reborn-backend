package biz

import (
	"strings"
	"testing"

	cc "github.com/lanyulei/reborn/backend/kit/cicdcontract"
)

func TestEditGitOpsFile(t *testing.T) {
	t.Parallel()
	const (
		digest = "sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
		image  = "registry.example.com/team/app:1.10@" + digest
		tagged = "registry.example.com/team/app:1.10"
	)
	cases := []struct {
		name  string
		g     GitOpsDeploy
		image string
		src   string
		// want 期望的完整结果；空 = 期望无变化。wantErr 非空 = 期望报错且说明含该片段。
		want    string
		wantErr string
	}{
		{
			name: "kustomize: newTag 行改成 digest，注释与其它项原样", g: GitOpsDeploy{Kind: cc.GitOpsKustomize}, image: image,
			src:  "# 生产环境\nresources:\n- ../base\n\nimages:\n- name: other\n  newTag: v1 # 别动\n- name: registry.example.com/team/app\n  newTag: \"1.9\" # 由平台维护\n",
			want: "# 生产环境\nresources:\n- ../base\n\nimages:\n- name: other\n  newTag: v1 # 别动\n- name: registry.example.com/team/app\n  digest: \"" + digest + "\" # 由平台维护\n",
		},
		{
			name: "kustomize: pin=tag，按 image_name 匹配并补 newName；会被当成数字的标签加引号", g: GitOpsDeploy{Kind: cc.GitOpsKustomize, ImageName: "app", Pin: GitOpsPinTag}, image: image,
			src:  "images:\n  - name: app\n    newTag: old\n",
			want: "images:\n  - name: app\n    newTag: \"1.10\"\n    newName: registry.example.com/team/app\n",
		},
		{
			name: "kustomize: 没有匹配项时追加一项", g: GitOpsDeploy{Kind: cc.GitOpsKustomize}, image: image,
			src:  "images:\n- name: other\n  newTag: v1\nnamePrefix: prod-\n",
			want: "images:\n- name: other\n  newTag: v1\n- name: registry.example.com/team/app\n  digest: " + digest + "\nnamePrefix: prod-\n",
		},
		{
			name: "kustomize: 没有 images 时接到文件末尾（多行标量不影响）", g: GitOpsDeploy{Kind: cc.GitOpsKustomize}, image: image,
			src:  "resources:\n- ../base\npatches:\n- patch: |-\n    - op: add\n      path: /x\n",
			want: "resources:\n- ../base\npatches:\n- patch: |-\n    - op: add\n      path: /x\nimages:\n- name: registry.example.com/team/app\n  digest: " + digest + "\n",
		},
		{
			name: "kustomize: 同时有 newTag 与 digest 时去掉 newTag（整份重新编码，注释仍在）", g: GitOpsDeploy{Kind: cc.GitOpsKustomize}, image: image,
			src:  "images:\n  - name: registry.example.com/team/app # 应用\n    newTag: old\n    digest: sha256:old\n",
			want: "images:\n  - name: registry.example.com/team/app # 应用\n    digest: " + digest + "\n",
		},
		{
			name: "kustomize: 已是目标内容", g: GitOpsDeploy{Kind: cc.GitOpsKustomize}, image: image,
			src: "images:\n- name: registry.example.com/team/app\n  digest: " + digest + "\n",
		},
		{
			name: "yaml_path: 序列下标 + 多文档的第二个文档", g: GitOpsDeploy{Kind: cc.GitOpsYAMLPath, Key: "spec.template.spec.containers.1.image", Doc: 1}, image: image,
			src:  "---\nkind: Service\n---\nkind: Deployment\nspec:\n  template:\n    spec:\n      containers:\n        - name: sidecar\n          image: envoy:1\n        - name: app\n          image: 'old:1' # 主容器\n",
			want: "---\nkind: Service\n---\nkind: Deployment\nspec:\n  template:\n    spec:\n      containers:\n        - name: sidecar\n          image: envoy:1\n        - name: app\n          image: '" + image + "' # 主容器\n",
		},
		{
			name: "yaml_path: 只写标签；流式写法也只动那个值", g: GitOpsDeploy{Kind: cc.GitOpsYAMLPath, Key: "app.version", ValueFormat: GitOpsValueTag}, image: image,
			src:  "app: {name: demo, version: 1.9}\n",
			want: "app: {name: demo, version: \"1.10\"}\n",
		},
		{
			name: "yaml_path: 路径不存在不新建", g: GitOpsDeploy{Kind: cc.GitOpsYAMLPath, Key: "spec.image"}, image: image,
			src: "spec:\n  replicas: 1\n", wantErr: `"spec.image" does not exist`,
		},
		{
			name: "yaml_path: 下标越界", g: GitOpsDeploy{Kind: cc.GitOpsYAMLPath, Key: "items.2"}, image: image,
			src: "items: [a, b]\n", wantErr: "not a valid index",
		},
		{
			name: "yaml_path: 要摘要但版本没有摘要", g: GitOpsDeploy{Kind: cc.GitOpsYAMLPath, Key: "image", ValueFormat: GitOpsValueDigest}, image: tagged,
			src: "image: x\n", wantErr: "no image digest",
		},
		{
			name: "helm_value: 写 repository / tag，已有 digest 与 registry 键时一并写；空值补在冒号后", g: GitOpsDeploy{Kind: cc.GitOpsHelmValue, ImageKey: "image"}, image: image,
			src:  "replicaCount: 2\nimage:\n    registry: docker.io\n    repository: team/old # 仓库\n    tag:\n    digest: \"\"\n",
			want: "replicaCount: 2\nimage:\n    registry: registry.example.com\n    repository: team/app # 仓库\n    tag: \"1.10\"\n    digest: \"" + digest + "\"\n",
		},
		{
			name: "helm_value: 缺的键补在映射末尾", g: GitOpsDeploy{Kind: cc.GitOpsHelmValue, ImageKey: "app.image"}, image: tagged,
			src:  "app:\n  image:\n    pullPolicy: Always\n  port: 80\n",
			want: "app:\n  image:\n    pullPolicy: Always\n    repository: registry.example.com/team/app\n    tag: \"1.10\"\n  port: 80\n",
		},
		{
			name: "helm_value: tag_key 的中间映射不存在时新建（整份重新编码）", g: GitOpsDeploy{Kind: cc.GitOpsHelmValue, TagKey: "global.image.tag"}, image: tagged,
			src:  "# values\nreplicas: 1\n",
			want: "# values\nreplicas: 1\nglobal:\n  image:\n    tag: \"1.10\"\n",
		},
		{
			name: "helm_value: image_key 指到的不是映射", g: GitOpsDeploy{Kind: cc.GitOpsHelmValue, ImageKey: "image"}, image: image,
			src: "image: nginx\n", wantErr: "is not a mapping",
		},
		{
			name: "镜像引用含不安全字符时拒绝", g: GitOpsDeploy{Kind: cc.GitOpsYAMLPath, Key: "image"}, image: "app:1\nevil: true",
			src: "image: x\n", wantErr: "cannot be written safely",
		},
		{
			name: "不是合法 YAML", g: GitOpsDeploy{Kind: cc.GitOpsKustomize}, image: image,
			src: "images: [\n", wantErr: "not valid YAML",
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			out, changed, err := editGitOpsFile([]byte(c.src), &c.g, c.image)
			switch {
			case c.wantErr != "":
				if err == nil || !errorsIs(err, ErrGitOpsInvalid) || !strings.Contains(Message(err), c.wantErr) {
					t.Fatalf("err = %v, want ErrGitOpsInvalid containing %q", err, c.wantErr)
				}
			case err != nil:
				t.Fatalf("unexpected error: %v", err)
			case c.want == "":
				if changed || string(out) != c.src {
					t.Fatalf("want no change, got changed=%v:\n%s", changed, out)
				}
			case !changed || string(out) != c.want:
				t.Fatalf("changed=%v, got:\n%s\nwant:\n%s", changed, out, c.want)
			default:
				// 再编辑一次必须是无变化：重投 / 重试靠它幂等。
				if again, changed, err := editGitOpsFile(out, &c.g, c.image); err != nil || changed || string(again) != string(out) {
					t.Fatalf("second edit is not a no-op: changed=%v err=%v", changed, err)
				}
			}
		})
	}
	if _, _, err := editGitOpsFile(make([]byte, GitOpsMaxFileBytes+1), &GitOpsDeploy{Kind: cc.GitOpsKustomize}, image); !errorsIs(err, ErrGitOpsInvalid) {
		t.Fatalf("oversized file: err = %v, want ErrGitOpsInvalid", err)
	}
}
