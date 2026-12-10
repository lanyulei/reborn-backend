package runner

import (
	"testing"

	cc "github.com/lanyulei/reborn/backend/kit/cicdcontract"
)

func TestImageRepository(t *testing.T) {
	t.Parallel()
	for in, want := range map[string]string{
		"alpine":                                  "docker.io/library/alpine",
		"alpine:3.20":                             "docker.io/library/alpine",
		"docker.io/library/alpine:3.20":           "docker.io/library/alpine",
		"index.docker.io/alpine":                  "docker.io/library/alpine",
		"aquasec/trivy:0.58.0":                    "docker.io/aquasec/trivy",
		"docker.io/aquasec/trivy@sha256:" + sha64: "docker.io/aquasec/trivy",
		"aquasec/trivy:0.58.0@sha256:" + sha64:    "docker.io/aquasec/trivy",
		"GHCR.io/sigstore/cosign/cosign:v2.4.1":   "ghcr.io/sigstore/cosign/cosign",
		"registry.example.com:5000/team/app:1.0":  "registry.example.com:5000/team/app",
		"localhost/app":                           "localhost/app",
		"registry.example.com/alpine:3.20":        "registry.example.com/alpine",
	} {
		if got := imageRepository(in); got != want {
			t.Errorf("imageRepository(%q) = %q, want %q", in, got, want)
		}
	}
}

const sha64 = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"

// 构建标签不能冒用节点要直接运行的工具镜像的名字；项目自己仓库里的镜像（哪怕叫同一个短名）不受影响。
func TestReservedImage(t *testing.T) {
	t.Parallel()
	j := &job{
		cfg:  &Config{DefaultImage: "registry.example.com/base/tools:1"},
		task: &cc.Task{Builtin: map[string]string{"trivy": "mirror.example.com/sec/trivy@sha256:" + sha64}},
	}
	for _, ref := range []string{
		"aquasec/trivy:0.58.0", "docker.io/aquasec/trivy:evil", "ghcr.io/sigstore/cosign/cosign:latest",
		"alpine:3.20", "library/alpine:latest", "busybox", "alpine/git:2.47.2",
		"registry.example.com/base/tools:2", "mirror.example.com/sec/trivy:x",
	} {
		if !j.reservedImage(ref) {
			t.Errorf("reservedImage(%q) = false, want true", ref)
		}
	}
	for _, ref := range []string{
		"registry.example.com/team/app:1.0", "registry.example.com/team/alpine:3.20", "team/app:latest",
		"registry.example.com/aquasec/trivy:0.58.0", "myapp",
	} {
		if j.reservedImage(ref) {
			t.Errorf("reservedImage(%q) = true, want false", ref)
		}
	}
}
