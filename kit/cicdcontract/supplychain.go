package cicdcontract

import (
	"fmt"
	"net/url"
	"sort"
	"strings"
	"time"
)

// ---------------------------------------------------------------------------
// 供应链内置步骤（builtin/sbom、builtin/sign）的契约：参数、输出键与来源证明（SLSA Provenance v1）的唯一构造。
// 节点（生成并作为 attestation 附到镜像上）与 core（按登记的事实重新生成供下载）共用同一个 BuildProvenance。
// ---------------------------------------------------------------------------

// BuiltinImageCosign 引擎配置 engine.builtin_images 里签名工具镜像的键（sign 步骤用；sbom 步骤复用 trivy 的镜像）。
const BuiltinImageCosign = "cosign"

// SBOMFormatCycloneDX sbom 步骤目前唯一支持的格式。
const SBOMFormatCycloneDX = "cyclonedx-json"

// DefaultSBOMArtifact sbom 步骤缺省的制品名；SBOMFileName 制品归档里 SBOM 文件的名字。
const (
	DefaultSBOMArtifact = "sbom"
	SBOMFileName        = "sbom.cdx.json"
)

// 供应链内置步骤的输出键。这些键只有内置步骤能写：用户步骤经 $REBORN_OUTPUT 写同名键会被节点丢弃
// （否则一行 echo 就能伪造「已签名」骗过发布策略）。
const (
	OutputSBOMArtifact   = "SBOM_ARTIFACT"   // 制品名
	OutputSBOMSha256     = "SBOM_SHA256"     // SBOM 文件（不是归档）的 sha256 十六进制
	OutputSBOMComponents = "SBOM_COMPONENTS" // 组件数
	OutputSBOMFormat     = "SBOM_FORMAT"
	// OutputSBOMImageDigest SBOM 描述的镜像摘要（sha256:…）；按标签扫描、不知道摘要时不输出（这样的 SBOM 不会记到版本上）。
	OutputSBOMImageDigest = "SBOM_IMAGE_DIGEST"
	OutputSBOMAttested    = "SBOM_ATTESTED" // true / false：SBOM 已作为 attestation 附到镜像上

	OutputSignedDigest       = "SIGNED_DIGEST" // 被签名的镜像摘要（sha256:…）
	OutputSignKeyFingerprint = "SIGN_KEY_FINGERPRINT"
	OutputSignCredential     = "SIGN_CREDENTIAL" //nolint:gosec // 输出键名（值是凭据的名字），不是凭据
	OutputSignProvenance     = "SIGN_PROVENANCE" // true / false：来源证明已作为 attestation 附到镜像上
	OutputSignedAt           = "SIGNED_AT"       // RFC3339 UTC
)

var reservedOutputs = map[string]struct{}{
	OutputSBOMArtifact: {}, OutputSBOMSha256: {}, OutputSBOMComponents: {}, OutputSBOMFormat: {}, OutputSBOMImageDigest: {}, OutputSBOMAttested: {},
	OutputSignedDigest: {}, OutputSignKeyFingerprint: {}, OutputSignCredential: {}, OutputSignProvenance: {}, OutputSignedAt: {},
}

// ReservedOutput 报告输出键是否保留给内置步骤（用户步骤不能写）。
func ReservedOutput(key string) bool {
	_, ok := reservedOutputs[key]
	return ok
}

// supplyChainParams 两个步骤各自接受的 with 参数。
var supplyChainParams = map[string][]string{
	BuiltinSBOM: {"image", "artifact", "format"},
	BuiltinSign: {"image", "key", "key_password", "attest_sbom", "attest_provenance", "tlog"},
}

// SupplyChainStep 报告内置步骤名是否属于供应链步骤（sbom / sign）。
func SupplyChainStep(name string) bool {
	_, ok := supplyChainParams[name]
	return ok
}

// ValidateSupplyChainStep 校验 sbom / sign 步骤的 with 参数（YAML 校验与节点执行前共用）：未知参数、必填项、
// 取值形状。含 ${VAR} 的取值到运行时才展开，这里只在不含变量引用时校验形状。错误信息面向用户。
func ValidateSupplyChainStep(name string, with map[string]string) error {
	allowed, ok := supplyChainParams[name]
	if !ok {
		return nil
	}
	for _, k := range sortedMapKeys(with) {
		known := false
		for _, a := range allowed {
			known = known || a == k
		}
		if !known {
			return fmt.Errorf("builtin/%s: unknown parameter %q (allowed: %s)", name, k, strings.Join(allowed, ", "))
		}
	}
	literal := func(k string) (string, bool) {
		v := strings.TrimSpace(with[k])
		return v, v != "" && !strings.Contains(v, "${")
	}
	if v, ok := literal("image"); ok && !ValidImage(v) {
		return fmt.Errorf("builtin/%s: image %q is invalid", name, v)
	}
	switch name {
	case BuiltinSBOM:
		if v, ok := literal("artifact"); ok && !ValidArtifactName(v) {
			return fmt.Errorf("builtin/sbom: artifact %q is not a valid artifact name", v)
		}
		if v, ok := literal("format"); ok && v != SBOMFormatCycloneDX {
			return fmt.Errorf("builtin/sbom: format must be %s", SBOMFormatCycloneDX)
		}
	case BuiltinSign:
		if strings.TrimSpace(with["key"]) == "" {
			return fmt.Errorf("builtin/sign: key is required (the name of a secret credential holding the cosign private key)")
		}
		for _, k := range []string{"key", "key_password"} {
			if v, ok := literal(k); ok && !ValidEnvName(v) {
				return fmt.Errorf("builtin/sign: %s must be a credential name, got %q", k, v)
			}
		}
		for _, k := range []string{"attest_sbom", "attest_provenance", "tlog"} {
			if v, ok := literal(k); ok && v != "true" && v != "false" {
				return fmt.Errorf("builtin/sign: %s must be true or false", k)
			}
		}
	}
	return nil
}

func sortedMapKeys(m map[string]string) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}

// ImageRepository 去掉镜像引用里的标签与摘要，只留仓库部分（registry/path）。
func ImageRepository(ref string) string {
	if i := strings.Index(ref, "@"); i >= 0 {
		ref = ref[:i]
	}
	if i := strings.LastIndex(ref, ":"); i > strings.LastIndex(ref, "/") {
		ref = ref[:i]
	}
	return ref
}

// ImageDigestRef 按摘要引用镜像（repo@sha256:…）：签名、验签、SBOM 都针对它，不受标签漂移影响。
// image 可带标签（被去掉）；image 或 digest 不合法返回空。
func ImageDigestRef(image, digest string) string {
	repo := ImageRepository(image)
	if repo == "" || !ValidImage(repo) || !ValidDigest(digest) {
		return ""
	}
	return repo + "@" + digest
}

// SplitDigestRef 拆开 repo[:tag]@sha256:… 形式的引用；不带合法摘要返回 ok = false。
func SplitDigestRef(ref string) (repo, digest string, ok bool) {
	i := strings.Index(ref, "@")
	if i < 0 || !ValidImage(ref) || !ValidDigest(ref[i+1:]) {
		return "", "", false
	}
	return ImageRepository(ref), ref[i+1:], true
}

// ---------------------------------------------------------------------------
// 来源证明：in-toto Statement v1 + SLSA Provenance v1
// ---------------------------------------------------------------------------

// ProvenanceFacts 生成来源证明所需的事实。只有「构建了什么、从哪份源码、由谁在何时构建」，不含任何变量与凭据。
type ProvenanceFacts struct {
	// Image 镜像仓库（可带标签，生成时去掉）；Digest 镜像摘要（sha256:…）。
	Image  string
	Digest string
	// RepoURL 源码仓库地址（其中的用户信息会被去掉）；Ref 分支 / 标签；Commit 提交号。
	RepoURL string
	Ref     string
	Commit  string
	// Pipeline / Job 流水线名与构建作业名。
	Pipeline string
	Job      string
	// BuilderBase 构建平台的标识前缀（节点侧为引擎地址；空 = reborn-cicd）；RunnerID 执行节点 ID。
	BuilderBase string
	RunnerID    string
	// InvocationID 运行 ID。
	InvocationID string
	StartedOn    time.Time
	FinishedOn   time.Time
}

// ProvenanceStatement in-toto Statement v1（predicate 为 SLSA Provenance v1）。
type ProvenanceStatement struct {
	Type          string              `json:"_type"`
	Subject       []ProvenanceSubject `json:"subject"`
	PredicateType string              `json:"predicateType"`
	Predicate     ProvenancePredicate `json:"predicate"`
}

// ProvenanceSubject 被证明的制品：镜像仓库 + 摘要。
type ProvenanceSubject struct {
	Name   string            `json:"name"`
	Digest map[string]string `json:"digest"`
}

// ProvenancePredicate SLSA Provenance v1 的 predicate。
type ProvenancePredicate struct {
	BuildDefinition ProvenanceBuildDefinition `json:"buildDefinition"`
	RunDetails      ProvenanceRunDetails      `json:"runDetails"`
}

// ProvenanceBuildDefinition 构建的输入：外部参数（仓库、引用、流水线、作业）与解析到的依赖（源码提交）。
type ProvenanceBuildDefinition struct {
	BuildType            string               `json:"buildType"`
	ExternalParameters   map[string]string    `json:"externalParameters"`
	ResolvedDependencies []ProvenanceResource `json:"resolvedDependencies,omitempty"`
}

// ProvenanceResource 一项依赖（这里只有源码）。
type ProvenanceResource struct {
	URI    string            `json:"uri"`
	Digest map[string]string `json:"digest,omitempty"`
}

// ProvenanceRunDetails 构建的执行：构建者与本次调用。
type ProvenanceRunDetails struct {
	Builder  ProvenanceBuilder  `json:"builder"`
	Metadata ProvenanceMetadata `json:"metadata"`
}

// ProvenanceBuilder 构建者标识。
type ProvenanceBuilder struct {
	ID string `json:"id"`
}

// ProvenanceMetadata 本次调用。
type ProvenanceMetadata struct {
	InvocationID string     `json:"invocationId,omitempty"`
	StartedOn    *time.Time `json:"startedOn,omitempty"`
	FinishedOn   *time.Time `json:"finishedOn,omitempty"`
}

// BuildProvenance 由事实构造来源证明（纯函数）。
func BuildProvenance(f ProvenanceFacts) *ProvenanceStatement {
	repoURL := stripUserinfo(f.RepoURL)
	params := map[string]string{}
	for k, v := range map[string]string{"repository": repoURL, "ref": f.Ref, "pipeline": f.Pipeline, "job": f.Job} {
		if v != "" {
			params[k] = v
		}
	}
	def := ProvenanceBuildDefinition{BuildType: ProvenanceBuildType, ExternalParameters: params}
	if repoURL != "" {
		dep := ProvenanceResource{URI: "git+" + repoURL}
		if f.Ref != "" {
			dep.URI += "@" + f.Ref
		}
		if f.Commit != "" {
			dep.Digest = map[string]string{"gitCommit": f.Commit}
		}
		def.ResolvedDependencies = []ProvenanceResource{dep}
	}
	meta := ProvenanceMetadata{InvocationID: f.InvocationID}
	if !f.StartedOn.IsZero() {
		t := f.StartedOn.UTC().Truncate(time.Second)
		meta.StartedOn = &t
	}
	if !f.FinishedOn.IsZero() {
		t := f.FinishedOn.UTC().Truncate(time.Second)
		meta.FinishedOn = &t
	}
	builder := strings.TrimRight(f.BuilderBase, "/")
	if builder == "" {
		builder = "reborn-cicd"
	}
	if f.RunnerID != "" {
		builder += "/runner/" + f.RunnerID
	}
	return &ProvenanceStatement{
		Type:          ProvenanceStatementType,
		Subject:       []ProvenanceSubject{{Name: ImageRepository(f.Image), Digest: map[string]string{"sha256": strings.TrimPrefix(f.Digest, "sha256:")}}},
		PredicateType: ProvenancePredicateType,
		Predicate: ProvenancePredicate{
			BuildDefinition: def,
			RunDetails:      ProvenanceRunDetails{Builder: ProvenanceBuilder{ID: builder}, Metadata: meta},
		},
	}
}

// stripUserinfo 去掉地址里的用户信息（https://user:token@host/… → https://host/…）；解析不了的原样返回。
func stripUserinfo(raw string) string {
	u, err := url.Parse(raw)
	if err != nil || u.User == nil {
		return raw
	}
	u.User = nil
	return u.String()
}
