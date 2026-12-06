package biz

import (
	"context"
	"fmt"
	"strconv"
	"strings"
	"time"

	cc "github.com/lanyulei/reborn/backend/kit/cicdcontract"
)

// ---------------------------------------------------------------------------
// 供应链（SBOM / 签名）：功能开关、版本 attestation 的汇总与合并、两种发布策略（须已签名 / 须带 SBOM）。
// 核心只存不验：验签在节点侧的 sign 步骤完成（它输出的 SIGN* / SBOM_* 键保留给内置步骤，脚本写不了）；
// 这里把「签的是不是这个版本的摘要」这层关系守住——摘要对不上的签名与 SBOM 一律不记。
// ---------------------------------------------------------------------------

// requireSupplyChain 功能开关：供应链关闭时拒绝含 builtin/sbom、builtin/sign 步骤的规格（保存流水线与建运行时判；
// 编译 / 校验是纯函数，不看开关）。
func requireSupplyChain(ctx context.Context, settings SettingRepo, spec *cc.Spec) error {
	if settings == nil || spec == nil {
		return nil
	}
	for i := range spec.Jobs {
		for _, st := range spec.Jobs[i].Steps {
			scope, name, _, ok := cc.ParseUses(st.Uses)
			if !ok || scope != "builtin" || !cc.SupplyChainStep(name) {
				continue
			}
			s, err := settings.Get(ctx)
			if err != nil {
				return err
			}
			if !s.FeatureEnabled(cc.FeatureSupplyChain) {
				return detail(ErrFeatureDisabled, "job %q uses builtin/%s, but supply chain (SBOM / signing) is disabled by the platform", spec.Jobs[i].Name, name)
			}
			return nil
		}
	}
	return nil
}

// validHex64 报告 s 是否为 64 位小写十六进制（sha256）。
func validHex64(s string) bool { return cc.ValidDigest("sha256:" + s) }

// collectAttestation 从运行里全部成功作业的输出汇总某镜像摘要的供应链信息（纯函数）。SBOM 与签名都必须针对
// 同一个摘要才算数；形状不对的输出忽略。多个作业都有时取靠后的。
func collectAttestation(jobs []*Job, digest string) cc.Attestation {
	var out cc.Attestation
	if !cc.ValidDigest(digest) {
		return out
	}
	for _, j := range jobs {
		if j.Status != cc.JobSucceeded || j.Kind != cc.JobKindRunner {
			continue
		}
		o := j.Outputs
		if o[cc.OutputSBOMImageDigest] == digest && validHex64(o[cc.OutputSBOMSha256]) && cc.ValidArtifactName(o[cc.OutputSBOMArtifact]) {
			n, _ := strconv.ParseInt(o[cc.OutputSBOMComponents], 10, 32)
			out.SBOM = &cc.SBOMInfo{
				Format: firstNonEmpty(o[cc.OutputSBOMFormat], cc.SBOMFormatCycloneDX), Artifact: o[cc.OutputSBOMArtifact], Sha256: o[cc.OutputSBOMSha256],
				Components: int32(max(n, 0)), // ParseInt 已限定 32 位
				// sign 只会附同一作业里、同一摘要的那份 SBOM。
				Attested: o[cc.OutputSignedDigest] == digest && o[cc.OutputSBOMAttested] == "true",
			}
		}
		if o[cc.OutputSignedDigest] == digest && validHex64(o[cc.OutputSignKeyFingerprint]) {
			sig := &cc.SignatureInfo{
				Digest: digest, KeyFingerprint: o[cc.OutputSignKeyFingerprint], Credential: truncateRunes(o[cc.OutputSignCredential], 128),
				Provenance: o[cc.OutputSignProvenance] == "true",
			}
			if t, err := time.Parse(time.RFC3339, o[cc.OutputSignedAt]); err == nil {
				sig.SignedAt = t.UTC().Format(time.RFC3339)
			}
			out.Signature = sig
		}
	}
	return out
}

// mergeAttestation 把新汇总到的信息并进已有的（单调：新的没有的部分保留旧的，绝不因为重跑没带签名步骤而丢掉已有签名）。
// 返回合并结果与是否有变化。
func mergeAttestation(cur, add cc.Attestation) (cc.Attestation, bool) {
	out, changed := cur, false
	if add.SBOM != nil {
		s := *add.SBOM
		if cur.SBOM != nil && cur.SBOM.Sha256 == s.Sha256 && cur.SBOM.Attested {
			s.Attested = true // 同一份 SBOM 已附到镜像上：重新生成不会让它「没附过」
		}
		if cur.SBOM == nil || *cur.SBOM != s {
			out.SBOM, changed = &s, true
		}
	}
	if add.Signature != nil && (cur.Signature == nil || *cur.Signature != *add.Signature) {
		s := *add.Signature
		out.Signature, changed = &s, true
	}
	return out, changed
}

// attestVersionTx 把运行里的供应链输出记到版本上（镜像版本才有）。版本先登记（部署作业）、签名作业后结束的情况，
// 由运行结束时的再次调用补上。
func (uc *RunUsecase) attestVersionTx(ctx context.Context, tx Tx, v *Version, jobs []*Job) error {
	if v == nil || v.Kind != cc.VersionImage {
		return nil
	}
	add := collectAttestation(jobs, v.Digest)
	if add.SBOM == nil && add.Signature == nil {
		return nil
	}
	merged, err := uc.d.Versions.UpdateAttestationTx(ctx, tx, v.ID, func(cur cc.Attestation) (cc.Attestation, bool) {
		return mergeAttestation(cur, add)
	})
	if err != nil {
		return err
	}
	v.Attestation = merged
	return nil
}

// Signed 版本是否已签名（签名的摘要与版本摘要一致）。
func (v *Version) Signed() bool {
	return v != nil && v.Attestation.Signature != nil && v.Digest != "" && v.Attestation.Signature.Digest == v.Digest
}

// ---------------------------------------------------------------------------
// 策略：require_signature / require_sbom（发布阶段，与 source_restriction 同一处判定）
// ---------------------------------------------------------------------------

// supplyChainRule 两种供应链规则的共同形状：作用的环境类别 + 对版本的判定。
type supplyChainRule interface {
	// classes 作用的环境类别；空 = 全部类别。
	classes() []string
	// violation 版本不满足时的说明；空 = 通过。
	violation(v *Version) string
}

// maxKeyFingerprints require_signature 的密钥白名单条数上限。
const maxKeyFingerprints = 20

// policySignatureParams require_signature：发布到这些环境类别的版本须已签名；可限定签名密钥。
type policySignatureParams struct {
	EnvClasses []string `json:"env_classes,omitempty"`
	// KeyFingerprints 允许的公钥指纹（sha256 十六进制）；空 = 任何密钥的签名都算。
	KeyFingerprints []string `json:"key_fingerprints,omitempty"`
}

// policySBOMParams require_sbom：发布到这些环境类别的版本须带 SBOM。
type policySBOMParams struct {
	EnvClasses []string `json:"env_classes,omitempty"`
}

func (p *policySignatureParams) classes() []string { return p.EnvClasses }

func (p *policySignatureParams) violation(v *Version) string {
	if !v.Signed() {
		return fmt.Sprintf("版本 %s 的镜像未签名（流水线需在推送镜像后执行 builtin/sign）", v.Name)
	}
	if fp := v.Attestation.Signature.KeyFingerprint; len(p.KeyFingerprints) > 0 && !containsStr(p.KeyFingerprints, fp) {
		return fmt.Sprintf("版本 %s 的签名密钥（指纹 %s）不在允许的密钥内", v.Name, truncateRunes(fp, 16))
	}
	return ""
}

func (p *policySBOMParams) classes() []string { return p.EnvClasses }

func (p *policySBOMParams) violation(v *Version) string {
	if v.Attestation.SBOM == nil {
		return fmt.Sprintf("版本 %s 没有 SBOM（流水线需在推送镜像后执行 builtin/sbom）", v.Name)
	}
	return ""
}

// parseSupplyChainParams 解析并校验两种供应链规则的参数。
func parseSupplyChainParams(kind string, params map[string]any) (any, error) {
	if kind == cc.PolicyRequireSBOM {
		var p policySBOMParams
		if err := decodeParams(params, &p); err != nil {
			return nil, fmt.Errorf("params: %s", err.Error())
		}
		return &p, validEnvClasses(p.EnvClasses)
	}
	var p policySignatureParams
	if err := decodeParams(params, &p); err != nil {
		return nil, fmt.Errorf("params: %s", err.Error())
	}
	if err := validEnvClasses(p.EnvClasses); err != nil {
		return nil, err
	}
	if len(p.KeyFingerprints) > maxKeyFingerprints {
		return nil, fmt.Errorf("params: key_fingerprints must have at most %d entries", maxKeyFingerprints)
	}
	for i, fp := range p.KeyFingerprints {
		// 接受 sha256: 前缀与大写，统一成 64 位小写十六进制。
		fp = strings.TrimPrefix(strings.ToLower(strings.TrimSpace(fp)), "sha256:")
		if !validHex64(fp) {
			return nil, fmt.Errorf("params: key fingerprint %q must be the sha256 (64 hex digits) of the public key", p.KeyFingerprints[i])
		}
		p.KeyFingerprints[i] = fp
	}
	return &p, nil
}

// supplyChainViolation 判定一条供应链规则：功能关闭、环境类别不适用、非镜像版本（主机制品没有镜像签名）都放行。
// 回滚与发布同样判定（与来源限制一致）：要放行未签名的旧版本须走豁免。
func (uc *PolicyUsecase) supplyChainViolation(ctx context.Context, rule supplyChainRule, subj *PolicySubject) (string, error) {
	if classes := rule.classes(); len(classes) > 0 && !containsStr(classes, subj.EnvClass) {
		return "", nil
	}
	if subj.Version == nil {
		return "没有版本信息，无法确认镜像的签名 / SBOM", nil
	}
	if subj.Version.Kind != cc.VersionImage {
		return "", nil
	}
	s, err := uc.d.Settings.Get(ctx)
	if err != nil {
		return "", err
	}
	if !s.FeatureEnabled(cc.FeatureSupplyChain) {
		return "", nil
	}
	return rule.violation(subj.Version), nil
}
