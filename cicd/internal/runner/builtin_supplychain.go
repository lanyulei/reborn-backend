package runner

import (
	"archive/tar"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	cc "github.com/lanyulei/reborn/backend/kit/cicdcontract"
)

// ---------------------------------------------------------------------------
// 供应链内置步骤：sbom（trivy 生成 CycloneDX）与 sign（cosign 签名 + attestation）。两者都以引擎下发的工具镜像在
// 加固的容器里运行、不挂 docker socket、镜像从仓库远端读写（须已推送）。本作业的供应链文件（SBOM、签名用的密钥目录）
// 放在工作区之外的 supplyChainDir：步骤容器看不到、改不了——sign 附到镜像上的 SBOM 就是 sbom 步骤生成的那一份。
// ---------------------------------------------------------------------------

const (
	// supplyChainRoot 工作目录下存放各作业供应链文件的目录（<作业 ID>/ 一个）：在工作区之外，随作业清理删除。
	supplyChainRoot = ".supplychain"
	// maxSBOMBytes SBOM 文件的大小上限（超过即失败：既要整份读进来数组件，也要作为 attestation 推到仓库）。
	maxSBOMBytes = maxReportFileBytes
	// defaultCosignImage 引擎没有下发签名工具镜像时的兜底（引擎缺省下发同一个）。
	defaultCosignImage = "ghcr.io/sigstore/cosign/cosign:v2.4.1"
	// cosignKeyMount 密钥目录在签名容器里的挂载点（只读）；cosignSBOMMount SBOM 文件的挂载点（只读）。
	cosignKeyMount  = "/keys"
	cosignSBOMMount = "/in/" + cc.SBOMFileName
	// maxPublicKeyBytes cosign public-key 输出的读取上限。
	maxPublicKeyBytes = 16 << 10
)

// supplyChainDir 本作业的供应链目录（宿主机路径），cleanup 时删除。
func (j *job) supplyChainDir() string {
	return filepath.Join(j.cfg.WorkDir, supplyChainRoot, j.task.JobID)
}

// sbomPath 某镜像摘要对应的 SBOM 文件：sbom 步骤写、同一作业后面的 sign 步骤按摘要取。
func (j *job) sbomPath(digest string) string {
	return filepath.Join(j.supplyChainDir(), "sbom-"+strings.TrimPrefix(digest, "sha256:")+".cdx.json")
}

// supplyChainImage 步骤针对的镜像：with.image（可引用变量与本作业前面步骤的输出，如 ${IMAGE}@${IMAGE_DIGEST}）；
// 缺省取 build-image 的输出 IMAGE，有 IMAGE_DIGEST 时按摘要引用（本作业前面的步骤优先，其次前置作业）。
func (j *job) supplyChainImage(st *cc.StepSpec, outputs map[string]string) (string, error) {
	env := j.stepEnv(st)
	for k, v := range outputs {
		env[k] = v
	}
	image := strings.TrimSpace(cc.Expand(st.With["image"], env))
	if image == "" {
		image = firstNonEmpty(outputs[cc.OutputImage], j.task.Env[cc.OutputImage])
		if image == "" {
			return "", fmt.Errorf("需要 with.image 或上游 build-image 的输出")
		}
		if ref := cc.ImageDigestRef(image, firstNonEmpty(outputs[cc.OutputImageDigest], j.task.Env[cc.OutputImageDigest])); ref != "" {
			image = ref
		}
	}
	if !cc.ValidImage(image) {
		return "", fmt.Errorf("镜像引用不合法：%s", image)
	}
	return image, nil
}

// registryInsecure 镜像所在仓库是否被登记为不校验证书 / 明文 HTTP。
func (j *job) registryInsecure(image string) bool {
	for _, r := range j.task.Registries {
		if r.Insecure && strings.HasPrefix(image, r.Server+"/") {
			return true
		}
	}
	return false
}

// trivyArgs trivy 容器的 docker run 参数（到镜像名之前）与 docker CLI 的环境：与步骤容器同样加固、漏洞库 / 层缓存按作业
// 隔离放在工作区之外（见 trivyCacheRoot），仓库凭据以 --env KEY 引用（值经 CLI 环境传入，不进命令行）。
func (j *job) trivyArgs(name, image string) (args, env []string, err error) {
	cacheDir := j.trivyCacheDir()
	if err := os.MkdirAll(cacheDir, 0o777); err != nil { //nolint:gosec // 扫描容器任意 uid 写缓存
		return nil, nil, err
	}
	// umask 会削掉 MkdirAll 给的权限位，显式设一次。
	if err := os.Chmod(cacheDir, 0o777); err != nil { //nolint:gosec // 同上
		return nil, nil, err
	}
	args = append([]string{"run", "--rm", "--name", "reborn-" + shortID(j.task.JobID) + "-" + name}, j.hardenArgs()...)
	args = append(args, "--volume", cacheDir+":/root/.cache/")
	var users, passwords []string
	for _, r := range j.task.Registries {
		if r.Username != "" {
			users = append(users, r.Username)
			passwords = append(passwords, r.Password)
		}
	}
	if len(users) > 0 {
		// trivy 接受逗号分隔的多组凭据，逐个尝试。
		args = append(args, "--env", "TRIVY_USERNAME", "--env", "TRIVY_PASSWORD")
		env = append(env, "TRIVY_USERNAME="+strings.Join(users, ","), "TRIVY_PASSWORD="+strings.Join(passwords, ","))
	}
	if j.registryInsecure(image) {
		args = append(args, "--env", "TRIVY_INSECURE=true")
	}
	return args, env, nil
}

// toolRun 运行一个工具容器：标准错误（掩码后）进步骤日志；stdout 非 nil 时标准输出写给它，否则也进日志。
func (j *job) toolRun(ctx context.Context, stepNo int32, args, env []string, stdout io.Writer) error {
	cmd := exec.CommandContext(ctx, j.cfg.Docker, args...)
	cmd.Env = j.dock.env(env)
	write, flush := j.sink(stepNo)
	w := &sinkWriter{fn: write}
	cmd.Stdout, cmd.Stderr = w, w
	if stdout != nil {
		cmd.Stdout = stdout
	}
	err := cmd.Run()
	flush()
	return err
}

// capWriter 累计写入字节数，超过 limit 即报错（工具输出不可信，不能无界落盘 / 进内存）。
type capWriter struct {
	w     io.Writer
	n     int64
	limit int64
}

func (c *capWriter) Write(p []byte) (int, error) {
	if c.n+int64(len(p)) > c.limit {
		return 0, fmt.Errorf("输出超过 %d 字节", c.limit)
	}
	n, err := c.w.Write(p)
	c.n += int64(n)
	return n, err
}

// ---------------------------------------------------------------------------
// sbom
// ---------------------------------------------------------------------------

// cycloneDX 只取用得到的字段：组件数与 trivy 记下的仓库摘要。
type cycloneDX struct {
	BomFormat  string            `json:"bomFormat"`
	Components []json.RawMessage `json:"components"`
	Metadata   struct {
		Component struct {
			Properties []struct {
				Name  string `json:"name"`
				Value string `json:"value"`
			} `json:"properties"`
		} `json:"component"`
	} `json:"metadata"`
}

// repoDigest trivy 在 SBOM 里记下的镜像摘要（aquasecurity:trivy:RepoDigest = repo@sha256:…）；没有返回空。
func (c *cycloneDX) repoDigest() string {
	for _, p := range c.Metadata.Component.Properties {
		if p.Name != "aquasecurity:trivy:RepoDigest" {
			continue
		}
		if _, digest, ok := cc.SplitDigestRef(p.Value); ok {
			return digest
		}
	}
	return ""
}

// sbom 内置步骤 sbom：with.image（缺省上游 build-image 的输出，按摘要引用）、with.artifact（制品名，缺省 sbom）、
// with.format（只支持 cyclonedx-json）。用 trivy 镜像从仓库远端读镜像生成 CycloneDX JSON，作为运行制品上传
// （归档里是 sbom.cdx.json），并输出 SBOM_ARTIFACT / SBOM_SHA256 / SBOM_COMPONENTS / SBOM_FORMAT / SBOM_IMAGE_DIGEST。
func (j *job) sbom(ctx context.Context, stepNo int32, st *cc.StepSpec, outputs map[string]string) (int, *cc.Reports, error) {
	if err := cc.ValidateSupplyChainStep(cc.BuiltinSBOM, st.With); err != nil {
		return 1, nil, err
	}
	artifact := firstNonEmpty(strings.TrimSpace(st.With["artifact"]), cc.DefaultSBOMArtifact)
	if !cc.ValidArtifactName(artifact) {
		return 1, nil, fmt.Errorf("制品名 %q 不合法", artifact)
	}
	image, err := j.supplyChainImage(st, outputs)
	if err != nil {
		return 1, nil, fmt.Errorf("sbom %w", err)
	}
	dir := j.supplyChainDir()
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return 1, nil, fmt.Errorf("创建供应链目录失败：%w", err)
	}
	scanner := firstNonEmpty(j.task.Builtin[cc.BuiltinTrivy], "aquasec/trivy:0.58.0")
	j.logf(ctx, stepNo, "生成 SBOM：%s（%s）", image, scanner)
	args, env, err := j.trivyArgs(fmt.Sprintf("sbom%d", stepNo), image)
	if err != nil {
		return 1, nil, err
	}
	args = append(args, scanner, "image", "--quiet", "--format", "cyclonedx", "--image-src", "remote", image)
	file := filepath.Join(dir, fmt.Sprintf("sbom-step%d.cdx.json", stepNo))
	sum, size, err := j.captureTool(ctx, stepNo, args, env, file)
	if err != nil {
		return 1, nil, fmt.Errorf("生成 SBOM 失败：%w", err)
	}
	raw, err := readLimited(file, maxSBOMBytes)
	if err != nil {
		return 1, nil, err
	}
	var doc cycloneDX
	if err := json.Unmarshal(raw, &doc); err != nil || doc.BomFormat != "CycloneDX" {
		return 1, nil, fmt.Errorf("trivy 的输出不是 CycloneDX 文档")
	}
	// 摘要：按摘要引用时就是它；按标签引用时取 trivy 实际读到的那个镜像的摘要。
	_, digest, ok := cc.SplitDigestRef(image)
	if !ok {
		digest = doc.repoDigest()
	}
	if digest != "" {
		// 按摘要存一份，同一作业后面的 sign 步骤据此把它作为 attestation 附到同一个镜像上。
		if err := os.Rename(file, j.sbomPath(digest)); err != nil {
			return 1, nil, err
		}
		file = j.sbomPath(digest)
	}
	if code, err := j.uploadFileArtifact(ctx, artifact, file, cc.SBOMFileName, dir); err != nil {
		return code, nil, err
	}
	outputs[cc.OutputSBOMArtifact] = artifact
	outputs[cc.OutputSBOMSha256] = sum
	outputs[cc.OutputSBOMComponents] = strconv.Itoa(len(doc.Components))
	outputs[cc.OutputSBOMFormat] = cc.SBOMFormatCycloneDX
	if digest != "" {
		outputs[cc.OutputSBOMImageDigest] = digest
	} else {
		j.logf(ctx, stepNo, "没能确定镜像摘要：SBOM 已保存为制品，但不会记到版本上（请用 仓库@sha256:… 引用镜像）")
	}
	j.logf(ctx, stepNo, "SBOM 已生成：%d 个组件，%d 字节，sha256 %s，制品 %s", len(doc.Components), size, sum, artifact)
	return 0, nil, nil
}

// captureTool 运行工具容器，把标准输出写进 file（0600，至多 maxSBOMBytes），返回内容的 sha256 与字节数。
func (j *job) captureTool(ctx context.Context, stepNo int32, args, env []string, file string) (sum string, size int64, err error) {
	if err := os.Remove(file); err != nil && !errors.Is(err, os.ErrNotExist) {
		return "", 0, err
	}
	f, err := os.OpenFile(file, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600) //nolint:gosec // 路径在节点私有的供应链目录内
	if err != nil {
		return "", 0, err
	}
	defer func() { _ = f.Close() }()
	h := sha256.New()
	cw := &capWriter{w: io.MultiWriter(f, h), limit: maxSBOMBytes}
	if err := j.toolRun(ctx, stepNo, args, env, cw); err != nil {
		return "", 0, err
	}
	if err := f.Close(); err != nil {
		return "", 0, err
	}
	return hex.EncodeToString(h.Sum(nil)), cw.n, nil
}

// uploadFileArtifact 把节点私有目录里的一个文件打成单条目的 tar.gz（条目名 entry，与 upload-artifact 的归档同构，
// download-artifact 能照常解出）上传为运行制品，同名覆盖。归档暂存在 staging，用完即删。
func (j *job) uploadFileArtifact(ctx context.Context, name, file, entry, staging string) (int, error) {
	archive := filepath.Join(staging, "artifact-"+name+".tar.gz")
	defer func() { _ = os.Remove(archive) }()
	size, sum, err := packSingleFile(file, entry, archive)
	if err != nil {
		return 1, fmt.Errorf("打包制品失败：%w", err)
	}
	if size > cc.MaxArtifactBytes {
		return 1, errArtifactTooLarge
	}
	f, err := os.Open(archive) //nolint:gosec // 路径在节点私有的供应链目录内
	if err != nil {
		return 1, err
	}
	defer func() { _ = f.Close() }()
	err = j.eng.ArtifactPut(ctx, j.task.JobID, j.task.LeaseToken, name, size, sum, 1, f)
	switch {
	case errors.Is(err, errLeaseLost):
		j.interrupt(causeLeaseLost)
		return 1, err
	case err != nil:
		return 1, fmt.Errorf("上传制品 %s 失败：%w", name, err)
	}
	return 0, nil
}

// packSingleFile 把一个普通文件打成单条目的 tar.gz，返回归档大小与 sha256。
func packSingleFile(file, entry, archive string) (size int64, sum string, err error) {
	src, err := os.Open(file) //nolint:gosec // 调用方给的是节点私有目录里的文件
	if err != nil {
		return 0, "", err
	}
	defer func() { _ = src.Close() }()
	fi, err := src.Stat()
	if err != nil {
		return 0, "", err
	}
	_ = os.Remove(archive)
	dst, err := os.OpenFile(archive, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600) //nolint:gosec // 同上
	if err != nil {
		return 0, "", err
	}
	defer func() { _ = dst.Close() }()
	h := sha256.New()
	cw := &capWriter{w: io.MultiWriter(dst, h), limit: cc.MaxArtifactBytes}
	gz := gzip.NewWriter(cw)
	tw := tar.NewWriter(gz)
	if err := tw.WriteHeader(&tar.Header{Name: entry, Mode: 0o644, Size: fi.Size(), ModTime: fi.ModTime(), Typeflag: tar.TypeReg}); err != nil {
		return 0, "", err
	}
	if _, err := io.Copy(tw, io.LimitReader(src, fi.Size())); err != nil {
		return 0, "", err
	}
	if err := tw.Close(); err != nil {
		return 0, "", err
	}
	if err := gz.Close(); err != nil {
		return 0, "", err
	}
	if err := dst.Close(); err != nil {
		return 0, "", err
	}
	return cw.n, hex.EncodeToString(h.Sum(nil)), nil
}

// ---------------------------------------------------------------------------
// sign
// ---------------------------------------------------------------------------

// signOptions sign 步骤解析后的参数。
type signOptions struct {
	ref, repo, digest string
	credential        string
	key, password     string
	sbomFile          string // 非空 = 把它作为 CycloneDX attestation 附上
	provenance        bool
	tlog              bool
}

// boolParam 读一个 true / false 参数；空 = def。
func boolParam(with map[string]string, key string, def bool) bool {
	switch strings.TrimSpace(with[key]) {
	case "true":
		return true
	case "false":
		return false
	}
	return def
}

// signOptions 解析并校验 sign 步骤的参数。私钥与口令按凭据名从任务密文里取：引擎只下发本次运行有权使用的凭据
// （受保护的凭据只给受保护引用上的运行，合并请求拿不到），取不到即失败。
func (j *job) signOptions(st *cc.StepSpec, outputs map[string]string) (*signOptions, error) {
	if err := cc.ValidateSupplyChainStep(cc.BuiltinSign, st.With); err != nil {
		return nil, err
	}
	image, err := j.supplyChainImage(st, outputs)
	if err != nil {
		return nil, fmt.Errorf("sign %w", err)
	}
	o := &signOptions{ref: image, credential: strings.TrimSpace(st.With["key"])}
	var ok bool
	if o.repo, o.digest, ok = cc.SplitDigestRef(image); !ok {
		return nil, fmt.Errorf("拒绝对标签签名：%s 不带摘要（标签可以被改指向别的镜像）。请用 仓库@sha256:… 引用，或让 build-image 在本步骤之前推送并输出 IMAGE_DIGEST", image)
	}
	o.ref = o.repo + "@" + o.digest
	secret := func(name string) (string, error) {
		v, found := j.task.Secrets[name]
		if !found || v == "" {
			return "", fmt.Errorf("凭据 %s 不可用：不存在，或它是受保护的凭据而本次运行不在受保护的分支 / 标签上（合并请求的运行拿不到受保护的凭据）", name)
		}
		return v, nil
	}
	if o.key, err = secret(o.credential); err != nil {
		return nil, err
	}
	if name := strings.TrimSpace(st.With["key_password"]); name != "" {
		if o.password, err = secret(name); err != nil {
			return nil, err
		}
	}
	// 凭据多经界面粘贴：统一换行并补上结尾的换行，PEM 解析才稳。
	o.key = strings.TrimSpace(strings.ReplaceAll(o.key, "\r\n", "\n")) + "\n"
	if !strings.Contains(o.key, "PRIVATE KEY-----") {
		return nil, fmt.Errorf("凭据 %s 的内容不是 PEM 私钥（应为 cosign generate-key-pair 生成的 cosign.key 全文）", o.credential)
	}
	sbomFile := j.sbomPath(o.digest)
	_, statErr := os.Lstat(sbomFile)
	if boolParam(st.With, "attest_sbom", statErr == nil) {
		if statErr != nil {
			return nil, fmt.Errorf("attest_sbom: 本作业里没有该镜像（%s）的 SBOM，请把 builtin/sbom 放在同一作业、本步骤之前", o.digest)
		}
		o.sbomFile = sbomFile
	}
	o.provenance = boolParam(st.With, "attest_provenance", true)
	o.tlog = boolParam(st.With, "tlog", false)
	return o, nil
}

// provenance 本作业的来源证明：只含任务里已有的事实（镜像、仓库、引用、提交、流水线、作业、节点、运行、起止时刻），
// 不含任何变量与凭据。
func (j *job) provenance(o *signOptions, now time.Time) *cc.ProvenanceStatement {
	f := cc.ProvenanceFacts{
		Image: o.repo, Digest: o.digest, Pipeline: j.task.Env["PIPELINE"], Job: j.task.Job.Name,
		BuilderBase: j.cfg.EngineURL, RunnerID: j.cfg.RunnerID, InvocationID: j.task.RunID, FinishedOn: now,
		Commit: j.task.Env["COMMIT"],
	}
	if co := j.task.Checkout; co != nil {
		f.RepoURL, f.Ref = co.URL, co.Ref
		f.Commit = firstNonEmpty(co.SHA, f.Commit)
	}
	if steps := j.snapshot(); len(steps) > 0 && steps[0].StartTime != nil {
		f.StartedOn = *steps[0].StartTime
	}
	return cc.BuildProvenance(f)
}

// registryAuthConfig 给签名容器用的 DOCKER_CONFIG/config.json 内容：本任务的仓库凭据。不复用作业的 DOCKER_CONFIG 目录——
// 那里的登录态可能在凭据助手里（macOS 钥匙串），容器里读不到。
func registryAuthConfig(regs []cc.RegistryAuth) ([]byte, error) {
	type entry struct {
		Auth string `json:"auth"`
	}
	auths := map[string]entry{}
	for _, r := range regs {
		if r.Username != "" {
			auths[r.Server] = entry{Auth: basicAuth(r.Username, r.Password)}
		}
	}
	return json.Marshal(map[string]any{"auths": auths})
}

// writeSecretFile 在节点私有目录里新建一个 0600 文件。
func writeSecretFile(path string, content []byte) error {
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600) //nolint:gosec // 路径在节点私有的供应链目录内
	if err != nil {
		return err
	}
	if _, err := f.Write(content); err != nil {
		_ = f.Close()
		return err
	}
	return f.Close()
}

// keyFingerprint 公钥指纹：PEM 里 DER（SubjectPublicKeyInfo）的 sha256 十六进制；等价于
// openssl pkey -pubin -in cosign.pub -outform DER | sha256sum。
func keyFingerprint(publicPEM []byte) (string, error) {
	block, _ := pem.Decode(publicPEM)
	if block == nil || !strings.Contains(block.Type, "PUBLIC KEY") {
		return "", fmt.Errorf("cosign public-key 的输出不是 PEM 公钥")
	}
	sum := sha256.Sum256(block.Bytes)
	return hex.EncodeToString(sum[:]), nil
}

// sign 内置步骤 sign：用凭据里的 cosign 私钥为镜像摘要签名，并按需把 SBOM / 来源证明作为 attestation 附上。
// with.image（缺省上游 build-image 的输出；必须能解析到摘要）、with.key（必填：存 cosign 私钥 PEM 的密文凭据名）、
// with.key_password（可选：存私钥口令的凭据名；不给 = 空口令）、with.attest_sbom（缺省：本作业里有该镜像的 SBOM 时为 true）、
// with.attest_provenance（缺省 true）、with.tlog（是否上传透明日志 Rekor，缺省 false）。
//
// 私钥写进工作区之外、本步骤独有的 0700 目录里的 0600 文件，只读挂进签名容器；口令以 --env COSIGN_PASSWORD（不带值）
// 引用、值经 docker CLI 的环境传入；两者都不进命令行，也都在任务密文里、日志照常掩码。目录在步骤结束时删除（失败亦然，
// 作业清理与节点启动时各兜底一次）。签名容器与步骤容器同样加固，另加只读根文件系统，以节点进程的 uid 运行（读得了 0600 的密钥）。
func (j *job) sign(ctx context.Context, stepNo int32, st *cc.StepSpec, outputs map[string]string) (int, *cc.Reports, error) {
	o, err := j.signOptions(st, outputs)
	if err != nil {
		return 1, nil, err
	}
	dir := filepath.Join(j.supplyChainDir(), fmt.Sprintf("sign-%d", stepNo))
	if err := os.RemoveAll(dir); err != nil {
		return 1, nil, err
	}
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return 1, nil, fmt.Errorf("创建密钥目录失败：%w", err)
	}
	defer func() {
		if err := os.RemoveAll(dir); err != nil {
			j.log.Error("remove signing key dir failed", "error", err)
		}
	}()
	auth, err := registryAuthConfig(j.task.Registries)
	if err != nil {
		return 1, nil, err
	}
	now := time.Now().UTC().Truncate(time.Second)
	files := map[string][]byte{"cosign.key": []byte(o.key), "config.json": auth}
	if o.provenance {
		// cosign 的 --predicate 只要 predicate，statement 的外壳（subject = 被签名的镜像）由它自己生成。
		if files["provenance.json"], err = json.Marshal(j.provenance(o, now).Predicate); err != nil {
			return 1, nil, err
		}
	}
	for name, content := range files {
		if err := writeSecretFile(filepath.Join(dir, name), content); err != nil {
			return 1, nil, fmt.Errorf("写入密钥目录失败：%w", err)
		}
	}
	tool := firstNonEmpty(j.task.Builtin[cc.BuiltinImageCosign], defaultCosignImage)
	seq := 0
	// run 跑一条 cosign 命令。每条一个容器：公共参数相同，命令不同。
	run := func(stdout io.Writer, command ...string) error {
		seq++
		args := append([]string{"run", "--rm", "--name", fmt.Sprintf("reborn-%s-sign%d-%d", shortID(j.task.JobID), stepNo, seq)}, j.hardenArgs()...)
		args = append(args,
			"--user", fmt.Sprintf("%d:%d", os.Getuid(), os.Getgid()), "--read-only", "--tmpfs", "/tmp",
			"--env", "HOME=/tmp", "--env", "DOCKER_CONFIG="+cosignKeyMount, "--env", "COSIGN_PASSWORD",
			"--volume", dir+":"+cosignKeyMount+":ro")
		if o.sbomFile != "" {
			args = append(args, "--volume", o.sbomFile+":"+cosignSBOMMount+":ro")
		}
		args = append(append(args, tool), command...)
		// COSIGN_PASSWORD 必须给（哪怕为空）：没有它 cosign 会去终端问口令。
		return j.toolRun(ctx, stepNo, args, []string{"COSIGN_PASSWORD=" + o.password}, stdout)
	}
	keyFile := cosignKeyMount + "/cosign.key"
	// 写仓库的命令共用的参数：是否上传透明日志；仓库登记为不校验证书 / 明文时放开。
	push := []string{"--yes", "--key", keyFile, "--tlog-upload=" + strconv.FormatBool(o.tlog)}
	if j.registryInsecure(o.ref) {
		push = append(push, "--allow-insecure-registry", "--allow-http-registry")
	}

	j.logf(ctx, stepNo, "签名镜像 %s（%s，凭据 %s）", o.ref, tool, o.credential)
	var pub strings.Builder
	if err := run(&capWriter{w: &pub, limit: maxPublicKeyBytes}, "public-key", "--key", keyFile); err != nil {
		return 1, nil, fmt.Errorf("读取签名密钥失败（私钥内容或口令不对？）：%w", err)
	}
	fingerprint, err := keyFingerprint([]byte(pub.String()))
	if err != nil {
		return 1, nil, err
	}
	if err := run(nil, append(append([]string{"sign"}, push...), o.ref)...); err != nil {
		return 1, nil, fmt.Errorf("签名失败：%w", err)
	}
	if o.sbomFile != "" {
		j.logf(ctx, stepNo, "附加 SBOM（CycloneDX attestation）")
		if err := run(nil, append(append([]string{"attest"}, push...), "--type", "cyclonedx", "--predicate", cosignSBOMMount, o.ref)...); err != nil {
			return 1, nil, fmt.Errorf("附加 SBOM 失败：%w", err)
		}
	}
	if o.provenance {
		j.logf(ctx, stepNo, "附加来源证明（SLSA Provenance v1 attestation）")
		if err := run(nil, append(append([]string{"attest"}, push...), "--type", "slsaprovenance1", "--predicate", cosignKeyMount+"/provenance.json", o.ref)...); err != nil {
			return 1, nil, fmt.Errorf("附加来源证明失败：%w", err)
		}
	}
	outputs[cc.OutputSignedDigest] = o.digest
	outputs[cc.OutputSignKeyFingerprint] = fingerprint
	outputs[cc.OutputSignCredential] = o.credential
	outputs[cc.OutputSignProvenance] = strconv.FormatBool(o.provenance)
	outputs[cc.OutputSBOMAttested] = strconv.FormatBool(o.sbomFile != "")
	outputs[cc.OutputSignedAt] = now.Format(time.RFC3339)
	j.logf(ctx, stepNo, "已签名：摘要 %s，公钥指纹 %s", o.digest, fingerprint)
	return 0, nil, nil
}
