package biz

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"path"
	"slices"
	"strings"
	"time"

	"github.com/lanyulei/reborn/backend/kit/provisioncontract"
	"github.com/lanyulei/reborn/backend/provision/internal/pkg/tfstate"
)

// ---------------------------------------------------------------------------
// 状态导出 / 迁入（三期：迁出与迁入平台）
//
// 状态文件只有引擎解得开、写得出，所以导出与迁入都由 core 代用户来问引擎（kit/provisioncontract 的
// InternalStatePath）。用户是谁、有没有权限、记变更记录都在 core：引擎只做它独占的那一段。
// ---------------------------------------------------------------------------

// 状态版本的来源（provision_state_version.origin）。
const (
	// VersionOriginRun 运行写入（执行、状态跟随实际、迁出、采纳未采纳状态）。
	VersionOriginRun = "run"
	// VersionOriginRestore 恢复到旧的状态版本。
	VersionOriginRestore = "restore"
	// VersionOriginImport 上传的状态文件（迁入）。
	VersionOriginImport = "import"
)

// ErrStateImport 状态文件不能迁入这个栈（栈不是空栈、状态里的资源已属于别的栈、文件不是状态文件）；以 %w 包装具体原因。
var ErrStateImport = errors.New("the state file cannot be imported")

// 导出压缩包里的文件。
const (
	exportStateFile  = "terraform.tfstate"
	exportVarsFile   = "terraform.tfvars"
	exportReadmeFile = "README.md"
	exportManiFile   = "manifest.json"
	exportModuleDir  = "modules"
	// exportMaxName 压缩包里条目名的长度上限。
	exportMaxName = 512
)

// ExportInfo 导出要用的栈信息。
type ExportInfo struct {
	StackID, Region string
	// StateSerial 栈当前的状态序号；0 = 从未写过状态。
	StateSerial int64
	// RevisionID 栈当前的修订；空 = 没有。
	RevisionID string
}

// ExportMaterial 导出要用的修订与模板版本内容。
type ExportMaterial struct {
	// Variables 修订的非敏感变量（JSON 对象）；SecretNames 已取值的敏感变量名（值不导出）。
	Variables   []byte
	SecretNames []string
	// VersionLabel / Seq 模板版本的标签与修订在栈内的序号（写进清单）。
	VersionLabel string
	Seq          int32
	// Files 模板版本的文件（相对路径 → 内容的 JSON 对象）；FilesSHA256 其摘要。
	Files       []byte
	FilesSHA256 string
}

// StateIORepo 状态导出与迁入的读写。
type StateIORepo interface {
	// ExportInfo 栈的地域、状态序号与当前修订；栈不存在或已删除返回 ErrNotFound。
	ExportInfo(ctx context.Context, stackID string) (*ExportInfo, error)
	// ExportMaterial 修订的非敏感变量、敏感变量名与模板版本的文件；修订不存在返回 ErrNotFound。
	ExportMaterial(ctx context.Context, revisionID string) (*ExportMaterial, error)
	// ForeignOwners 这些云上标识里已属于同一云账号下别的栈的（未删除的栈）：标识 → 栈 ID。不同云账号下标识
	// 相同的资源不算。只是不加锁的快照，供预检展示。
	ForeignOwners(ctx context.Context, stackID string, externalIDs []string) (map[string]string, error)
	// ImportState 把状态文件写成栈的第 1 个状态版本：事务里锁栈行，栈未删除、没有栈锁与在途运行、状态序号为 0
	// 才写入；否则返回 ErrStateConflict。归属在同一事务里复查（同一云账号的迁入互斥）：in.ExternalIDs 里有已属于
	// 别的栈的就不写入，foreign 返回它们（标识 → 栈 ID）；foreign 为空 = 已写入。
	ImportState(ctx context.Context, in StateImport) (foreign map[string]string, err error)
}

// StateImport 一次迁入。
type StateImport struct {
	StackID string
	Version NewVersion
	// ExternalIDs 状态里各资源的云上标识（去重、不含空串）：写入前在事务里复查它们的归属。
	ExternalIDs []string
}

// StateIOUsecase 栈状态的导出、预检与迁入。
type StateIOUsecase struct {
	states StateRepo
	repos  StateIORepo
	cipher Cipher
	obs    Observer
	log    *slog.Logger
}

// NewStateIOUsecase new a StateIOUsecase。
func NewStateIOUsecase(states StateRepo, repos StateIORepo, cipher Cipher, obs Observer, logger *slog.Logger) *StateIOUsecase {
	return &StateIOUsecase{states: states, repos: repos, cipher: cipher, obs: obs, log: logger}
}

// Export 把栈导出为 tar.gz：状态文件原文、模块文件、非敏感变量取值（terraform.tfvars）、说明与清单。
// 敏感变量的取值不导出（清单里列出它们的名字，接管的人自己填）。栈没有状态时不能导出。
// 返回的压缩包含敏感值：调用方（内部接口）不得把它写进日志。
func (uc *StateIOUsecase) Export(ctx context.Context, stackID, userID string) ([]byte, error) {
	info, err := uc.repos.ExportInfo(ctx, stackID)
	if errors.Is(err, ErrNotFound) {
		return nil, fmt.Errorf("%w: the stack does not exist", ErrPlaneDenied)
	}
	if err != nil {
		return nil, err
	}
	if info.StateSerial == 0 {
		return nil, fmt.Errorf("%w: the stack has no state to export", ErrStateImport)
	}
	blob, err := uc.states.Version(ctx, stackID, info.StateSerial)
	if err != nil {
		return nil, err
	}
	state, err := openBlob(uc.cipher, blob.Content, blob.SHA256, provisioncontract.MaxStateBytes)
	if err != nil {
		return nil, fmt.Errorf("open the current state version: %w", err)
	}
	manifest := provisioncontract.ExportManifest{
		StackID: stackID, Region: info.Region, StateSerial: info.StateSerial, ExportedAt: time.Now().UTC().Format(time.RFC3339),
	}
	variables := map[string]json.RawMessage{}
	files := map[string]string{}
	if info.RevisionID != "" {
		m, err := uc.repos.ExportMaterial(ctx, info.RevisionID)
		if err != nil {
			return nil, err
		}
		if err := decodeJSON(m.Variables, &variables); err != nil {
			return nil, fmt.Errorf("decode the revision variables: %w", err)
		}
		if err := decodeJSON(m.Files, &files); err != nil {
			return nil, fmt.Errorf("decode the template files: %w", err)
		}
		manifest.TemplateVersionLabel, manifest.RevisionSeq = m.VersionLabel, m.Seq
		manifest.SensitiveVariables = slices.Clone(m.SecretNames)
	}
	buf := &bytes.Buffer{}
	if err := buildExport(buf, manifest, state, variables, files); err != nil {
		return nil, fmt.Errorf("build the export archive: %w", err)
	}
	uc.log.InfoContext(ctx, "provision state exported", "stack_id", stackID, "user_id", userID, "serial", info.StateSerial, "bytes", buf.Len())
	return buf.Bytes(), nil
}

// buildExport 打包：条目名只由平台给出（文件名常量与已校验的模块路径），时间取导出时刻。
func buildExport(w io.Writer, manifest provisioncontract.ExportManifest, state []byte, variables map[string]json.RawMessage, files map[string]string) error {
	gz := gzip.NewWriter(w)
	tw := tar.NewWriter(gz)
	now := time.Now().UTC().Truncate(time.Second)
	add := func(name string, data []byte) error {
		if err := tw.WriteHeader(&tar.Header{
			Typeflag: tar.TypeReg, Name: name, Size: int64(len(data)), Mode: 0o600, ModTime: now, Format: tar.FormatPAX,
		}); err != nil {
			return err
		}
		_, err := tw.Write(data)
		return err
	}
	manifestJSON, err := json.MarshalIndent(manifest, "", "  ")
	if err != nil {
		return err
	}
	for _, f := range []struct {
		name string
		data []byte
	}{
		{exportStateFile, state},
		{exportVarsFile, []byte(tfvarsText(variables))},
		{exportReadmeFile, []byte(exportReadme)},
		{exportManiFile, manifestJSON},
	} {
		if err := add(f.name, f.data); err != nil {
			return err
		}
	}
	for _, p := range slices.Sorted(maps.Keys(files)) {
		if !validModulePath(p) {
			continue
		}
		if err := add(exportModuleDir+"/"+p, []byte(files[p])); err != nil {
			return err
		}
	}
	if err := tw.Close(); err != nil {
		return err
	}
	return gz.Close()
}

// validModulePath 压缩包里的模块文件路径：相对、已规整、不含 ..（与执行节点落盘时的规则一致）。
func validModulePath(p string) bool {
	return p != "" && len(p) <= exportMaxName && !strings.HasPrefix(p, "/") && path.Clean(p) == p && p != "." &&
		!strings.Contains(p, "..") && !strings.ContainsAny(p, "\x00\r\n\\")
}

// tfvarsText 非敏感变量取值写成 terraform.tfvars：每行 `名字 = 取值`；取值用 JSON 字面量（字符串、数字、布尔、
// 列表、对象在 HCL 里都是合法表达式）。
func tfvarsText(variables map[string]json.RawMessage) string {
	var b strings.Builder
	b.WriteString("# 非敏感变量的取值（由资源编排导出）。敏感变量没有导出，请按 manifest.json 里的清单自己填。\n")
	for _, name := range slices.Sorted(maps.Keys(variables)) {
		if validVariableName(name) {
			fmt.Fprintf(&b, "%s = %s\n", name, strings.TrimSpace(string(variables[name])))
		}
	}
	return b.String()
}

// validVariableName 变量名是 HCL 标识符（登记模板时已校验；这里再拦一道，不让别的字符进配置文件）。
func validVariableName(name string) bool {
	if name == "" || len(name) > 64 {
		return false
	}
	for i, r := range name {
		switch {
		case r == '_' || (r >= 'a' && r <= 'z'):
		case i > 0 && r >= '0' && r <= '9':
		default:
			return false
		}
	}
	return true
}

// exportReadme 导出包里的说明：怎么在平台之外接管这些资源。
const exportReadme = "# 从资源编排导出的资源栈\n\n" +
	"这个压缩包由资源编排导出，包含：\n\n" +
	"- " + exportStateFile + "：导出那一刻平台记录的状态（Terraform / OpenTofu 状态文件，含资源的属性与敏感值，妥善保管）。\n" +
	"- " + exportModuleDir + "/：栈所用模板版本的模块文件。\n" +
	"- " + exportVarsFile + "：非敏感变量的取值。敏感变量没有导出，清单见 " + exportManiFile + " 的 sensitive_variables。\n" +
	"- " + exportManiFile + "：导出信息（栈、地域、状态序号、导出时间）。\n\n" +
	"## 在平台之外接管\n\n" +
	"1. 解压，把 " + exportModuleDir + "/ 里的模块文件放进工作目录（或直接在其中工作）。\n" +
	"2. 按 provider 的要求配置凭据，补上敏感变量的取值。\n" +
	"3. 把状态文件放到后端要求的位置（本地后端默认是工作目录下的 " + exportStateFile + "），然后：\n\n" +
	"       tofu init\n" +
	"       tofu plan\n\n" +
	"   plan 应当没有变更；有变更说明导出之后云上的资源又变了，看清楚再决定是否 apply。\n\n" +
	"## 注意\n\n" +
	"- 导出只是拿走一份副本：在平台之外接管之前，不要再从平台对这个栈做变更，也不要让平台和平台之外\n" +
	"  两边同时管理同一批资源。确定接管之后，在平台里对这个栈执行「迁出平台」。\n" +
	"- 状态文件里有敏感值，不要提交进代码仓库。\n"

// Inspect 预检一份要迁入的状态文件：解析、列出资源、核对归属，不写入。
func (uc *StateIOUsecase) Inspect(ctx context.Context, stackID string, raw []byte) (*provisioncontract.StateInspectResponse, error) {
	_, st, err := uc.inspect(ctx, stackID, raw)
	if err != nil {
		return nil, err
	}
	foreign, err := uc.foreign(ctx, stackID, st)
	if err != nil {
		return nil, err
	}
	res := &provisioncontract.StateInspectResponse{
		Serial: st.Serial, Lineage: st.Lineage, ForeignResources: slices.Sorted(maps.Keys(foreign)),
	}
	for _, inst := range st.Instances {
		res.Resources = append(res.Resources, provisioncontract.StateResourceRef{
			Address: inst.Address, Type: inst.Type, ExternalID: inst.ExternalID,
		})
	}
	return res, nil
}

// inspect 公共预检：栈存在且是没有状态的空栈，状态文件能解析。
func (uc *StateIOUsecase) inspect(ctx context.Context, stackID string, raw []byte) (*ExportInfo, *tfstate.State, error) {
	info, err := uc.repos.ExportInfo(ctx, stackID)
	if errors.Is(err, ErrNotFound) {
		return nil, nil, fmt.Errorf("%w: the stack does not exist", ErrPlaneDenied)
	}
	if err != nil {
		return nil, nil, err
	}
	if info.StateSerial != 0 {
		return nil, nil, fmt.Errorf("%w: the stack already has a state; import is only for an empty stack", ErrStateImport)
	}
	st, _, err := parseState(raw)
	if err != nil {
		return nil, nil, fmt.Errorf("%w: the file is not a usable state file: %s", ErrStateImport,
			strings.TrimPrefix(err.Error(), ErrStateRejected.Error()+": "))
	}
	return info, st, nil
}

// externalIDs 状态里各资源的云上标识（去重、不含空串，保持出现顺序）。
func externalIDs(st *tfstate.State) []string {
	ids := make([]string, 0, len(st.Instances))
	seen := make(map[string]struct{}, len(st.Instances))
	for _, inst := range st.Instances {
		if _, dup := seen[inst.ExternalID]; inst.ExternalID == "" || dup {
			continue
		}
		seen[inst.ExternalID] = struct{}{}
		ids = append(ids, inst.ExternalID)
	}
	return ids
}

// foreign 状态里已属于别的栈的资源（不加锁的快照）。
func (uc *StateIOUsecase) foreign(ctx context.Context, stackID string, st *tfstate.State) (map[string]string, error) {
	return uc.repos.ForeignOwners(ctx, stackID, externalIDs(st))
}

// foreignError 状态里有资源已属于别的栈：整份拒绝，列出前几个标识。
func foreignError(foreign map[string]string) error {
	ids := slices.Sorted(maps.Keys(foreign))
	return fmt.Errorf("%w: %d resource(s) already belong to another stack (%s)", ErrStateImport, len(ids),
		strings.Join(ids[:min(5, len(ids))], ", "))
}

// Import 把状态文件写成栈的第 1 个状态版本。栈须是没有状态的空栈；状态里已属于别的栈的资源整份拒绝。
// 归属判两次：先不加锁查一次（多数冲突在压缩加密状态之前就拒掉），真正的判定在写入的事务里、同一云账号的
// 迁入互斥之后复查（StateIORepo.ImportState）——两个人同时把同一份状态迁入两个栈时只有一个成功。
// 之后由 core 安排只读核对与确认计划（声明与状态是否一致）。
func (uc *StateIOUsecase) Import(ctx context.Context, stackID, userID string, raw []byte) (*provisioncontract.StateImportResponse, error) {
	_, st, err := uc.inspect(ctx, stackID, raw)
	if err != nil {
		return nil, err
	}
	ids := externalIDs(st)
	foreign, err := uc.repos.ForeignOwners(ctx, stackID, ids)
	if err != nil {
		return nil, err
	}
	if len(foreign) > 0 {
		return nil, foreignError(foreign)
	}
	v, err := newVersion(uc.cipher, st, raw, sha256Hex(raw))
	if err != nil {
		return nil, err
	}
	v.Origin = VersionOriginImport
	foreign, err = uc.repos.ImportState(ctx, StateImport{StackID: stackID, Version: *v, ExternalIDs: ids})
	if err != nil {
		if errors.Is(err, ErrStateConflict) {
			return nil, fmt.Errorf("%w: the stack is no longer an empty stack without a run in progress", ErrStateImport)
		}
		return nil, err
	}
	if len(foreign) > 0 {
		return nil, foreignError(foreign)
	}
	uc.obs.AddRuns(ctx, EventStateWritten, 1)
	uc.log.InfoContext(ctx, "state version imported", "stack_id", stackID, "user_id", userID, "serial", st.Serial, "resources", len(st.Instances))
	res := &provisioncontract.StateImportResponse{
		VersionID: v.ID, Serial: st.Serial, Lineage: st.Lineage, ResourceCount: int32(min(len(st.Instances), 1<<30)),
	}
	for _, inst := range st.Instances {
		res.Resources = append(res.Resources, provisioncontract.StateResourceRef{
			Address: inst.Address, Type: inst.Type, Provider: inst.Provider, ExternalID: inst.ExternalID,
		})
	}
	return res, nil
}
