package runner

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"unicode"
	"unicode/utf8"

	pc "github.com/lanyulei/reborn/backend/kit/provisioncontract"
	"github.com/lanyulei/reborn/backend/kit/secretmask"
)

// 本文件是 OpenTofu 适配器：执行器的命令行、JSON 格式、退出码、文件名只出现在这里。节点的其余部分只认
// kit/provisioncontract 的结构；换一种执行器 = 再写一个这样的文件，不动别处。
//
// 以下行为已用 OpenTofu 1.13 实测：
//   - plan -detailed-exitcode：0 无变更、2 有变更、1 出错；plan -refresh-only 无差异时为 0。
//   - show -json <计划文件>（格式 1.2）：resource_changes[] / resource_drift[] 的 change.actions 为
//     ["create"]、["update"]、["delete"]、["delete","create"]（先销毁后重建）、["create","delete"]（先建后销毁）、
//     ["no-op"]、["read"]；*_sensitive / after_unknown 与取值同形，敏感 / 未知的位置为 true。
//   - apply -json：每行一个 JSON 对象；apply_start / apply_complete / apply_errored 带 hook.resource.addr 与
//     hook.action（替换表现为一次 delete 与一次 create；数据源的读取是 action = read）。销毁的 apply_start 与
//     apply_complete 几乎同时到达——节点拦不住一次销毁，「计划外动作」只能事后发现。
//   - 状态在计划之后变过时，apply 在动手之前报诊断 "Saved plan is stale"。
//   - 写状态失败（重试用尽）时，最终状态留在工作目录的 errored.tfstate。
//   - 覆盖文件（*_override.tf）里的 backend 块整体替换模块自己声明的 backend。
//   - 计划文件带着生成它时的后端配置，apply <计划文件> 用的是那一份而不是工作目录当前的配置；
//     HTTP 后端里留空的属性（null）在每次配置后端时取环境变量 TF_HTTP_ADDRESS / _LOCK_ADDRESS / _UNLOCK_ADDRESS。

const (
	// 写进模块目录的平台文件。
	tofuOverrideFile = "zz_reborn_backend_override.tf"
	// tofuImportFile / tofuRemovedFile 状态操作清单翻成的配置片段：import 块（纳管存量资源）与 removed 块
	// （移出状态而不销毁）。模块自己不许写这两种块——清单由平台核对后下发。
	tofuImportFile  = "zz_reborn_import.tf"
	tofuRemovedFile = "zz_reborn_removed.tf"
	// forgetBatch 一次 state rm 至多带多少个地址。
	forgetBatch = 50
	// tofuWaiverFile 豁免的覆盖文件：给根模块里的资源块补 lifecycle.ignore_changes。
	tofuWaiverFile = "zz_reborn_waivers_override.tf"
	tofuVarsFile   = "platform.auto.tfvars.json"
	// tofuLockFile 模块自带的依赖锁文件：有它就以只读方式初始化（provider 版本与校验和不得偏离）。
	tofuLockFile = ".terraform.lock.hcl"
	// tofuErroredState 状态写入失败后执行器留在工作目录里的最终状态。
	tofuErroredState = "errored.tfstate"
	// 模块目录之外（会话目录下）的文件，以相对工作目录的路径给执行器。
	tofuPlanFile    = "tfplan"
	tofuRefreshFile = "refresh.tfplan"
	tofuCLIConfig   = "cli.tfrc"
	// tofuStaleSummary 计划过期的诊断标题。
	tofuStaleSummary = "Saved plan is stale"
	// maxShowBytes show -json 输出的上限。
	maxShowBytes = 128 << 20
	// maxViolations 上报的静态检查问题条数上限。
	maxViolations = 50
	// deposedMark 变更集里「替换失败后遗留的旧对象」的地址后缀：同一地址上可以同时有当前对象的变化与
	// 遗留对象的销毁，契约要求地址唯一。
	deposedMark = " (deposed "
)

// errTooLarge 执行器的输出超过上限。
var errTooLarge = errors.New("executor output exceeds the size limit")

// invocation 一次执行器命令。
type invocation struct {
	args []string
	// env 执行器自己的开关（任务凭据由会话另行并入）。
	env map[string]string
	// capture 非 nil 时标准输出整段写入它（show -json）；否则逐行交给 onLine，onLine 为 nil 时进日志。
	capture io.Writer
	onLine  func(line []byte)
	// mutates 这条命令会写状态（apply、refresh-only apply、state rm）：它被强杀 / 被信号结束时，执行器来不及写
	// 状态也不留最终状态文件，会话据此在结束上报里标记「状态可能不是最新」。
	mutates bool
}

// runResult 一次命令的结果。
type runResult struct {
	exit int
	// errTail 标准错误的尾部（未掩码），只用于拼失败原因。
	errTail string
	// started 命令确已启动（未启动即被中断、沙箱起不来时为假）。
	started bool
	// killed 命令不是自己退出的：被强制结束、被信号结束、退出码表示信号（> 128，含容器 OOM 的 137），或容器在
	// 客户端退出后还留着、由节点停掉。此时执行器可能没来得及写状态。
	killed bool
}

// runFunc 在沙箱里运行一条命令并等它结束。运行被中断返回 errInterrupted（命令尚未启动时是包着它的
// errNotStarted），沙箱起不来返回 *startError。
type runFunc func(inv invocation) (runResult, error)

// execError 执行器以出错的退出码结束。
type execError struct {
	op     string
	exit   int
	detail string
}

func (e *execError) Error() string {
	if e.detail == "" {
		return fmt.Sprintf("%s failed (exit code %d)", e.op, e.exit)
	}
	return fmt.Sprintf("%s failed (exit code %d): %s", e.op, e.exit, e.detail)
}

// tofu OpenTofu 适配器。非并发安全：一次运行一个实例，命令顺序执行。
type tofu struct {
	run  runFunc
	logf func(line string)
	// mask 变更集属性的掩码：只含敏感变量取值（见 variableSecrets），计划与执行两次相同。
	mask   *secretmask.Masker
	mirror string
	// stateURL 状态后端地址（本机转发口）；lockfile 模块自带依赖锁文件。均由 layout 记下。
	stateURL string
	lockfile bool
	// parallelism 平台下发的单次运行并发度（引擎配置；0 或等于执行器缺省值时不下发 -parallelism）。
	parallelism int32
	// waivers 正在生效的豁免（layout 记下；覆盖文件通不过校验时由会话清空）。
	waivers []pc.Waiver
	// stackless 不属于栈的运行（模板校验）：没有状态后端，初始化时不配置后端。
	stackless bool
	// gate 进入「缓冲并解码执行器的大段 JSON 输出」阶段之前取节点级的名额（由会话给出；nil = 不限）。
	// 返回的 release 必须调用；等待期间运行被中断返回 errInterrupted。
	gate func() (release func(), err error)
}

func newTofu(run runFunc, logf func(string), mask *secretmask.Masker, mirror string, parallelism int32) *tofu {
	return &tofu{run: run, logf: logf, mask: mask, mirror: mirror, parallelism: parallelism}
}

// parallelismArgs 计划与执行命令的并发度参数：平台下发了 1 到 64 之间、且不等于执行器缺省值的并发度才带
// -parallelism（缺省值就是执行器自己的，带了也一样）。同一云账号限流频繁时调低云账号的并发上限，不要调高它。
func (t *tofu) parallelismArgs() []string {
	if t.parallelism < 1 || t.parallelism > 64 || t.parallelism == pc.DefaultParallelism {
		return nil
	}
	return []string{"-parallelism=" + strconv.Itoa(int(t.parallelism))}
}

// planFilePath 计划文件在会话目录下的位置。
func (t *tofu) planFilePath(sessionDir string) string {
	return filepath.Join(sessionDir, tofuPlanFile)
}

// finalStateRel 状态写入失败后最终状态相对会话目录的路径。
func (t *tofu) finalStateRel() string {
	return filepath.Join(moduleDirName, tofuErroredState)
}

// finalStatePath 状态写入失败后最终状态在会话目录下的位置。
func (t *tofu) finalStatePath(sessionDir string) string {
	return filepath.Join(sessionDir, t.finalStateRel())
}

// checkTask 拒绝会让平台失去对状态、变量或执行器行为控制的任务内容：
//   - 模块根目录的覆盖文件（可以把状态后端改走，状态就不经平台了）、变量取值文件（可以盖过平台给的变量，
//     包括平台注入的标签）、状态文件、与平台文件重名的文件、.terraform 目录下的任何东西；
//   - 以 TF_ / TOFU_ 开头的环境变量（TF_CLI_ARGS 能给每条命令塞参数，TF_VAR_ 能绕过变量）。
func (t *tofu) checkTask(files map[string]string, env map[string]string) error {
	for p := range files {
		if p == ".terraform" || strings.HasPrefix(p, ".terraform/") {
			return fmt.Errorf("module file %q is not allowed: the executor's data directory is managed by the platform", p)
		}
		if strings.Contains(p, "/") {
			continue // 子目录里的文件影响不到根模块的后端与变量
		}
		if tofuReservedRootFile(p) {
			return fmt.Errorf("module file %q is not allowed: override files, variable value files and state files are managed by the platform", p)
		}
	}
	for name := range env {
		if up := strings.ToUpper(name); strings.HasPrefix(up, "TF_") || strings.HasPrefix(up, "TOFU_") {
			return fmt.Errorf("task env name %q is not allowed", name)
		}
	}
	return nil
}

// tofuReservedRootFile 报告模块根目录的文件名是否由平台保留。
func tofuReservedRootFile(name string) bool {
	switch name {
	case tofuOverrideFile, tofuVarsFile, tofuErroredState, tofuImportFile, tofuRemovedFile,
		"terraform.tfvars", "terraform.tfvars.json", "terraform.tfstate", "terraform.tfstate.backup",
		".terraformrc", "terraform.rc", ".tofurc", "tofu.rc":
		return true
	}
	for _, ext := range []string{".tf", ".tofu", ".tf.json", ".tofu.json"} {
		if base, ok := strings.CutSuffix(name, ext); ok && (base == "override" || strings.HasSuffix(base, "_override")) {
			return true
		}
	}
	return strings.HasSuffix(name, ".auto.tfvars") || strings.HasSuffix(name, ".auto.tfvars.json")
}

// tofuOverride 覆盖文件的内容：把状态后端换成 HTTP 后端，地址留空，由环境变量给出（见 env）。
// 地址不能写在这里——计划文件会把后端配置原样带上，执行时用的是计划文件里的那份；计划与执行是两次运行，
// 各有各的转发口（端口与随机路径都不同），写死的地址到执行时已经失效。留空的属性在计划文件里是 null，
// 执行器每次配置后端时再从环境变量取值（实测）。
const tofuOverride = "terraform {\n  backend \"http\" {}\n}\n"

// layout 平台要写的文件：moduleFiles 写进模块目录（变量取值、把状态后端换成 HTTP 后端的覆盖文件、状态操作
// 清单翻成的 import / removed 块），sessionFiles 写进会话目录（provider 安装配置）。同时记下状态后端地址与
// 模块是否自带依赖锁文件。模板校验运行不属于栈：没有变量取值与状态后端。
func (t *tofu) layout(task *pc.Task, stateURL string) (moduleFiles, sessionFiles map[string][]byte, err error) {
	_, t.lockfile = task.Files[tofuLockFile]
	t.stateURL = stateURL
	t.stackless = !pc.RunNeedsStack(task.Kind)
	moduleFiles = map[string][]byte{}
	if !t.stackless {
		vars := task.Variables
		if vars == nil {
			vars = map[string]json.RawMessage{}
		}
		varsJSON, err := json.Marshal(vars)
		if err != nil {
			return nil, nil, fmt.Errorf("encode variables: %w", err)
		}
		moduleFiles[tofuVarsFile] = varsJSON
		moduleFiles[tofuOverrideFile] = []byte(tofuOverride)
	}
	if waivers := task.Waivers; len(waivers) > 0 {
		// 引擎下发的豁免已经规范化；这里再校验一遍——地址与属性名会原样写进配置文件，只接受标识符字符。
		if waivers, err = pc.NormalizeWaivers(waivers); err != nil {
			return nil, nil, fmt.Errorf("waivers: %w", err)
		}
		moduleFiles[tofuWaiverFile] = waiverOverride(waivers)
		t.waivers = waivers
	}
	if imports, forgets, err := stateOpsFiles(task.Imports, task.Forgets); err != nil {
		return nil, nil, err
	} else {
		if imports != nil {
			moduleFiles[tofuImportFile] = imports
		}
		if forgets != nil {
			moduleFiles[tofuRemovedFile] = forgets
		}
	}
	sessionFiles = map[string][]byte{}
	if t.mirror != "" {
		// 只从文件系统镜像安装 provider，不访问外网。镜像路径已由配置校验（不含引号、反斜杠、模板标记）。
		sessionFiles[tofuCLIConfig] = []byte(fmt.Sprintf(
			"provider_installation {\n  filesystem_mirror {\n    path    = %q\n    include = [\"*/*/*\"]\n  }\n  direct {\n    exclude = [\"*/*/*\"]\n  }\n}\n", t.mirror))
	}
	return moduleFiles, sessionFiles, nil
}

// stateOpsFiles 把状态操作清单翻成配置片段。清单在引擎侧已规范化；地址与云上标识会原样写进配置，这里再按
// 契约的字符规则核对一遍，一条不合格整份不写（任务失败，不带着半份清单去计划）。
func stateOpsFiles(imports []pc.ImportSpec, forgets []string) (importFile, removedFile []byte, err error) {
	ops := make([]pc.StateOp, 0, len(imports)+len(forgets))
	for _, imp := range imports {
		ops = append(ops, pc.StateOp{Kind: pc.OpImport, Address: imp.Address, ExternalID: imp.ID})
	}
	for _, addr := range forgets {
		ops = append(ops, pc.StateOp{Kind: pc.OpForget, Address: addr})
	}
	ops, err = pc.NormalizeStateOps(ops)
	if err != nil {
		return nil, nil, fmt.Errorf("state operations: %w", err)
	}
	if len(ops) > 0 {
		var importsBuf, removedBuf strings.Builder
		importsBuf.WriteString("# 由平台生成：要纳管的存量资源（状态操作清单）。\n")
		removedBuf.WriteString("# 由平台生成：要移出状态而不销毁的资源（状态操作清单）。\n")
		for _, op := range ops {
			switch op.Kind {
			case pc.OpImport:
				// 清单已规范化（地址是根模块里的实例地址、标识不含配置语法字符）；标识再按字符串字面量转义。
				fmt.Fprintf(&importsBuf, "import {\n  to = %s\n  id = %s\n}\n", op.Address, strconv.Quote(op.ExternalID))
			case pc.OpForget:
				fmt.Fprintf(&removedBuf, "removed {\n  from = %s\n  lifecycle {\n    destroy = false\n  }\n}\n", op.Address)
			}
		}
		if importsBuf.Len() > len("# 由平台生成：要纳管的存量资源（状态操作清单）。\n") {
			importFile = []byte(importsBuf.String())
		}
		if removedBuf.Len() > len("# 由平台生成：要移出状态而不销毁的资源（状态操作清单）。\n") {
			removedFile = []byte(removedBuf.String())
		}
	}
	return importFile, removedFile, nil
}

// waiverOverride 豁免的覆盖文件内容：每条豁免一个资源块，只有 lifecycle.ignore_changes。执行器把覆盖文件里的
// lifecycle 逐个参数并进原资源块（实测）；资源不在根模块里、属性不在 provider 的 schema 里都会让配置加载失败，
// 所以会话在初始化之后要校验一遍，通不过就丢弃豁免（见 session.initExecutor）。
// 入参须已经 NormalizeWaivers：类型、名称、属性名都只含标识符字符。
func waiverOverride(waivers []pc.Waiver) []byte {
	var b strings.Builder
	b.WriteString("# 由平台生成：栈上登记的豁免（允许带外修改的属性）。\n")
	for _, w := range waivers {
		typ, name, _ := strings.Cut(w.Address, ".")
		fmt.Fprintf(&b, "resource %q %q {\n  lifecycle {\n    ignore_changes = [%s]\n  }\n}\n", typ, name, strings.Join(w.Attributes, ", "))
	}
	return []byte(b.String())
}

// env 执行器自己的开关与状态后端地址（读、写、加锁、解锁都指向本机转发口）。
func (t *tofu) env() map[string]string {
	env := map[string]string{
		"TF_IN_AUTOMATION": "1", "TF_INPUT": "0",
		"TF_HTTP_ADDRESS": t.stateURL, "TF_HTTP_LOCK_ADDRESS": t.stateURL, "TF_HTTP_UNLOCK_ADDRESS": t.stateURL,
	}
	if t.mirror != "" {
		env["TF_CLI_CONFIG_FILE"] = "../" + tofuCLIConfig
	}
	return env
}

// exec 运行一条输出进日志的命令。
func (t *tofu) exec(onLine func([]byte), args ...string) (runResult, error) {
	t.logf("==> " + strings.Join(args, " "))
	return t.run(invocation{args: args, env: t.env(), onLine: onLine})
}

// execMutating 同 exec，用于会写状态的命令。
func (t *tofu) execMutating(onLine func([]byte), args ...string) (runResult, error) {
	t.logf("==> " + strings.Join(args, " "))
	return t.run(invocation{args: args, env: t.env(), onLine: onLine, mutates: true})
}

// enter 取大对象阶段的名额；没有配置名额时直接放行。
func (t *tofu) enter() (release func(), err error) {
	if t.gate == nil {
		return func() {}, nil
	}
	return t.gate()
}

// failed 由出错的命令结果构造错误。
func failed(op string, res runResult) error {
	return &execError{op: op, exit: res.exit, detail: strings.TrimSpace(res.errTail)}
}

// init 初始化工作目录（装 provider、配置状态后端）。
func (t *tofu) init() error {
	args := []string{"init", "-input=false", "-no-color"}
	if t.stackless {
		// 模板校验没有状态后端：不配置后端，也不要求后端的地址（HTTP 后端的地址留空时 init 会报必填）。
		args = append(args, "-backend=false")
	}
	if t.lockfile {
		args = append(args, "-lockfile=readonly")
	}
	res, err := t.exec(nil, args...)
	if err != nil {
		return err
	}
	if res.exit != 0 {
		return failed("init", res)
	}
	return nil
}

// check 模板校验：validate -json，返回读到的诊断（错误在前，至多 MaxDiagnostics 条）。执行器自己没能跑起来
// （配置读不出、输出不是合法 JSON）返回错误；配置有错不算错误，体现在诊断里。需要先 init（要 provider 的 schema）。
func (t *tofu) check() ([]pc.Diagnostic, error) {
	release, err := t.enter()
	if err != nil {
		return nil, err
	}
	defer release()
	buf := &limitedBuffer{limit: maxShowBytes}
	t.logf("==> validate -json")
	res, err := t.run(invocation{args: []string{"validate", "-json", "-no-color"}, env: t.env(), capture: buf})
	if err != nil {
		return nil, err
	}
	if buf.overflow {
		return nil, fmt.Errorf("validate: %w", errTooLarge)
	}
	var out struct {
		Valid       bool `json:"valid"`
		Diagnostics []struct {
			Severity string `json:"severity"`
			Summary  string `json:"summary"`
			Detail   string `json:"detail"`
			// Range 诊断所在的位置（执行器的整体报错没有位置，取零值）；文件是相对工作目录的路径。
			Range struct {
				Filename string `json:"filename"`
				Start    struct {
					Line   int32 `json:"line"`
					Column int32 `json:"column"`
				} `json:"start"`
			} `json:"range"`
		} `json:"diagnostics"`
	}
	if err := json.Unmarshal(buf.Bytes(), &out); err != nil {
		if res.exit != 0 {
			return nil, failed("validate", res)
		}
		return nil, fmt.Errorf("validate: malformed json: %w", err)
	}
	diags := make([]pc.Diagnostic, 0, len(out.Diagnostics))
	for _, d := range out.Diagnostics {
		diags = append(diags, pc.Diagnostic{
			Severity: d.Severity, Summary: truncate(d.Summary, pc.MaxErrorLen), Detail: truncate(d.Detail, pc.MaxErrorLen),
			File: moduleRelativePath(d.Range.Filename), Line: d.Range.Start.Line, Column: d.Range.Start.Column,
		})
	}
	// 错误在前；同级保持执行器给出的顺序（稳定排序）。
	slices.SortStableFunc(diags, func(a, b pc.Diagnostic) int {
		if (a.Severity == "error") != (b.Severity == "error") {
			if a.Severity == "error" {
				return -1
			}
			return 1
		}
		return 0
	})
	if len(diags) > pc.MaxDiagnostics {
		diags = diags[:pc.MaxDiagnostics]
	}
	return diags, nil
}

// moduleRelativePath 诊断所在文件的相对路径：执行器给的是相对工作目录的路径；万一带了会话目录前缀，去掉它
// （页面只显示模块内的路径，不泄露节点上的目录）。
func moduleRelativePath(name string) string {
	name = strings.TrimSpace(name)
	if i := strings.LastIndex(name, "/"+moduleDirName+"/"); i >= 0 {
		return name[i+len("/"+moduleDirName+"/"):]
	}
	return name
}

// stateAddresses 列出状态里的资源地址（tofu state list）。只有属于栈的运行有状态后端。
func (t *tofu) stateAddresses() ([]string, error) {
	buf := &limitedBuffer{limit: maxShowBytes}
	t.logf("==> state list")
	res, err := t.run(invocation{args: []string{"state", "list", "-no-color"}, env: t.env(), capture: buf})
	if err != nil {
		return nil, err
	}
	if res.exit != 0 {
		return nil, failed("state list", res)
	}
	var out []string
	for line := range strings.SplitSeq(buf.String(), "\n") {
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}
		if !tofuStateAddress(line) {
			return nil, fmt.Errorf("state list: %q is not a resource address the platform can handle", truncate(line, 128))
		}
		out = append(out, line)
	}
	return out, nil
}

// maxStateAddressLen 状态里一个资源地址的长度上限。
const maxStateAddressLen = 1024

// tofuStateAddress 报告 state list 的一行是否可以作为参数交给 state rm。地址只经参数数组传给执行器、不过 shell、
// 不写进配置文件，所以这里比契约的 ValidResourceAddress 宽（那个只收小写与一层下标，状态里合法的
// aws_instance.Web、module.a.module.b.x.y["k"] 过不了）：不以 - 开头（否则被当成选项）、合法 UTF-8、不含控制
// 字符与换行；引号外只许字母、数字与 _ - . [ ]（不许空白），引号里（for_each 的字符串键）任何非控制字符都行，
// 引号必须成对。
func tofuStateAddress(a string) bool {
	if a == "" || len(a) > maxStateAddressLen || a[0] == '-' || !utf8.ValidString(a) {
		return false
	}
	inKey, escaped := false, false
	for _, r := range a {
		switch {
		case unicode.IsControl(r):
			return false
		case inKey:
			switch {
			case escaped:
				escaped = false
			case r == '\\':
				escaped = true
			case r == '"':
				inKey = false
			}
		case r == '"':
			inKey = true
		case r == '_', r == '-', r == '.', r == '[', r == ']',
			r >= 'a' && r <= 'z', r >= 'A' && r <= 'Z', r >= '0' && r <= '9':
		default:
			return false
		}
	}
	return !inKey
}

// forget 把这些地址移出状态而不销毁（tofu state rm）：只写状态，不调用任何云接口。分批执行，每批至多
// forgetBatch 个地址。地址来自状态文件，经 tofuStateAddress 核对后才作为参数交给执行器。
func (t *tofu) forget(addresses []string) error {
	for start := 0; start < len(addresses); start += forgetBatch {
		end := min(start+forgetBatch, len(addresses))
		args := make([]string, 0, end-start+5)
		args = append(args, "state", "rm", "-no-color")
		for _, addr := range addresses[start:end] {
			// 参数数组直接交给执行器、不过 shell；以 - 开头的串会被当成选项，状态里不该有这样的地址。
			if strings.HasPrefix(addr, "-") {
				return fmt.Errorf("forget: %q is not a resource address", truncate(addr, 128))
			}
			args = append(args, addr)
		}
		t.logf("==> state rm " + strconv.Itoa(end-start) + " resource(s)")
		res, err := t.run(invocation{args: args, env: t.env(), mutates: true})
		if err != nil {
			if start > 0 && errors.Is(err, errNotStarted) {
				// 前面的批次已经改过状态：这一批没启动不等于整个迁出没动手。
				return errInterrupted
			}
			return err
		}
		if res.exit != 0 {
			return failed("state rm", res)
		}
	}
	return nil
}

// validate 校验配置（需要 provider 的 schema，所以在 init 之后）。只在带豁免时调用。
func (t *tofu) validate() error {
	res, err := t.exec(nil, "validate", "-no-color")
	if err != nil {
		return err
	}
	if res.exit != 0 {
		return failed("validate", res)
	}
	return nil
}

// planView 从一份计划文件导出的内容。
type planView struct {
	// changes 计划要做的变更（已打码、已规范化）；drift 生成计划时发现的实际与状态的差异。
	changes *pc.ChangeSet
	drift   *pc.ChangeSet
	// violations 静态检查不通过的原因。
	violations []string
}

// drift 只读核对：刷新实际值，与状态比较。返回差异（没有差异时为空的变更集）与静态检查问题。
// 仅输出值不同不算差异。
func (t *tofu) drift(allowed []string) (*pc.ChangeSet, []string, error) {
	res, err := t.exec(nil, append([]string{
		"plan", "-refresh-only", "-detailed-exitcode", "-input=false", "-no-color",
		"-out=../" + tofuRefreshFile,
	}, t.parallelismArgs()...)...)
	if err != nil {
		return nil, nil, err
	}
	switch res.exit {
	case 0:
		return &pc.ChangeSet{}, nil, nil
	case 2:
	default:
		return nil, nil, failed("refresh", res)
	}
	view, err := t.inspect("../"+tofuRefreshFile, allowed)
	if err != nil {
		return nil, nil, err
	}
	return view.drift, view.violations, nil
}

// plan 生成变更计划（destroy 为整栈销毁），写到计划文件。changed 报告是否有变更。
func (t *tofu) plan(destroy bool) (changed bool, err error) {
	args := []string{"plan", "-detailed-exitcode", "-input=false", "-no-color", "-out=../" + tofuPlanFile}
	if destroy {
		args = append(args, "-destroy")
	}
	args = append(args, t.parallelismArgs()...)
	res, err := t.exec(nil, args...)
	if err != nil {
		return false, err
	}
	switch res.exit {
	case 0:
		return false, nil
	case 2:
		return true, nil
	}
	return false, failed("plan", res)
}

// inspectPlan 导出计划文件里的变更集、差异与静态检查问题。计划时与执行前各调一次，结果必须相同。
func (t *tofu) inspectPlan(allowed []string) (*planView, error) {
	return t.inspect("../"+tofuPlanFile, allowed)
}

// inspect 读出并解码 show -json：输出缓冲至多 maxShowBytes，解码后的树还要再占一份，所以整个阶段受节点级
// 名额约束（见 gate），同一节点上同时处在这一阶段的会话数有上限。
func (t *tofu) inspect(planRel string, allowed []string) (*planView, error) {
	release, err := t.enter()
	if err != nil {
		return nil, err
	}
	defer release()
	buf := &limitedBuffer{limit: maxShowBytes}
	t.logf("==> show -json " + filepath.Base(planRel))
	res, err := t.run(invocation{args: []string{"show", "-json", "-no-color", planRel}, env: t.env(), capture: buf})
	if err != nil {
		return nil, err
	}
	if res.exit != 0 {
		return nil, failed("show", res)
	}
	if buf.overflow {
		return nil, fmt.Errorf("show: %w", errTooLarge)
	}
	view, err := tofuParsePlan(buf.Bytes(), allowed, t.mask)
	if err != nil {
		return nil, err
	}
	// 已豁免的属性不算差异（只在这一处过滤：只读核对与计划文件里的差异都从这里出去）。
	view.drift = pc.ApplyWaivers(view.drift, t.waivers)
	return view, nil
}

// applyOutcome 一次执行的结果。
type applyOutcome struct {
	exit int
	// started 是否有资源已经开始动手；stale 执行器在动手之前认定计划已过期。
	started bool
	stale   bool
	// failures 失败的资源及原因；errText 不属于某个资源的错误。均未掩码。
	failures []pc.ResourceFailure
	errText  string
	// counts 已完成的资源数（按已批准变更集里的动作分类）。
	counts pc.Counts
}

// applySink 执行过程中的回调。
type applySink struct {
	// event 一条资源级进度（message 未掩码）。
	event func(address, action, phase, message string)
	// violate 出现已批准变更集不允许的动作：调用方应立即向执行器发中断。
	violate func(detail string)
}

// apply 执行计划文件。approved 是已批准的变更集：执行中出现它不允许的动作即回调 violate。
func (t *tofu) apply(approved *pc.ChangeSet, sink applySink) (applyOutcome, error) {
	st := newTofuStream(tofuAllowedActions(approved), t.logf, sink)
	res, err := t.execMutating(st.line, append([]string{"apply", "-json", "-input=false", "../" + tofuPlanFile}, t.parallelismArgs()...)...)
	out := st.outcome(approved)
	out.exit = res.exit
	if err == nil && res.exit == 0 {
		// 导入与移出不调用云接口，执行器不为它们发资源事件（实测）：执行成功即全部完成，按计划计数。
		for i := range approved.Resources {
			switch approved.Resources[i].Action {
			case pc.ActionImport:
				out.counts.Import++
			case pc.ActionForget:
				out.counts.Forget++
			}
		}
	}
	return out, err
}

// sync 状态跟随实际：把实际值写进状态，不改任何云上资源。出现任何资源动作都算计划外。
func (t *tofu) sync(sink applySink) (applyOutcome, error) {
	st := newTofuStream(map[string][]string{}, t.logf, sink)
	res, err := t.execMutating(st.line, "apply", "-refresh-only", "-auto-approve", "-json", "-input=false")
	out := st.outcome(nil)
	out.exit = res.exit
	return out, err
}

// ---------------------------------------------------------------------------
// show -json 的格式与翻译
// ---------------------------------------------------------------------------

type tofuPlan struct {
	ResourceChanges []tofuResourceChange        `json:"resource_changes"`
	ResourceDrift   []tofuResourceChange        `json:"resource_drift"`
	OutputChanges   map[string]tofuOutputChange `json:"output_changes"`
	Configuration   struct {
		ProviderConfig map[string]struct {
			FullName string `json:"full_name"`
		} `json:"provider_config"`
		RootModule tofuModule `json:"root_module"`
	} `json:"configuration"`
	Errored bool `json:"errored"`
}

type tofuResourceChange struct {
	Address      string `json:"address"`
	Mode         string `json:"mode"`
	Type         string `json:"type"`
	ProviderName string `json:"provider_name"`
	Deposed      string `json:"deposed"`
	// PreviousAddress 资源经 moved 块改了地址时的旧地址。
	PreviousAddress string     `json:"previous_address"`
	Change          tofuChange `json:"change"`
}

type tofuChange struct {
	Actions []string `json:"actions"`
	// Importing 资源经 import 块导入进状态时非空。
	Importing       json.RawMessage     `json:"importing"`
	Before          json.RawMessage     `json:"before"`
	After           json.RawMessage     `json:"after"`
	AfterUnknown    json.RawMessage     `json:"after_unknown"`
	BeforeSensitive json.RawMessage     `json:"before_sensitive"`
	AfterSensitive  json.RawMessage     `json:"after_sensitive"`
	ReplacePaths    [][]json.RawMessage `json:"replace_paths"`
}

type tofuOutputChange struct {
	Actions         []string        `json:"actions"`
	BeforeSensitive json.RawMessage `json:"before_sensitive"`
	AfterSensitive  json.RawMessage `json:"after_sensitive"`
}

type tofuModule struct {
	Resources []struct {
		Address      string `json:"address"`
		Mode         string `json:"mode"`
		Type         string `json:"type"`
		Provisioners []struct {
			Type string `json:"type"`
		} `json:"provisioners"`
		// Expressions 各顶层属性的表达式：对象（references / constant_value）或嵌套块的数组。
		Expressions map[string]json.RawMessage `json:"expressions"`
	} `json:"resources"`
	ModuleCalls map[string]struct {
		Source string      `json:"source"`
		Module *tofuModule `json:"module"`
	} `json:"module_calls"`
}

// tofuParsePlan 解析 show -json 的输出并翻译成中性结构。结果只取决于输入、允许清单与凭据集合。
func tofuParsePlan(data []byte, allowed []string, mask *secretmask.Masker) (*planView, error) {
	var p tofuPlan
	if err := json.Unmarshal(data, &p); err != nil {
		return nil, fmt.Errorf("show: malformed plan json: %w", err)
	}
	if p.Errored {
		return nil, errors.New("show: the plan file records a failed plan")
	}
	view := &planView{violations: tofuStaticChecks(&p, allowed)}
	var bad []string
	var err error
	if view.changes, bad, err = tofuTranslate(p.ResourceChanges, false, mask); err != nil {
		return nil, err
	}
	view.violations = append(view.violations, bad...)
	if view.drift, bad, err = tofuTranslate(p.ResourceDrift, true, mask); err != nil {
		return nil, err
	}
	view.violations = append(view.violations, bad...)
	tofuAnnotateConfig(view.drift, &p.Configuration.RootModule)
	for name, oc := range p.OutputChanges {
		action, _, ok := tofuAction(oc.Actions)
		if !ok {
			continue // 没有变化
		}
		view.changes.Outputs = append(view.changes.Outputs, pc.OutputChange{
			Name: name, Action: action, Sensitive: jsonTrue(oc.BeforeSensitive) || jsonTrue(oc.AfterSensitive),
		})
	}
	if err := view.changes.Normalize(); err != nil {
		return nil, err
	}
	if err := view.drift.Normalize(); err != nil {
		return nil, err
	}
	slices.Sort(view.violations)
	view.violations = slices.Compact(view.violations)
	if len(view.violations) > maxViolations {
		view.violations = view.violations[:maxViolations]
	}
	for i, v := range view.violations {
		view.violations[i] = truncate(mask.Mask(v), 300)
	}
	return view, nil
}

func jsonTrue(raw json.RawMessage) bool { return string(bytes.TrimSpace(raw)) == "true" }

// tofuAction 把执行器的动作序列翻译成契约里的动作。ok 为 false 表示没有变化（no-op、read）或不认识的动作
// （由调用方区分）。
func tofuAction(actions []string) (action string, createBeforeDestroy, ok bool) {
	switch strings.Join(actions, ",") {
	case "create":
		return pc.ActionCreate, false, true
	case "update":
		return pc.ActionUpdate, false, true
	case "delete":
		return pc.ActionDelete, false, true
	case "delete,create":
		return pc.ActionReplace, false, true
	case "create,delete":
		return pc.ActionReplace, true, true
	}
	return "", false, false
}

// tofuNoChange 报告动作序列是否表示「没有变化」。
func tofuNoChange(actions []string) bool {
	s := strings.Join(actions, ",")
	return s == "no-op" || s == "read" || s == ""
}

// tofuTranslate 把 resource_changes / resource_drift 翻译成变更集：只留受管资源里有变化的；敏感标记的值、
// 键名像凭据的值、任务凭据打码；执行后才知道的值置 null 并列在 Unknown。不认识的动作（如 forget——从状态里
// 移除而不销毁）不翻译，作为静态检查问题返回：平台解释不了的状态变化不放行。
//
// 改地址（moved 声明）：计划变更里，只改地址的翻成 pc.ActionMove，改地址同时有别的变化的照常翻译并带上原地址——
// 引擎核对执行后的状态时据此放行「原地址消失、新地址出现」。差异（drift 为真）里不理会改地址：只刷新的计划也会
// 列出待改的地址，那不是云上的变化。
func tofuTranslate(rcs []tofuResourceChange, drift bool, mask *secretmask.Masker) (*pc.ChangeSet, []string, error) {
	cs := &pc.ChangeSet{Resources: []pc.ResourceChange{}}
	var violations []string
	for i := range rcs {
		rc := &rcs[i]
		if rc.Mode != "managed" {
			continue
		}
		attributes := func(out *pc.ResourceChange) error {
			before, err := tofuValue(rc.Change.Before, rc.Change.BeforeSensitive)
			if err != nil {
				return fmt.Errorf("resource %s: before: %w", rc.Address, err)
			}
			after, err := tofuValue(rc.Change.After, rc.Change.AfterSensitive)
			if err != nil {
				return fmt.Errorf("resource %s: after: %w", rc.Address, err)
			}
			if unknown, err := decodeJSON(rc.Change.AfterUnknown); err != nil {
				return fmt.Errorf("resource %s: after_unknown: %w", rc.Address, err)
			} else if unknown != nil {
				after = tofuMarkUnknown(after, unknown, "", &out.Unknown)
			}
			if m, ok := before.(map[string]any); ok {
				if id, ok := m["id"].(string); ok && id != sensitiveText {
					out.ExternalID = mask.Mask(id)
				}
			}
			if out.Before, err = encodeMasked(before, mask); err != nil {
				return fmt.Errorf("resource %s: before: %w", rc.Address, err)
			}
			if out.After, err = encodeMasked(after, mask); err != nil {
				return fmt.Errorf("resource %s: after: %w", rc.Address, err)
			}
			return nil
		}
		// 导入（平台下发的状态操作清单翻成的 import 块）：把云上已有的资源记进状态，不改云上资源。实测（OpenTofu
		// 1.13）声明与实际一致时动作是 no-op、不一致时是 update，两者都带 importing；别的组合执行器给不出来。
		// 不一致的照样翻出来（ImportDrift，前后值都带）：由 core 的守卫拦下并让人看到差在哪里。
		if tofuPresent(rc.Change.Importing) {
			actions := strings.Join(rc.Change.Actions, ",")
			if drift || (actions != "no-op" && actions != "update") {
				violations = append(violations, fmt.Sprintf("resource %s: unsupported import action %v", rc.Address, rc.Change.Actions))
				continue
			}
			out := pc.ResourceChange{
				Address: rc.Address, Type: rc.Type, Provider: rc.ProviderName, Action: pc.ActionImport, ImportDrift: actions == "update",
			}
			if err := attributes(&out); err != nil {
				return nil, nil, err
			}
			cs.Resources = append(cs.Resources, out)
			continue
		}
		// 移出（平台下发的状态操作清单翻成的 removed 块，不销毁）：资源离开状态，云上不动。
		if strings.Join(rc.Change.Actions, ",") == "forget" {
			if drift {
				violations = append(violations, fmt.Sprintf("resource %s: unexpected forget in the drift", rc.Address))
				continue
			}
			out := pc.ResourceChange{Address: rc.Address, Type: rc.Type, Provider: rc.ProviderName, Action: pc.ActionForget}
			if err := attributes(&out); err != nil {
				return nil, nil, err
			}
			out.Unknown, out.After = nil, nil
			cs.Resources = append(cs.Resources, out)
			continue
		}
		moved := !drift && rc.PreviousAddress != "" && rc.PreviousAddress != rc.Address
		action, cbd, ok := tofuAction(rc.Change.Actions)
		switch {
		case ok:
		case !tofuNoChange(rc.Change.Actions):
			violations = append(violations, fmt.Sprintf("resource %s: unsupported action %v", rc.Address, rc.Change.Actions))
			continue
		case !moved:
			continue
		default:
			action = pc.ActionMove
		}
		if moved && (action == pc.ActionCreate || rc.Deposed != "") {
			// 执行器不会给出这种组合；出现了就是平台解释不了的状态变化。
			violations = append(violations, fmt.Sprintf("resource %s: unsupported move from %s", rc.Address, rc.PreviousAddress))
			continue
		}
		out := pc.ResourceChange{
			Address: rc.Address, Type: rc.Type, Provider: rc.ProviderName,
			Action: action, CreateBeforeDestroy: cbd,
		}
		if moved {
			out.PreviousAddress = rc.PreviousAddress
		}
		if rc.Deposed != "" {
			out.Address += deposedMark + rc.Deposed + ")"
		}
		for _, steps := range rc.Change.ReplacePaths {
			if p := tofuPath(steps); p != "" {
				out.ReplacePaths = append(out.ReplacePaths, p)
			}
		}
		before, err := tofuValue(rc.Change.Before, rc.Change.BeforeSensitive)
		if err != nil {
			return nil, nil, fmt.Errorf("resource %s: before: %w", rc.Address, err)
		}
		after, err := tofuValue(rc.Change.After, rc.Change.AfterSensitive)
		if err != nil {
			return nil, nil, fmt.Errorf("resource %s: after: %w", rc.Address, err)
		}
		if unknown, err := decodeJSON(rc.Change.AfterUnknown); err != nil {
			return nil, nil, fmt.Errorf("resource %s: after_unknown: %w", rc.Address, err)
		} else if unknown != nil {
			after = tofuMarkUnknown(after, unknown, "", &out.Unknown)
		}
		if m, ok := before.(map[string]any); ok {
			if id, ok := m["id"].(string); ok && id != sensitiveText {
				out.ExternalID = mask.Mask(id)
			}
		}
		if action == pc.ActionMove {
			// 只改地址：属性没有变化，不带前后值（审批人要看的只是「从哪改到哪」）。
			cs.Resources = append(cs.Resources, out)
			continue
		}
		if out.Before, err = encodeMasked(before, mask); err != nil {
			return nil, nil, fmt.Errorf("resource %s: before: %w", rc.Address, err)
		}
		if out.After, err = encodeMasked(after, mask); err != nil {
			return nil, nil, fmt.Errorf("resource %s: after: %w", rc.Address, err)
		}
		cs.Resources = append(cs.Resources, out)
	}
	return cs, violations, nil
}

// decodeJSON 把一段 JSON 解成值树；数字保持原文（json.Number），不经 float64。空输入与 null 返回 nil。
func decodeJSON(raw json.RawMessage) (any, error) {
	if len(bytes.TrimSpace(raw)) == 0 {
		return nil, nil
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	var v any // 资源属性的结构由 provider 决定，只在适配器里过一次，出去是 RawMessage
	if err := dec.Decode(&v); err != nil {
		return nil, err
	}
	return v, nil
}

// tofuPresent 一个可选的 JSON 字段是否有值（不是缺省、不是 null）。
func tofuPresent(raw json.RawMessage) bool {
	v := bytes.TrimSpace(raw)
	return len(v) > 0 && !bytes.Equal(v, []byte("null"))
}

// encodeMasked 打码后编码；nil 值不输出（契约里 before / after 为空即省略）。
func encodeMasked(v any, mask *secretmask.Masker) (json.RawMessage, error) {
	if v == nil {
		return nil, nil
	}
	return json.Marshal(maskTree(v, mask, false))
}

// tofuValue 解出属性值，并按与它同形的敏感标记把敏感位置换成 sensitiveText。
func tofuValue(raw, sensitive json.RawMessage) (any, error) {
	v, err := decodeJSON(raw)
	if err != nil {
		return nil, err
	}
	marks, err := decodeJSON(sensitive)
	if err != nil {
		return nil, err
	}
	return tofuRedact(v, marks), nil
}

// tofuRedact 沿着敏感标记（true = 这里整个敏感；对象 / 数组 = 往下看）改写取值。null 保持 null。
func tofuRedact(v, marks any) any {
	switch m := marks.(type) {
	case bool:
		if m && v != nil {
			return sensitiveText
		}
	case map[string]any:
		if vm, ok := v.(map[string]any); ok {
			for k, sub := range m {
				if child, ok := vm[k]; ok {
					vm[k] = tofuRedact(child, sub)
				}
			}
		}
	case []any:
		if va, ok := v.([]any); ok {
			for i := 0; i < len(m) && i < len(va); i++ {
				va[i] = tofuRedact(va[i], m[i])
			}
		}
	}
	return v
}

// tofuMarkUnknown 沿着未知标记把「执行后才知道」的位置置为 null，并把点分路径记进 paths。
func tofuMarkUnknown(v, marks any, prefix string, paths *[]string) any {
	switch m := marks.(type) {
	case bool:
		if m {
			if prefix != "" {
				*paths = append(*paths, prefix)
			}
			return nil
		}
	case map[string]any:
		vm, ok := v.(map[string]any)
		if !ok {
			if v != nil || !tofuHasUnknown(m) {
				return v
			}
			vm = map[string]any{}
			v = vm
		}
		for k, sub := range m {
			if tofuHasUnknown(sub) {
				vm[k] = tofuMarkUnknown(vm[k], sub, joinPath(prefix, k), paths)
			}
		}
	case []any:
		if va, ok := v.([]any); ok {
			for i := 0; i < len(m) && i < len(va); i++ {
				va[i] = tofuMarkUnknown(va[i], m[i], joinPath(prefix, strconv.Itoa(i)), paths)
			}
		}
	}
	return v
}

// tofuHasUnknown 报告未知标记里是否有 true。
func tofuHasUnknown(marks any) bool {
	switch m := marks.(type) {
	case bool:
		return m
	case map[string]any:
		for _, sub := range m {
			if tofuHasUnknown(sub) {
				return true
			}
		}
	case []any:
		for _, sub := range m {
			if tofuHasUnknown(sub) {
				return true
			}
		}
	}
	return false
}

func joinPath(prefix, step string) string {
	if prefix == "" {
		return step
	}
	return prefix + "." + step
}

// tofuPath 把属性路径（字符串键与数字下标的序列）拼成点分形式。
func tofuPath(steps []json.RawMessage) string {
	parts := make([]string, 0, len(steps))
	for _, raw := range steps {
		var s string
		if json.Unmarshal(raw, &s) == nil {
			parts = append(parts, s)
			continue
		}
		parts = append(parts, string(bytes.TrimSpace(raw)))
	}
	return strings.Join(parts, ".")
}

// tofuStaticChecks 计划的静态检查：任何模块里的任何资源不得带本地执行类扩展点（provisioner）、不得有 external
// 数据源；模块来源只能是本地路径；用到的 provider 必须都在允许清单里。
func tofuStaticChecks(p *tofuPlan, allowed []string) []string {
	var out []string
	tofuCheckModule(&p.Configuration.RootModule, "", 0, &out)
	seen := map[string]struct{}{}
	check := func(provider string) {
		if provider == "" {
			return
		}
		if _, dup := seen[provider]; dup {
			return
		}
		seen[provider] = struct{}{}
		if !slices.Contains(allowed, provider) {
			out = append(out, providerViolation(provider))
		}
	}
	for i := range p.ResourceChanges {
		check(p.ResourceChanges[i].ProviderName)
	}
	for i := range p.ResourceDrift {
		check(p.ResourceDrift[i].ProviderName)
	}
	for _, c := range p.Configuration.ProviderConfig {
		check(c.FullName)
	}
	return out
}

// tofuAnnotateConfig 给差异里的每个资源标上「模板声明了哪些顶层属性、各由哪个变量整个赋值」（供 core 判断采纳能否
// 写回变量）。只认根模块：子模块里的资源读不出根变量，ConfigKnown 留假。
func tofuAnnotateConfig(cs *pc.ChangeSet, root *tofuModule) {
	if cs == nil || root == nil || len(cs.Resources) == 0 {
		return
	}
	index := make(map[string]map[string]json.RawMessage, len(root.Resources))
	for i := range root.Resources {
		r := &root.Resources[i]
		if r.Mode == "managed" || r.Mode == "" {
			index[r.Address] = r.Expressions
		}
	}
	for i := range cs.Resources {
		rc := &cs.Resources[i]
		if strings.HasPrefix(rc.Address, "module.") {
			continue
		}
		exprs, ok := index[tofuConfigAddress(rc.Address)]
		if !ok {
			continue
		}
		rc.ConfigKnown = true
		if len(exprs) > 0 {
			rc.Config = make(map[string]string, len(exprs))
			for attr, raw := range exprs {
				rc.Config[attr] = tofuExpressionVariable(raw)
			}
		}
	}
}

// tofuConfigAddress 实例地址对应的配置地址：去掉下标（count / for_each）与遗留对象标记。
func tofuConfigAddress(addr string) string {
	if i := strings.Index(addr, deposedMark); i >= 0 {
		addr = addr[:i]
	}
	if i := strings.IndexByte(addr, '['); i >= 0 {
		addr = addr[:i]
	}
	return addr
}

// tofuExpressionVariable 一个属性的表达式是不是「整个取自一个变量」：是则返回变量名，否则为空（字面量、
// 计算表达式、引用别的资源、嵌套块）。引用了 var.x 的同时还引用别的东西（如 "${var.a}-${var.b}"）不算。
func tofuExpressionVariable(raw json.RawMessage) string {
	var expr struct {
		References    []string        `json:"references"`
		ConstantValue json.RawMessage `json:"constant_value"`
	}
	if len(raw) == 0 || raw[0] != '{' || json.Unmarshal(raw, &expr) != nil || len(expr.ConstantValue) > 0 {
		return ""
	}
	if len(expr.References) != 1 {
		return ""
	}
	name, ok := strings.CutPrefix(expr.References[0], "var.")
	if !ok || name == "" || strings.ContainsAny(name, ".[") {
		return ""
	}
	return name
}

// maxModuleDepth 模块嵌套深度上限（防止畸形输入让递归失控）。
const maxModuleDepth = 64

// tofuExternalData 不许使用的数据源类型：external 在节点上执行任意程序。
const tofuExternalData = "external"

func tofuCheckModule(m *tofuModule, prefix string, depth int, out *[]string) {
	if m == nil || depth > maxModuleDepth {
		return
	}
	for _, r := range m.Resources {
		for _, pv := range r.Provisioners {
			*out = append(*out, fmt.Sprintf("resource %s%s uses provisioner %q: local execution hooks are not allowed", prefix, r.Address, pv.Type))
		}
		if r.Mode == "data" && r.Type == tofuExternalData {
			// 与 core 的口径一致：只禁 external（它在节点上执行任意程序）。core 的文本扫描可以被绕过，这里按执行器
			// 解析后的配置再查一遍。
			*out = append(*out, fmt.Sprintf("data source %s%s is of type %q: running local programs is not allowed", prefix, r.Address, r.Type))
		}
	}
	for name, call := range m.ModuleCalls {
		addr := prefix + "module." + name
		if !strings.HasPrefix(call.Source, "./") && !strings.HasPrefix(call.Source, "../") {
			*out = append(*out, fmt.Sprintf("%s uses source %q: only local module paths are allowed", addr, call.Source))
		}
		tofuCheckModule(call.Module, addr+".", depth+1, out)
	}
}

// ---------------------------------------------------------------------------
// apply -json 的事件流
// ---------------------------------------------------------------------------

type tofuEvent struct {
	Message string `json:"@message"`
	Type    string `json:"type"`
	Hook    *struct {
		Resource struct {
			Addr string `json:"addr"`
		} `json:"resource"`
		Action string `json:"action"`
	} `json:"hook"`
	Diagnostic *struct {
		Severity string `json:"severity"`
		Summary  string `json:"summary"`
		Detail   string `json:"detail"`
		Address  string `json:"address"`
	} `json:"diagnostic"`
}

// tofuAllowedActions 由已批准的变更集得到「每个地址允许出现的执行动作」：新建只许 create，修改只许 update，
// 销毁只许 delete，替换许 delete 与 create，只改地址的不许任何动作。遗留旧对象的销毁记在它所属的地址上。
func tofuAllowedActions(cs *pc.ChangeSet) map[string][]string {
	allowed := map[string][]string{}
	if cs == nil {
		return allowed
	}
	for i := range cs.Resources {
		r := &cs.Resources[i]
		addr, _, _ := strings.Cut(r.Address, deposedMark)
		switch r.Action {
		case pc.ActionReplace:
			allowed[addr] = append(allowed[addr], pc.ActionDelete, pc.ActionCreate, pc.ActionReplace)
		case pc.ActionImport:
			// 导入不调用云接口：执行器把它记进状态时报成 update（实测）。
			allowed[addr] = append(allowed[addr], pc.ActionUpdate, pc.ActionImport)
		case pc.ActionForget:
			// 移出只写状态：这个地址上出现任何动作都是计划外。
		case pc.ActionMove:
			// 只改地址不产生任何执行动作：这个地址上出现动作就是计划外。
		default:
			allowed[addr] = append(allowed[addr], r.Action)
		}
	}
	return allowed
}

// tofuStream 逐行消费 apply -json 的输出：每行的消息进日志，资源级事件转成进度事件，错误归到资源或整体，
// 并核对每个开始的动作是否在已批准的范围内。只由读输出的那一个 goroutine 调用 line，命令结束后才读结果。
type tofuStream struct {
	allowed map[string][]string
	logf    func(string)
	sink    applySink

	started  bool
	stale    bool
	violated bool
	failures []pc.ResourceFailure
	// fromDiag failures 里对应条目的原因是否来自诊断（比 apply_errored 自带的那句更具体）。
	fromDiag []bool
	errs     []string
	// done 已完成的动作：地址 → 动作。
	done map[string][]string
}

func newTofuStream(allowed map[string][]string, logf func(string), sink applySink) *tofuStream {
	return &tofuStream{allowed: allowed, logf: logf, sink: sink, done: map[string][]string{}}
}

// line 处理一行输出。
func (s *tofuStream) line(raw []byte) {
	raw = bytes.TrimSpace(raw)
	if len(raw) == 0 {
		return
	}
	var ev tofuEvent
	if raw[0] != '{' || json.Unmarshal(raw, &ev) != nil {
		s.logf(string(raw)) // 不是事件（执行器崩溃时的输出等）：原样进日志
		return
	}
	if ev.Message != "" {
		s.logf(ev.Message)
	}
	switch ev.Type {
	case "apply_start", "apply_complete", "apply_errored":
		if ev.Hook == nil {
			return
		}
		addr, action := ev.Hook.Resource.Addr, ev.Hook.Action
		if action == "read" || action == "noop" || addr == "" {
			return // 数据源的读取不改任何东西
		}
		s.resourceEvent(ev.Type, addr, action, ev.Message)
	case "diagnostic":
		if ev.Diagnostic == nil || ev.Diagnostic.Severity != "error" {
			return
		}
		text := ev.Diagnostic.Summary
		if ev.Diagnostic.Detail != "" {
			text += ": " + ev.Diagnostic.Detail
		}
		if strings.Contains(ev.Diagnostic.Summary, tofuStaleSummary) {
			s.stale = true
		}
		if ev.Diagnostic.Address != "" {
			s.fail(ev.Diagnostic.Address, text, true)
			return
		}
		s.errs = append(s.errs, text)
	}
}

func (s *tofuStream) resourceEvent(kind, addr, action, message string) {
	switch kind {
	case "apply_start":
		s.started = true
		if !slices.Contains(s.allowed[addr], action) && !s.violated {
			// 事后发现：这个动作已经开始（销毁可能已经完成）。立即中断，不让执行器再做下去。
			s.violated = true
			s.sink.violate(fmt.Sprintf("unplanned action: %s %s is not in the approved change set", action, addr))
		}
		s.sink.event(addr, action, pc.PhaseStart, "")
	case "apply_complete":
		s.done[addr] = append(s.done[addr], action)
		s.sink.event(addr, action, pc.PhaseComplete, "")
	case "apply_errored":
		s.fail(addr, message, false)
		s.sink.event(addr, action, pc.PhaseErrored, message)
	}
}

// fail 记一条资源失败：诊断给的原因优先于 apply_errored 自带的那句；同一资源的多条诊断拼在一起。
func (s *tofuStream) fail(addr, text string, diag bool) {
	for i := range s.failures {
		if s.failures[i].Address != addr {
			continue
		}
		switch {
		case diag && !s.fromDiag[i]:
			s.failures[i].Message, s.fromDiag[i] = text, true
		case diag:
			s.failures[i].Message += "; " + text
		}
		return
	}
	s.failures = append(s.failures, pc.ResourceFailure{Address: addr, Message: text})
	s.fromDiag = append(s.fromDiag, diag)
}

// outcome 汇总结果。approved 为 nil 时不计数。
func (s *tofuStream) outcome(approved *pc.ChangeSet) applyOutcome {
	out := applyOutcome{
		started: s.started, stale: s.stale && !s.started,
		failures: s.failures, errText: strings.Join(s.errs, "; "),
	}
	if approved == nil {
		return out
	}
	did := func(addr, action string) bool { return slices.Contains(s.done[addr], action) }
	for i := range approved.Resources {
		r := &approved.Resources[i]
		if strings.Contains(r.Address, deposedMark) {
			continue
		}
		switch r.Action {
		case pc.ActionCreate:
			if did(r.Address, pc.ActionCreate) {
				out.counts.Create++
			}
		case pc.ActionUpdate:
			if did(r.Address, pc.ActionUpdate) {
				out.counts.Update++
			}
		case pc.ActionDelete:
			if did(r.Address, pc.ActionDelete) {
				out.counts.Delete++
			}
		case pc.ActionReplace:
			if did(r.Address, pc.ActionReplace) || (did(r.Address, pc.ActionDelete) && did(r.Address, pc.ActionCreate)) {
				out.counts.Replace++
			}
		}
	}
	return out
}

// limitedBuffer 有上限的写入缓冲：超出后丢弃多余内容并记下溢出。
type limitedBuffer struct {
	bytes.Buffer
	limit    int
	overflow bool
}

func (b *limitedBuffer) Write(p []byte) (int, error) {
	if room := b.limit - b.Len(); len(p) > room {
		b.overflow = true
		if room > 0 {
			b.Buffer.Write(p[:room])
		}
		return len(p), nil
	}
	return b.Buffer.Write(p)
}
