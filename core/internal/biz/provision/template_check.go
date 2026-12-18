package biz

import (
	"bytes"
	"encoding/json"
	"path"
	"regexp"
	"slices"
	"strings"

	pc "github.com/lanyulei/reborn/backend/kit/provisioncontract"
)

var (
	filePathPattern     = regexp.MustCompile(`^[A-Za-z0-9._/-]+$`)
	varNamePattern      = regexp.MustCompile(`^[a-z][a-z0-9_]{0,63}$`)
	providerPattern     = regexp.MustCompile(`^[a-z0-9.-]+/[a-z0-9-]+/[a-z0-9-]+$`)
	resourceTypePattern = regexp.MustCompile(`^[a-z][a-z0-9_]{1,127}$`)
	versionLabelPattern = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]{0,31}$`)
)

// templateFileExts 模板文件允许的扩展名。变量文件（*.tfvars）不在其中：变量取值只由平台注入。
var templateFileExts = []string{".tf", ".tftpl", ".tpl", ".json", ".hcl"}

const (
	maxProviders      = 20
	maxProtectedTypes = 100
	// minRunTimeoutS / maxRunTimeoutS 模板版本自定运行时限的范围（秒），与 Config.RunTimeout 同口径。
	minRunTimeoutS = 60
	maxRunTimeoutS = 86400
	maxVarOptions  = 100
	maxFilePathLen = 255
)

// rejected 静态检查不通过。
func rejected(format string, args ...any) error {
	return detail(ErrTemplateRejected, format, args...)
}

// CheckTemplateVersion 模板版本登记时的静态检查（纯函数）：文件集合、禁用的写法、变量定义、provider 与受保护类型。
// 通过返回 nil。对 HCL 的检查是尽力而为的文本扫描（见 hclscan.go），节点在执行器的计划 JSON 上还会做权威检查。
func CheckTemplateVersion(in TemplateVersionInput) error {
	if !versionLabelPattern.MatchString(in.Label) {
		return rejected("invalid version label %q", in.Label)
	}
	if err := checkTemplateFiles(in.Files); err != nil {
		return err
	}
	if err := checkTemplateHCL(in.Files); err != nil {
		return err
	}
	if err := checkVariableDefs(in.Variables); err != nil {
		return err
	}
	if err := in.Pricing.Validate(); err != nil {
		return rejected("pricing: %s", strings.TrimPrefix(err.Error(), "provisioncontract: "))
	}
	if n := len(in.Providers); n < 1 || n > maxProviders {
		return rejected("providers: need 1 to %d provider source addresses, got %d", maxProviders, n)
	}
	seen := map[string]struct{}{}
	for _, p := range in.Providers {
		if !providerPattern.MatchString(p) {
			return rejected("providers: invalid provider source address %q", p)
		}
		if _, dup := seen[p]; dup {
			return rejected("providers: duplicate provider %q", p)
		}
		seen[p] = struct{}{}
	}
	if len(in.ProtectedTypes) > maxProtectedTypes {
		return rejected("protected_types: at most %d resource types", maxProtectedTypes)
	}
	if in.RunTimeoutS != 0 && (in.RunTimeoutS < minRunTimeoutS || in.RunTimeoutS > maxRunTimeoutS) {
		return rejected("run_timeout_s: 0 (platform default) or between %d and %d seconds, got %d", minRunTimeoutS, maxRunTimeoutS, in.RunTimeoutS)
	}
	if lock, ok := in.Files[tofuLockFile]; ok {
		if err := checkLockFileProviders(lock, in.Providers); err != nil {
			return err
		}
	}
	clear(seen)
	for _, t := range in.ProtectedTypes {
		if !resourceTypePattern.MatchString(t) {
			return rejected("protected_types: invalid resource type %q", t)
		}
		if _, dup := seen[t]; dup {
			return rejected("protected_types: duplicate resource type %q", t)
		}
		seen[t] = struct{}{}
	}
	return nil
}

// checkProviderSources 平台级的 provider 来源允许清单（配置 provision.provider_sources）：providers 里的每一项都要落在
// 清单内。清单为空 = 不限制（与升级前一致）。模板版本自己声明的清单只约束「模板里能用哪些」，写什么是模板作者
// 说了算；这一份是平台管理员定的边界，登记模板版本、重新校验、提交运行时都过一遍——清单收紧之后，早先登记的
// 版本也用不了清单之外的 provider。
func (k *Kernel) checkProviderSources(providers []string) error {
	allowed := k.Config.ProviderSources
	if len(allowed) == 0 {
		return nil
	}
	var denied []string
	for _, p := range providers {
		if !providerSourceAllowed(allowed, p) {
			denied = append(denied, p)
		}
	}
	if len(denied) == 0 {
		return nil
	}
	return rejected("providers: %s not allowed by the platform (provision.provider_sources); ask an administrator to allow the source or use an allowed provider",
		strings.Join(denied, ", "))
}

// checkTemplateFiles 文件集合的检查：个数、总大小、路径形状、扩展名、平台保留的文件名、根目录至少一个 .tf。
func checkTemplateFiles(files map[string]string) error {
	if n := len(files); n < 1 || n > pc.MaxTemplateFiles {
		return rejected("files: need 1 to %d files, got %d", pc.MaxTemplateFiles, n)
	}
	total, rootTF := 0, false
	for p, content := range files {
		total += len(content)
		if err := checkFilePath(p, files); err != nil {
			return err
		}
		if strings.IndexByte(content, 0) >= 0 {
			return rejected("files: %s is not a text file", p)
		}
		if !strings.Contains(p, "/") && strings.HasSuffix(p, ".tf") {
			rootTF = true
		}
	}
	if total > pc.MaxTemplateBytes {
		return rejected("files: total size %d bytes exceeds the limit of %d", total, pc.MaxTemplateBytes)
	}
	if !rootTF {
		return rejected("files: at least one .tf file is required in the root directory")
	}
	return nil
}

// tofuLockFile 执行器的依赖锁文件（只允许出现在模块根目录）。
const tofuLockFile = ".terraform.lock.hcl"

// maxLockFileBytes 依赖锁文件的大小上限。
const maxLockFileBytes = 256 << 10

// lockFileProvider 锁文件里 provider 块的来源地址（块头的字符串字面量）。
var lockFileProvider = regexp.MustCompile(`(?m)^\s*provider\s+"([a-z0-9.-]+/[a-z0-9-]+/[a-z0-9-]+)"\s*\{`)

// checkLockFile 依赖锁文件的内容检查：文本、大小在限内、至少钉住一个 provider。
func checkLockFile(content string) error {
	if strings.IndexByte(content, 0) >= 0 {
		return rejected("files: %s is not a text file", tofuLockFile)
	}
	if len(content) > maxLockFileBytes {
		return rejected("files: %s exceeds the limit of %d bytes", tofuLockFile, maxLockFileBytes)
	}
	if len(lockFileProvider.FindAllStringSubmatch(content, -1)) == 0 {
		return rejected("files: %s does not pin any provider", tofuLockFile)
	}
	return nil
}

// checkLockFileProviders 锁文件里钉住的 provider 都要在模板版本的允许清单里：清单之外的是静态检查拒绝的那一类，
// 锁文件不能借机带进来。
func checkLockFileProviders(content string, allowed []string) error {
	for _, m := range lockFileProvider.FindAllStringSubmatch(content, -1) {
		if !slices.Contains(allowed, m[1]) {
			return rejected("files: %s pins provider %q, which is not among the allowed providers", tofuLockFile, m[1])
		}
	}
	return nil
}

// TemplateWarnings 模板版本登记时的提醒（纯函数，不阻断登记；按模板文件与平台的有状态资源类型清单算出，随查询返回）：
//   - 有状态资源用了按序号展开（count）的写法：删掉中间一项，后面的全部错位重建，建议改为按名称展开（for_each）；
//   - 有状态资源的删除保护属性写成了 false：多数云的主机、数据库、负载均衡都有释放保护，内置模板应全部开启。
//
// stateful 是有状态资源类型清单，guardAttrs 是删除保护属性的名字。
func TemplateWarnings(in TemplateVersionInput, stateful map[string]struct{}, guardAttrs []string) []TemplateWarning {
	var out []TemplateWarning
	paths := make([]string, 0, len(in.Files))
	for p := range in.Files {
		if strings.HasSuffix(p, ".tf") {
			paths = append(paths, p)
		}
	}
	slices.Sort(paths)
	for _, p := range paths {
		blocks, err := hclBlocks(in.Files[p])
		if err != nil {
			continue // 看不懂的文件已在静态检查里拒绝，这里不再报
		}
		for i := range blocks {
			b := &blocks[i]
			if b.Type != "resource" || len(b.Labels) < 2 {
				continue
			}
			if _, ok := stateful[b.Labels[0]]; !ok {
				continue
			}
			// 各文件是独立扫描的，子模块里资源的完整地址要解析 module 调用才知道：这里给资源地址，Detail 注明所在文件。
			address := b.Labels[0] + "." + b.Labels[1]
			file := ""
			if p != path.Base(p) {
				file = p
			}
			if b.ExprAttrs["count"] {
				out = append(out, TemplateWarning{Code: WarnCountIndexedStateful, Address: address, File: file})
			}
			for _, attr := range guardAttrs {
				if on, ok := b.Bools[attr]; ok && !on {
					out = append(out, TemplateWarning{Code: WarnDeletionGuardOff, Address: address, Detail: attr, File: file})
				}
			}
		}
	}
	slices.SortFunc(out, func(a, b TemplateWarning) int {
		if a.Address != b.Address {
			return strings.Compare(a.Address, b.Address)
		}
		return strings.Compare(a.Code, b.Code)
	})
	return out
}

func checkFilePath(p string, files map[string]string) error {
	switch {
	case p == "" || len(p) > maxFilePathLen:
		return rejected("files: invalid path length for %q", p)
	case !filePathPattern.MatchString(p):
		return rejected("files: path %q may only contain letters, digits, dot, underscore, slash and hyphen", p)
	case strings.HasPrefix(p, "/") || path.Clean(p) != p:
		return rejected("files: path %q must be a clean relative path", p)
	}
	// 依赖锁文件（.terraform.lock.hcl）例外：模板可以把它放在根目录，钉住 provider 的版本与校验和——
	// 节点以只读方式初始化，锁文件与模块声明的版本约束对不上时运行失败，而不是悄悄换一个版本。
	if p == tofuLockFile {
		return checkLockFile(files[p])
	}
	for seg := range strings.SplitSeq(p, "/") {
		// 以点开头的路径段（含 ..、.terraform/、.terraformrc、.tofurc）归平台与执行器。
		if strings.HasPrefix(seg, ".") {
			return rejected("files: path %q must not contain segments starting with a dot", p)
		}
	}
	// 先报执行节点在运行时会拒绝的文件（口径与节点一致，登记时就让用户看到），再报扩展名。
	base := path.Base(p)
	switch {
	case base == "override.tf" || strings.HasSuffix(base, "_override.tf"):
		return rejected("files: %q is reserved for the platform (override files)", p)
	case strings.HasSuffix(base, ".tf.json"):
		// JSON 语法的配置文本扫描看不了，也不需要：模板一律用原生语法。
		return rejected("files: %q: JSON-syntax configuration (*.tf.json) is not accepted", p)
	case strings.HasSuffix(base, ".tfvars") || strings.Contains(base, ".tfvars."):
		// 变量文件（含自动加载的 *.auto.tfvars*）会盖掉平台注入的变量取值。
		return rejected("files: %q: variable files (*.tfvars) are not accepted; variable values are injected by the platform", p)
	case strings.HasSuffix(base, ".tfstate") || strings.Contains(base, ".tfstate."):
		return rejected("files: %q: state files are not accepted", p)
	case base == "terraform.rc" || base == "tofu.rc":
		return rejected("files: %q: CLI configuration files are not accepted", p)
	}
	if !slices.Contains(templateFileExts, path.Ext(base)) {
		return rejected("files: %q has an unsupported extension (allowed: %s)", p, strings.Join(templateFileExts, " "))
	}
	return nil
}

// checkTemplateHCL 对全部 .tf 文件做文本扫描：必须在根目录声明 variable "platform_tags"；不得出现 provisioner 块、
// terraform 块里的 backend / cloud 块、import / removed 块、data "external"、来源不是本文件集合内相对路径的 module。
func checkTemplateHCL(files map[string]string) error {
	paths := make([]string, 0, len(files))
	for p := range files {
		if strings.HasSuffix(p, ".tf") {
			paths = append(paths, p)
		}
	}
	slices.Sort(paths)
	declared := map[string]bool{}
	for _, p := range paths {
		blocks, err := hclBlocks(files[p])
		if err != nil {
			return rejected("%s: cannot be scanned: %s", p, err.Error())
		}
		for i := range blocks {
			b := &blocks[i]
			top := len(b.Parents) == 0
			switch {
			case b.Type == "provisioner":
				return rejected("%s: provisioner blocks are not allowed", p)
			case b.Type == "backend" && slices.Contains(b.Parents, "terraform"):
				return rejected("%s: backend blocks are not allowed (state is kept by the platform)", p)
			case b.Type == "cloud" && slices.Contains(b.Parents, "terraform"):
				return rejected("%s: cloud blocks are not allowed (state is kept by the platform)", p)
			case top && (b.Type == "import" || b.Type == "removed"):
				// 这两种块让状态里的资源凭空出现（导入）或消失而不销毁（移出），不对应任何新建 / 销毁：平台核对执行后的
				// 状态时解释不了这种变化，会拒收最终状态。发布时就拦下，不留到执行之后。改地址的 moved 块可以用：
				// 变更集里带着原地址（pc.ActionMove / PreviousAddress），审批人看得到，状态核对据此放行。
				return rejected("%s: %s blocks are not allowed (the platform cannot account for resources that are imported into or dropped from the state)", p, b.Type)
			case top && b.Type == "data" && len(b.Labels) > 0 && b.Labels[0] == "external":
				return rejected("%s: data \"external\" is not allowed", p)
			case top && b.Type == "module":
				if err := checkModuleSource(p, b, files); err != nil {
					return err
				}
			case top && b.Type == "variable" && !strings.Contains(p, "/") &&
				len(b.Labels) == 1 && pc.PlatformVariable(b.Labels[0]):
				declared[b.Labels[0]] = true
			}
		}
	}
	for _, name := range []string{pc.VarPlatformTags, pc.VarPlatformRegion} {
		if !declared[name] {
			return rejected("the root module must declare variable %q (the platform injects the stack tag and the stack region through these variables)", name)
		}
	}
	return nil
}

// checkModuleSource module 的 source 必须是字符串字面量、以 ./ 或 ../ 开头，并且落在文件集合里的某个目录上。
func checkModuleSource(file string, b *hclBlock, files map[string]string) error {
	name := strings.Join(b.Labels, " ")
	src, ok := b.Attrs["source"]
	if !ok || b.ExprAttrs["source"] {
		return rejected("%s: module %q must set source to a literal local path", file, name)
	}
	if !strings.HasPrefix(src, "./") && !strings.HasPrefix(src, "../") {
		return rejected("%s: module %q: source %q is not a local path (only ./ or ../ inside the template is allowed)", file, name, src)
	}
	if strings.ContainsAny(src, "$%\\") {
		return rejected("%s: module %q: source must be a plain path", file, name)
	}
	dir := path.Join(path.Dir(file), src)
	if dir == ".." || strings.HasPrefix(dir, "../") || strings.HasPrefix(dir, "/") {
		return rejected("%s: module %q: source %q points outside the template", file, name, src)
	}
	prefix := dir + "/"
	if dir == "." {
		prefix = ""
	}
	for p := range files {
		if strings.HasSuffix(p, ".tf") && strings.HasPrefix(p, prefix) && !strings.Contains(p[len(prefix):], "/") {
			return nil
		}
	}
	return rejected("%s: module %q: source %q has no .tf file in the template", file, name, src)
}

// checkVariableDefs 变量的表单定义：个数、名称唯一且合法、类型、缺省值与候选项的类型；platform_tags 不得列出；
// 敏感变量不能有缺省值、不能有候选项，也不能同时是不可变的（控制面不能解密已保存的取值，无从比较有没有变）。
func checkVariableDefs(defs []pc.Variable) error {
	if len(defs) > pc.MaxVariables {
		return rejected("variables: at most %d variables", pc.MaxVariables)
	}
	seen := make(map[string]struct{}, len(defs))
	for i := range defs {
		v := &defs[i]
		switch {
		case !varNamePattern.MatchString(v.Name):
			return rejected("variables: invalid variable name %q", v.Name)
		case pc.PlatformVariable(v.Name):
			return rejected("variables: %q is injected by the platform and must not be listed", v.Name)
		case !pc.ValidVarType(v.Type):
			return rejected("variables: %s has an unsupported type %q", v.Name, v.Type)
		}
		if _, dup := seen[v.Name]; dup {
			return rejected("variables: duplicate variable %q", v.Name)
		}
		seen[v.Name] = struct{}{}
		hasDefault := len(bytes.TrimSpace(v.Default)) > 0
		if v.Sensitive && (hasDefault || len(v.Options) > 0 || v.Immutable) {
			return rejected("variables: sensitive variable %s cannot have a default, options, or be immutable", v.Name)
		}
		if hasDefault {
			if err := checkVarValue(v.Type, v.Default); err != nil {
				return rejected("variables: default of %s: %s", v.Name, err.Error())
			}
		}
		if len(v.Options) > 0 {
			if v.Type != pc.VarString && v.Type != pc.VarNumber {
				return rejected("variables: %s: options are only allowed for string and number variables", v.Name)
			}
			if len(v.Options) > maxVarOptions {
				return rejected("variables: %s: at most %d options", v.Name, maxVarOptions)
			}
			for _, o := range v.Options {
				if err := checkVarValue(v.Type, o.Value); err != nil {
					return rejected("variables: option of %s: %s", v.Name, err.Error())
				}
			}
			if hasDefault && !inOptions(v.Options, v.Default) {
				return rejected("variables: default of %s is not one of its options", v.Name)
			}
		}
		if v.Sensitive && (v.ShowIf != nil || v.Rule != nil || v.OptionsSource != nil) {
			return rejected("variables: sensitive variable %s cannot have a rule, a condition or live options", v.Name)
		}
	}
	// 表单扩展（分组、显隐联动、取值校验、实时候选项）：规则在契约里，前端与控制面共用同一份定义。
	if err := pc.ValidateVariables(defs); err != nil {
		return rejected("variables: %s", strings.TrimPrefix(err.Error(), "provisioncontract: "))
	}
	return nil
}

// varValueError 取值与声明的类型不符（文本里不带取值本身：可能是敏感变量）。
type varValueError string

func (e varValueError) Error() string { return string(e) }

// checkVarValue 核对一个 JSON 字面量是否是声明类型的合法取值。
func checkVarValue(typ string, raw json.RawMessage) error {
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	var v any // 变量取值的形状只在这里判定一次，出去仍是 RawMessage
	if err := dec.Decode(&v); err != nil || dec.More() {
		return varValueError("not valid JSON")
	}
	switch typ {
	case pc.VarString:
		if _, ok := v.(string); ok {
			return nil
		}
	case pc.VarNumber:
		if _, ok := v.(json.Number); ok {
			return nil
		}
	case pc.VarBool:
		if _, ok := v.(bool); ok {
			return nil
		}
	case pc.VarList:
		if list, ok := v.([]any); ok && allStrings(list) {
			return nil
		}
	case pc.VarMap:
		if m, ok := v.(map[string]any); ok {
			for _, item := range m {
				if _, isStr := item.(string); !isStr {
					return varValueError("must be a JSON object of string values")
				}
			}
			return nil
		}
	}
	return varValueError("must be a JSON " + typ + " value")
}

func allStrings(list []any) bool {
	for _, item := range list {
		if _, ok := item.(string); !ok {
			return false
		}
	}
	return true
}

// inOptions 报告取值是否在候选项内（按规范化后的 JSON 比较）。
func inOptions(options []pc.VarOption, value json.RawMessage) bool {
	want := canonical(value)
	for _, o := range options {
		if bytes.Equal(canonical(o.Value), want) {
			return true
		}
	}
	return false
}

// canonical 把 JSON 重新编码为键有序的紧凑形式（数字保持原文）；不是合法 JSON 时原样返回。
func canonical(raw json.RawMessage) []byte {
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	var v any // 仅用于重排键序
	if err := dec.Decode(&v); err != nil {
		return bytes.TrimSpace(raw)
	}
	out, err := json.Marshal(v)
	if err != nil {
		return bytes.TrimSpace(raw)
	}
	return out
}
