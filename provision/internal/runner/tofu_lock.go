package runner

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
)

// 本文件是 OpenTofu 适配器的一部分（见 tofu.go 文件头）：初始化之后、任何会启动 provider 的命令之前，核对实际
// 解析到的 provider 来源。

const (
	// tofuBuiltinProvider 执行器内置的 provider：不下载、不进依赖锁文件，一律放行。
	tofuBuiltinProvider = "terraform.io/builtin/terraform"
	// maxLockFileBytes 依赖锁文件的读取上限。
	maxLockFileBytes = 4 << 20
)

// lockHeaderRe 依赖锁文件里一个 provider 块的块头（执行器写出的规范形态）。
var lockHeaderRe = regexp.MustCompile(`^provider\s+"([^"\s]+)"\s*\{$`)

// errLockForm 依赖锁文件不是执行器写出的那种形态。
var errLockForm = errors.New("dependency lock file is not in the form the executor writes")

// providerViolation 允许清单之外的 provider 的问题文本（初始化之后的核对与计划的静态检查用同一句）。
func providerViolation(provider string) string {
	return fmt.Sprintf("provider %q is not in the allowed list", provider)
}

// installedProviders 初始化之后实际解析到的 provider 来源地址：读工作目录里的依赖锁文件（执行器在 init 时写出，
// 或模块自带、以只读方式核对过——只读方式下锁文件与配置要求的 provider 不一致时 init 自己会失败）。没有锁文件 =
// 没有需要安装的 provider。必须在任何会启动 provider 的命令（validate / plan / refresh / apply）之前调用。
func (t *tofu) installedProviders(sessionDir string) ([]string, error) {
	data, err := readRegular(sessionDir, filepath.Join(moduleDirName, tofuLockFile), maxLockFileBytes)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("read dependency lock file: %w", err)
	}
	return parseLockProviders(string(data))
}

// unlistedProviders 初始化之后的 provider 核对：返回不在允许清单里的 provider 对应的问题文本（没有则为空）。
// 来源地址的写法与计划 JSON 里的 provider_name 相同（执行器要求锁文件里是规范化的全称），所以与允许清单直接
// 比对，同 tofuStaticChecks。锁文件读不懂时返回错误，调用方应拒绝运行。
func (t *tofu) unlistedProviders(sessionDir string, allowed []string) ([]string, error) {
	installed, err := t.installedProviders(sessionDir)
	if err != nil {
		return nil, err
	}
	var out []string
	for _, p := range installed {
		if p != tofuBuiltinProvider && !slices.Contains(allowed, p) {
			out = append(out, truncate(providerViolation(p), 300))
		}
	}
	if len(out) > maxViolations {
		out = out[:maxViolations]
	}
	return out, nil
}

// parseLockProviders 从依赖锁文件的内容里取出 provider 来源地址（去重、保持出现顺序）。
//
// 模块可以自带锁文件，内容不可信。这里不做 HCL 解析，只接受执行器自己写出的那种形态：含块注释、heredoc、
// 转义符，或「provider」一词出现在规范块头之外的任何地方，一律按读不懂报错——不给「执行器认得、这里认不出」的
// 写法留余地（规范的锁文件里，校验和是 base64 / 十六进制，版本约束里没有这些写法）。
func parseLockProviders(text string) ([]string, error) {
	if strings.Contains(text, "/*") || strings.Contains(text, "<<") || strings.ContainsRune(text, '\\') {
		return nil, errLockForm
	}
	var out []string
	for line := range strings.SplitSeq(text, "\n") {
		line = strings.TrimSpace(line)
		if line == "" || strings.HasPrefix(line, "#") || strings.HasPrefix(line, "//") || !strings.Contains(line, "provider") {
			continue
		}
		m := lockHeaderRe.FindStringSubmatch(line)
		if m == nil {
			return nil, errLockForm
		}
		if !slices.Contains(out, m[1]) {
			out = append(out, m[1])
		}
	}
	return out, nil
}
