// Package buildinfo 给出「这个二进制是哪个版本」：发布构建由 -ldflags 注入版本号；没有注入时（本地 go build /
// go run）退到 Go 记在二进制里的版本控制信息，再没有就是 dev。各服务的实例登记与系统状态页用同一个口径。
package buildinfo

import "runtime/debug"

// Dev 既没有注入版本号、二进制里也没有版本控制信息时的版本（go run、关闭了 -buildvcs 的构建）。
const Dev = "dev"

// revisionLen 提交号保留的长度。
const revisionLen = 12

// Version 返回对外展示的版本：injected（main 的 -ldflags 注入值）非空时原样返回；否则是提交号前 12 位，
// 工作区有未提交改动时带 -dirty 后缀；都取不到返回 Dev。
func Version(injected string) string {
	if injected != "" {
		return injected
	}
	info, ok := debug.ReadBuildInfo()
	if !ok {
		return Dev
	}
	var revision string
	var dirty bool
	for _, s := range info.Settings {
		switch s.Key {
		case "vcs.revision":
			revision = s.Value
		case "vcs.modified":
			dirty = s.Value == "true"
		}
	}
	if revision == "" {
		return Dev
	}
	if len(revision) > revisionLen {
		revision = revision[:revisionLen]
	}
	if dirty {
		revision += "-dirty"
	}
	return revision
}
