package migrations

import (
	"fmt"
	"io/fs"
	"slices"
	"strconv"
	"strings"
	"sync"
)

// 数据库结构版本与本二进制内嵌迁移的比对结论。只做纯计算（不连数据库）：库内版本由调用方从 golang-migrate 的
// 版本表（schema_migrations）读出后交给 Evaluate。启动检查、/healthz 与系统状态接口共用这一份口径。
const (
	// StateOK 库内版本等于内嵌迁移的最高版本。
	StateOK = "ok"
	// StateBehind 库内版本落后（含从未执行过迁移）：有内嵌迁移还没应用。
	StateBehind = "behind"
	// StateDirty 上一次迁移中途失败，版本表被标记为 dirty：结构处于不确定状态，须人工修复后 force。
	StateDirty = "dirty"
	// StateAhead 库内版本高于本二进制认识的最高版本：滚动发布期间的旧实例，或二进制回退了。
	StateAhead = "ahead"
	// StateUnknown 读不到版本表（查询失败）；只出现在运行期的展示里，Evaluate 不产生。
	StateUnknown = "unknown"
)

// Status 一次比对的结论。
type Status struct {
	// State 见上面的 State* 常量。
	State string
	// DBVersion 库内版本；从未迁移过为 0。
	DBVersion uint
	// BinaryVersion 本二进制内嵌迁移的最高版本。
	BinaryVersion uint
	// Pending 尚未应用的内嵌迁移个数（版本号有空缺，所以不是两个版本号相减）。
	Pending int
	// Dirty 版本表的 dirty 标记。
	Dirty bool
}

// Blocking 这个结论在严格模式下是否应当拒绝启动：落后或 dirty。库比二进制新不拦——滚动发布时旧实例必须能与
// 新结构共存（表结构变更向后兼容是既定约束）。
func (s Status) Blocking() bool { return s.State == StateBehind || s.State == StateDirty }

// Summary 一行人能读懂的结论（启动日志与 /healthz 用；不含任何连接信息）。
func (s Status) Summary() string {
	switch s.State {
	case StateOK:
		return fmt.Sprintf("up to date (version %d)", s.DBVersion)
	case StateBehind:
		return fmt.Sprintf("behind by %d (database %d, binary %d)", s.Pending, s.DBVersion, s.BinaryVersion)
	case StateDirty:
		return fmt.Sprintf("dirty at version %d", s.DBVersion)
	case StateAhead:
		return fmt.Sprintf("database newer than binary (database %d, binary %d)", s.DBVersion, s.BinaryVersion)
	default:
		return "unknown"
	}
}

// versions 内嵌迁移的全部版本号（升序去重）；文件名不合规即 panic——那是打包期就该暴露的错误。
var versions = sync.OnceValue(func() []uint {
	names, err := fs.Glob(FS, "*.up.sql")
	if err != nil {
		panic(fmt.Sprintf("migrations: list embedded scripts: %v", err))
	}
	out := make([]uint, 0, len(names))
	for _, name := range names {
		prefix, _, ok := strings.Cut(name, "_")
		v, perr := strconv.ParseUint(prefix, 10, 32)
		if !ok || perr != nil {
			panic(fmt.Sprintf("migrations: script %q does not start with a numeric version", name))
		}
		out = append(out, uint(v))
	}
	slices.Sort(out)
	return slices.Compact(out)
})

// Versions 内嵌迁移的全部版本号（升序）的拷贝。
func Versions() []uint { return slices.Clone(versions()) }

// Latest 内嵌迁移的最高版本；没有任何迁移为 0。
func Latest() uint {
	vs := versions()
	if len(vs) == 0 {
		return 0
	}
	return vs[len(vs)-1]
}

// Evaluate 把库内版本与内嵌迁移比对。migrated=false 表示版本表不存在或为空（从未执行过迁移），按版本 0 处理。
// dirty 优先于其它结论：dirty 时版本号指向的是失败的那一个迁移，结构不可信。
func Evaluate(dbVersion uint, dirty, migrated bool) Status {
	if !migrated {
		dbVersion, dirty = 0, false
	}
	vs := versions()
	s := Status{DBVersion: dbVersion, BinaryVersion: Latest(), Dirty: dirty}
	for _, v := range vs {
		if v > dbVersion {
			s.Pending++
		}
	}
	switch {
	case dirty:
		s.State = StateDirty
	case s.Pending > 0:
		s.State = StateBehind
	case dbVersion > s.BinaryVersion:
		s.State = StateAhead
	default:
		s.State = StateOK
	}
	return s
}
