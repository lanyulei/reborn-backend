package biz

import (
	"context"

	cc "github.com/lanyulei/reborn/backend/kit/cicdcontract"
	"github.com/lanyulei/reborn/backend/kit/txrun"
)

// 数据范围（设计第 8 节「按项目与环境划数据范围」）：资源栈归属持续交付的「交付项目」，谁能看、谁能改按该项目里
// 角色的档位判定，与持续交付的应用同一口径。
//
//   - 查看（LevelRead）及以上：能看到项目下的资源栈，及其变更记录、输出值。
//   - 开发（LevelWrite）及以上：能在项目下新建资源栈，变更非生产环境的栈。
//   - 发布（LevelWriteProduction）及以上：能变更生产环境的栈（与发布到生产类环境同一档）。
//
// 没有归属项目的栈（存量栈，或不选项目新建的）不属于任何项目：有菜单与按钮权限的人都能看、都能改——
// 升级前后对它们没有任何限制（AGENTS.md §17.4）。按钮权限（审批、销毁、核对……）照旧由接口权限码把关，
// 数据范围只在它之上再收一道：两者都满足才放行。
//
// 范围在每个带身份的入口解析一次（Kernel.scopeOf）：不在可见范围内的栈按「不存在」返回，不泄露它是否存在；
// 能看但档位不够改的返回 ErrForbidden。

// 改动资源栈需要的交付项目档位（查看只需 cc.LevelView）。
const (
	// LevelWrite 开发档：能在项目下新建资源栈、变更非生产环境的栈。
	LevelWrite int32 = cc.LevelDevelop
	// LevelWriteProduction 发布档：能变更生产环境的栈（与发布到生产类环境同一档）。
	LevelWriteProduction int32 = cc.LevelRelease
)

// MaxProjectOptions 可选交付项目一次至多返回的个数（项目数量有限，不分页）。
const MaxProjectOptions = 500

// Scope 一个用户在各交付项目上的档位。All 为真（超级管理员）时不限。
type Scope struct {
	All    bool
	Levels map[string]int32
}

// reads 归属在这个项目下的栈对用户是否可见；没有归属项目（projectID 为空）的恒可见。
func (s Scope) reads(projectID string) bool {
	return projectID == "" || s.All || s.Levels[projectID] >= cc.LevelView
}

// canWrite 用户能否改这个栈：生产环境的栈要发布档，其余要开发档；没有归属项目的栈只看按钮权限。
func (s Scope) canWrite(st *Stack) bool {
	if st.ProjectID == "" {
		return true
	}
	need := LevelWrite
	if st.Production {
		need = LevelWriteProduction
	}
	return s.level(st.ProjectID) >= need
}

// canCreate 用户能否在这个项目下新建这样配置的栈（生产环境的栈要发布档，其余要开发档）。
func (s Scope) canCreate(projectID string, production bool) bool {
	if projectID == "" {
		return true
	}
	need := LevelWrite
	if production {
		need = LevelWriteProduction
	}
	return s.level(projectID) >= need
}

// level 用户在项目上的档位（超级管理员恒为项目管理档）。
func (s Scope) level(projectID string) int32 {
	if s.All {
		return cc.LevelAdmin
	}
	return s.Levels[projectID]
}

// visibility 列表过滤用：用户可见的项目（nil = 不限）。没有归属项目的栈不在过滤之列，另由 SQL 放行。
func (s Scope) visibility() Visibility {
	if s.All {
		return Visibility{}
	}
	return Visibility{Projects: uuidList(s.Levels)}
}

// writable 批量提交用：用户至少够开发档的项目（nil = 不限）。生产环境的栈还要发布档，逐个栈判定时再收一道。
func (s Scope) writable() Visibility {
	if s.All {
		return Visibility{}
	}
	out := make([]string, 0, len(s.Levels))
	for id, level := range s.Levels {
		if level >= LevelWrite {
			out = append(out, id)
		}
	}
	return Visibility{Projects: out}
}

// uuidList map 的键（顺序无关，SQL 里是 = ANY）。
func uuidList(m map[string]int32) []string {
	out := make([]string, 0, len(m))
	for id := range m {
		out = append(out, id)
	}
	return out
}

// Visibility 列表的数据范围：Projects 非 nil 时只列「没有归属项目」或「归属在这几个项目里」的栈；nil = 不限。
// 只在 SQL 里当参数用，不参与判定（判定走 Scope 的方法，免得两处各写一份规则）。
type Visibility struct {
	Projects []string
}

// ProjectScope 交付项目的数据范围。组合根以 cicd 域适配（本域不能 import 它，AGENTS.md §15）。
type ProjectScope interface {
	// Resolve 用户此刻在各交付项目上的档位（超级管理员 All = true）。
	Resolve(ctx context.Context, userID string) (Scope, error)
	// Lock 在调用方的事务里对交付项目行加共享锁并确认它存在且未删除：锁持续到事务结束，与删除项目互斥
	//（删除项目先锁行再数它下面还有没有栈）。不存在返回错误。
	Lock(ctx context.Context, tx txrun.Tx, projectID string) error
}

// ProjectOption 一个交付项目。
type ProjectOption struct {
	ID, Name string
}

// ProjectDirectory 交付项目目录。组合根以 cicd 域适配。
type ProjectDirectory interface {
	// List 用户可用的交付项目（至少具备查看档；超级管理员是全部未删除的），按名称升序，至多 maxProjectOptions 个；
	// keyword 非空时按名称模糊匹配。
	List(ctx context.Context, userID, keyword string) ([]ProjectOption, error)
	// Names 这些交付项目的名称；已删除或不存在的不在结果里。
	Names(ctx context.Context, ids []string) ([]ProjectOption, error)
}

// scopeOf 解析用户的数据范围。
func (k *Kernel) scopeOf(ctx context.Context, userID string) (Scope, error) {
	return k.Projects.Resolve(ctx, userID)
}

// requireRead 栈不在用户的可见范围内时按「不存在」返回。
func requireRead(sc Scope, st *Stack) error {
	if !sc.reads(st.ProjectID) {
		return ErrNotFound
	}
	return nil
}

// requireWrite 栈不可见按「不存在」返回；能看但档位不够改的按禁止返回。
func requireWrite(sc Scope, st *Stack) error {
	if !sc.reads(st.ProjectID) {
		return ErrNotFound
	}
	if !sc.canWrite(st) {
		return detail(ErrForbidden, "changing this stack requires level %d (%s) in its project, you have %d (%s)",
			writeLevel(st), levelName(writeLevel(st)), sc.level(st.ProjectID), levelName(sc.level(st.ProjectID)))
	}
	return nil
}

// writeLevel 改这个栈需要的档位。
func writeLevel(st *Stack) int32 {
	if st.Production {
		return LevelWriteProduction
	}
	return LevelWrite
}

// levelName 档位的英文名（错误说明用）。
func levelName(level int32) string {
	switch level {
	case cc.LevelView:
		return "view"
	case cc.LevelDevelop:
		return "develop"
	case cc.LevelRelease:
		return "release"
	case cc.LevelAdmin:
		return "admin"
	}
	return "none"
}
