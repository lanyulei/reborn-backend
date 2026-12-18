package data

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	biz "github.com/lanyulei/reborn/backend/core/internal/biz/system"
	basedata "github.com/lanyulei/reborn/backend/core/internal/data"
	"github.com/lanyulei/reborn/backend/kit/dbx"
	"github.com/lanyulei/reborn/backend/kit/idgen"

	"github.com/jackc/pgx/v5"
)

// 编译期断言锁住 biz 契约：接口签名漂移时在此处立即暴露（AGENTS.md §4.1）。
var (
	_ biz.UserReader = (*userRepo)(nil)
	_ biz.UserWriter = (*userRepo)(nil)
)

// userPO 是 system_user 表的持久化对象（SQL 中因 PG 保留字须写作 "system_user"）；与 biz.User 显式转换，禁止结构体复用跨层传递。
// 可空列用指针承载，smallint 用 int16 承载，转换在 toEntity 收敛。
type userPO struct {
	id         string
	username   string
	nickname   string
	email      *string
	phone      *string
	gender     string
	isAdmin    bool
	status     int16
	avatar     string
	machine    bool
	createTime time.Time
	updateTime time.Time
}

// toEntity 将 PO 转换为领域模型（DO）；NULL 归一为空串（DO 约定：空串=未填写）。
func (p userPO) toEntity() biz.User {
	u := biz.User{
		ID:         p.id,
		Username:   p.username,
		Nickname:   p.nickname,
		Gender:     p.gender,
		IsAdmin:    p.isAdmin,
		Status:     int32(p.status),
		Avatar:     p.avatar,
		Machine:    p.machine,
		CreateTime: p.createTime,
		UpdateTime: p.updateTime,
	}
	if p.email != nil {
		u.Email = *p.email
	}
	if p.phone != nil {
		u.Phone = *p.phone
	}
	return u
}

// scanUser 按列序扫描一行用户数据；QueryRow 与 Rows 的 Scan 签名一致，复用一份列序。
// 读路径不查询 password 列，天然不回填密码。
func scanUser(scan func(dest ...any) error) (*biz.User, error) {
	var p userPO
	if err := scan(&p.id, &p.username, &p.nickname, &p.email, &p.phone,
		&p.gender, &p.isAdmin, &p.status, &p.avatar, &p.machine, &p.createTime, &p.updateTime); err != nil {
		return nil, err
	}
	u := p.toEntity()
	return &u, nil
}

// userSelectColumns 是用户查询列序，与 scanUser 一一对应。
const userSelectColumns = "id, username, nickname, email, phone, gender, is_admin, status, avatar, machine, create_time, update_time"

// userRepo 是用户仓储的 PostgreSQL 实现：手写参数化 SQL，无 ORM/反射。
type userRepo struct {
	data *basedata.Data
}

// NewUserRepo new a userRepo. 有连接池时顺带启动一次性的预置口令检查（只打日志，见 startPresetPasswordCheck）。
func NewUserRepo(data *basedata.Data) *userRepo {
	r := &userRepo{data: data}
	r.startPresetPasswordCheck()
	return r
}

// userUniqueErrors 唯一约束名 → 业务哨兵（dbx.MapUniqueViolation）。
var userUniqueErrors = map[string]error{
	"uk_system_user_username": biz.ErrUserExists,
	"uk_system_user_email":    biz.ErrUserEmailExists,
	"uk_system_user_phone":    biz.ErrUserPhoneExists,
}

// GetUser implements biz.UserReader。经 QueryerFrom：ctx 携带事务句柄时复用该事务的连接（事务内解析主体，
// 如 k8s 变更审批落批准时取发起人身份，不再向连接池另取一条），不带句柄时行为不变。
func (r *userRepo) GetUser(ctx context.Context, id string) (*biz.User, error) {
	// 多取 password 列只为算口令指纹（授权中间件据此让改密前签发的访问令牌失效）：哈希不出本函数。
	row := basedata.QueryerFrom(ctx, r.data.Pool).QueryRow(ctx,
		"SELECT "+userSelectColumns+", password FROM \"system_user\" WHERE id = $1 AND delete_time IS NULL", id)
	var password string
	u, err := scanUser(func(dest ...any) error { return row.Scan(append(dest, &password)...) })
	if err != nil {
		return nil, dbx.OrNotFoundf(err, biz.ErrUserNotFound, "get user")
	}
	u.PasswordStamp = biz.PasswordStamp(password)
	return u, nil
}

// UserMachine implements biz.MfaUserSource：机器账号标记（强制二次验证的豁免判定）。
// 用户不存在同样返回 false（按「不是机器账号」处置，门槛会继续查 HasMfa 并按未开启拦截）。
func (r *userRepo) UserMachine(ctx context.Context, userID string) (bool, error) {
	var machine bool
	err := r.data.Pool.QueryRow(ctx,
		`SELECT machine FROM "system_user" WHERE id = $1 AND delete_time IS NULL`, userID).Scan(&machine)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return false, nil
		}
		return false, fmt.Errorf("get user machine flag: %w", err)
	}
	return machine, nil
}

// GetUserByUsername implements biz.UserReader：认证链路专用，是唯一带出 password
// 哈希的读路径。列序比 userSelectColumns 多 password 列，与 scanUser 的
// 「读路径不含密码」列序契约不同，故不复用，单独扫描。
func (r *userRepo) GetUserByUsername(ctx context.Context, username string) (*biz.User, error) {
	var (
		p        userPO
		password string
	)
	err := r.data.Pool.QueryRow(ctx,
		`SELECT id, username, password, nickname, email, phone, gender, is_admin, status, avatar, machine, create_time, update_time
		 FROM "system_user" WHERE username = $1 AND delete_time IS NULL`, username).
		Scan(&p.id, &p.username, &password, &p.nickname, &p.email, &p.phone,
			&p.gender, &p.isAdmin, &p.status, &p.avatar, &p.machine, &p.createTime, &p.updateTime)
	if err != nil {
		return nil, dbx.OrNotFoundf(err, biz.ErrUserNotFound, "get user by username")
	}
	u := p.toEntity()
	u.Password = password
	return &u, nil
}

// ListUsers implements biz.UserReader：条件过滤 + 分页（dbx.Page：count + 页数据两条参数化查询）。
func (r *userRepo) ListUsers(ctx context.Context, filter biz.UserFilter, page, pageSize int64) ([]*biz.User, int64, error) {
	cond := dbx.Where().Alive()
	switch {
	case filter.Exact && filter.Keyword != "":
		cond.And("(lower(username) = lower(?) OR lower(email) = lower(?))", filter.Keyword, filter.Keyword)
	case filter.NameOnly:
		cond.Keyword([]string{"username", "nickname"}, filter.Keyword)
	default:
		cond.Keyword([]string{"username", "nickname", "email", "phone"}, filter.Keyword)
	}
	if filter.Status != nil {
		cond.And("status = ?", *filter.Status)
	}
	if filter.DeptID != "" {
		cond.Raw(userDeptFilter(cond.Add(filter.DeptID), filter.IncludeSubDepts))
	}
	users := make([]*biz.User, 0, pageSize)
	total, err := dbx.Page(ctx, r.data.Pool, dbx.PageQuery{
		Name: "users", Select: userSelectColumns, From: `"system_user"`, Where: cond,
		Sort: dbx.NewestFirst, Page: page, Size: pageSize,
		Scan: func(rows pgx.Rows) error {
			u, err := scanUser(rows.Scan)
			if err != nil {
				return err
			}
			users = append(users, u)
			return nil
		},
	})
	if err != nil || total == 0 {
		return nil, 0, err
	}
	return users, total, nil
}

// userDeptFilter 构造「属于某部门」的过滤子句（p 为部门 ID 的占位符，如 $3）：
// includeSub 时按物化路径前缀匹配整棵子树，否则只匹配直属。子树匹配由用户侧
// 驱动（经归属表按 user_id 取其部门，再按主键取路径比对前缀），不扫部门表。
func userDeptFilter(p string, includeSub bool) string {
	if !includeSub {
		return `EXISTS (SELECT 1 FROM system_user_dept ud WHERE ud.user_id = "system_user".id AND ud.dept_id = ` + p + `)`
	}
	return `EXISTS (SELECT 1 FROM system_user_dept ud JOIN system_dept d ON d.id = ud.dept_id AND d.delete_time IS NULL` +
		` WHERE ud.user_id = "system_user".id AND d.path LIKE (SELECT path FROM system_dept WHERE id = ` + p + ` AND delete_time IS NULL) || '%')`
}

// CreateUser implements biz.UserWriter：审计时间由用例统一生成并显式落库（保证出参一致），
// 空串邮箱/手机号经 NULLIF 归一为 NULL。
func (r *userRepo) CreateUser(ctx context.Context, user *biz.User) error {
	_, err := r.data.Pool.Exec(ctx,
		`INSERT INTO "system_user" (id, username, password, nickname, email, phone, gender, is_admin, status, create_time, update_time)
		 VALUES ($1, $2, $3, $4, NULLIF($5, ''), NULLIF($6, ''), $7, $8, $9, $10, $11)`,
		user.ID, user.Username, user.Password, user.Nickname, user.Email, user.Phone,
		user.Gender, user.IsAdmin, user.Status, user.CreateTime, user.UpdateTime)
	if err != nil {
		return dbx.MapUniqueViolation(err, userUniqueErrors)
	}
	return nil
}

// CreateUserWithRoles implements biz.UserWriter：建号、角色绑定与所属部门
// （user.Depts 非 nil 时）同事务提交，任一步失败整体回滚。
func (r *userRepo) CreateUserWithRoles(ctx context.Context, user *biz.User, roleIDs []string) error {
	return dbx.WithTx(ctx, r.data.Pool, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx,
			`INSERT INTO "system_user" (id, username, password, nickname, email, phone, gender, is_admin, status, create_time, update_time)
			 VALUES ($1, $2, $3, $4, NULLIF($5, ''), NULLIF($6, ''), $7, $8, $9, $10, $11)`,
			user.ID, user.Username, user.Password, user.Nickname, user.Email, user.Phone,
			user.Gender, user.IsAdmin, user.Status, user.CreateTime, user.UpdateTime); err != nil {
			return dbx.MapUniqueViolation(err, userUniqueErrors)
		}
		for _, roleID := range roleIDs {
			id, err := idgen.NewID()
			if err != nil {
				return fmt.Errorf("generate binding id: %w", err)
			}
			if _, err := tx.Exec(ctx,
				"INSERT INTO system_user_role (id, user_id, role_id) VALUES ($1, $2, $3)",
				id, user.ID, roleID); err != nil {
				return fmt.Errorf("insert user role binding: %w", err)
			}
		}
		if user.Depts != nil {
			return replaceUserDepts(ctx, tx, user.ID, *user.Depts)
		}
		return nil
	})
}

// UpdateUser implements biz.UserWriter：动态 SET 只允许静态列名白名单，值全部参数化；
// 无可更新字段时幂等 no-op。upd.Depts 非 nil 时走事务：先 UPDATE 用户行（判存在
// 并加行锁，同一用户的并发部门归属写因此串行），再整组替换所属部门。
func (r *userRepo) UpdateUser(ctx context.Context, id string, upd biz.UserUpdate) error {
	sets := make([]string, 0, 7)
	args := make([]any, 0, 8)
	add := func(column string, value any) {
		args = append(args, value)
		sets = append(sets, column+" = $"+strconv.Itoa(len(args)))
	}
	if upd.Nickname != nil {
		add("nickname", *upd.Nickname)
	}
	if upd.Email != nil {
		add("email", dbx.NilIfEmpty(*upd.Email))
	}
	if upd.Phone != nil {
		add("phone", dbx.NilIfEmpty(*upd.Phone))
	}
	if upd.Gender != nil {
		add("gender", *upd.Gender)
	}
	if upd.IsAdmin != nil {
		add("is_admin", *upd.IsAdmin)
	}
	if upd.Status != nil {
		add("status", *upd.Status)
	}
	if upd.PasswordHash != nil {
		add("password", *upd.PasswordHash)
	}
	if upd.Avatar != nil {
		add("avatar", *upd.Avatar)
	}
	if len(sets) == 0 && upd.Depts == nil {
		return nil
	}

	sets = append(sets, "update_time = now()")
	args = append(args, id)
	query := "UPDATE \"system_user\" SET " + strings.Join(sets, ", ") +
		" WHERE id = $" + strconv.Itoa(len(args)) + " AND delete_time IS NULL"
	if upd.Depts == nil {
		tag, err := r.data.Pool.Exec(ctx, query, args...)
		if err != nil {
			return dbx.MapUniqueViolation(err, userUniqueErrors)
		}
		if tag.RowsAffected() == 0 {
			return biz.ErrUserNotFound
		}
		return nil
	}
	return dbx.WithTx(ctx, r.data.Pool, func(tx pgx.Tx) error {
		tag, err := tx.Exec(ctx, query, args...)
		if err != nil {
			return dbx.MapUniqueViolation(err, userUniqueErrors)
		}
		if tag.RowsAffected() == 0 {
			return biz.ErrUserNotFound
		}
		return replaceUserDepts(ctx, tx, id, *upd.Depts)
	})
}

// DeleteUser implements biz.UserWriter：软删用户并同事务物理删除其全部角色绑定
// 与刷新令牌（堵住「软删用户仍可刷新」的口子），以及部门归属与部门负责人身份。
func (r *userRepo) DeleteUser(ctx context.Context, id string) error {
	tx, err := r.data.Pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("begin tx: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	tag, err := tx.Exec(ctx,
		"UPDATE \"system_user\" SET delete_time = now() WHERE id = $1 AND delete_time IS NULL", id)
	if err != nil {
		return fmt.Errorf("soft delete user: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return biz.ErrUserNotFound
	}
	if _, err := tx.Exec(ctx, "DELETE FROM system_user_role WHERE user_id = $1", id); err != nil {
		return fmt.Errorf("delete user role bindings: %w", err)
	}
	if err := lockUserSessions(ctx, tx, id, true); err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, "DELETE FROM system_refresh_token WHERE user_id = $1", id); err != nil {
		return fmt.Errorf("delete user refresh tokens: %w", err)
	}
	if _, err := tx.Exec(ctx, "DELETE FROM system_user_dept WHERE user_id = $1", id); err != nil {
		return fmt.Errorf("delete user depts: %w", err)
	}
	if _, err := tx.Exec(ctx, "DELETE FROM system_dept_leader WHERE user_id = $1", id); err != nil {
		return fmt.Errorf("delete user dept leaderships: %w", err)
	}
	// 登录二次验证的密钥 / 通行密钥 / 恢复码 / 票据随账号一并清除（表上没有外键：用户是软删）。
	if err := lockUserMfa(ctx, tx, id); err != nil {
		return err
	}
	if err := deleteUserMfa(ctx, tx, id); err != nil {
		return err
	}
	return tx.Commit(ctx)
}
