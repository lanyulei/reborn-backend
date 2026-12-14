package data

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"time"

	biz "github.com/lanyulei/reborn/backend/core/internal/biz/cicd"
	basedata "github.com/lanyulei/reborn/backend/core/internal/data"
	"github.com/lanyulei/reborn/backend/kit/auditevent"
	cc "github.com/lanyulei/reborn/backend/kit/cicdcontract"
	"github.com/lanyulei/reborn/backend/kit/dbx"
	"github.com/lanyulei/reborn/backend/kit/eventbus"
	"github.com/lanyulei/reborn/backend/kit/idgen"

	"github.com/jackc/pgx/v5"
)

var (
	_ biz.DeliveryRepo = (*deliveryRepo)(nil)
	_ biz.IdentityRepo = (*identityRepo)(nil)
	_ biz.SettingRepo  = (*settingRepo)(nil)
	_ biz.StatsRepo    = (*statsRepo)(nil)
)

// publishTx 往 core 发件箱写一条事件。
func publishTx(ctx context.Context, d *basedata.Data, tx biz.Tx, topic, key string, payload any) error {
	id, err := idgen.NewID()
	if err != nil {
		return err
	}
	raw, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	return d.PublishTx(ctx, tx, &eventbus.Event{ID: id, Topic: topic, Key: key, Time: time.Now().UTC(), Payload: raw})
}

// ---------------------------------------------------------------------------
// webhook 投递
// ---------------------------------------------------------------------------

type deliveryRepo struct {
	data *basedata.Data
}

// NewDeliveryRepo new a deliveryRepo.
func NewDeliveryRepo(data *basedata.Data) *deliveryRepo { return &deliveryRepo{data: data} }

const deliveryColumns = `d.id::text, d.source_id::text, d.delivery_id, d.event, d.repo, d.ref, d.result, d.reason, d.run_ids, d.payload, d.create_time`

func scanDelivery(scan func(dest ...any) error) (*biz.WebhookDelivery, error) {
	var d biz.WebhookDelivery
	if err := scan(&d.ID, &d.SourceID, &d.DeliveryID, &d.Event, &d.Repo, &d.Ref, &d.Result, &d.Reason, &d.RunIDs, &d.Payload, &d.CreateTime); err != nil {
		return nil, err
	}
	return &d, nil
}

// CreateTx implements biz.DeliveryRepo.
func (r *deliveryRepo) CreateTx(ctx context.Context, tx biz.Tx, d *biz.WebhookDelivery) (bool, error) {
	var payload any
	if len(d.Payload) > 0 {
		payload = d.Payload
	}
	n, err := tx.Exec(ctx,
		`INSERT INTO cicd_webhook_delivery (id, source_id, delivery_id, event, repo, ref, result, reason, run_ids, payload)
		 VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10) ON CONFLICT (source_id, delivery_id) DO NOTHING`,
		d.ID, d.SourceID, d.DeliveryID, d.Event, d.Repo, d.Ref, d.Result, d.Reason, strs(d.RunIDs), payload)
	if err != nil {
		return false, fmt.Errorf("insert cicd webhook delivery: %w", err)
	}
	return n == 1, nil
}

// UpdateResult implements biz.DeliveryRepo.
func (r *deliveryRepo) UpdateResult(ctx context.Context, id string, result int32, reason string, runIDs []string) error {
	if _, err := r.data.Pool.Exec(ctx, "UPDATE cicd_webhook_delivery SET result = $2, reason = $3, run_ids = $4 WHERE id = $1", id, result, reason, strs(runIDs)); err != nil {
		return fmt.Errorf("update cicd webhook delivery: %w", err)
	}
	return nil
}

// List implements biz.DeliveryRepo.
func (r *deliveryRepo) List(ctx context.Context, filter biz.DeliveryFilter, page, pageSize int64) ([]*biz.WebhookDelivery, int64, error) {
	cond := dbx.Where()
	if filter.SourceID != "" {
		cond.And("d.source_id = ?", filter.SourceID)
	}
	if filter.Repo != "" {
		cond.And("d.repo ILIKE ?", dbx.LikeContains(filter.Repo))
	}
	if filter.Result != nil {
		cond.And("d.result = ?", *filter.Result)
	}
	items := make([]*biz.WebhookDelivery, 0, pageSize)
	total, err := dbx.Page(ctx, r.data.Pool, dbx.PageQuery{
		Name: "cicd webhook deliveries", Select: deliveryColumns, From: "cicd_webhook_delivery d", Where: cond, Sort: dbx.Sort{"": "d.create_time DESC, d.id DESC"},
		Page: page, Size: pageSize,
		Scan: func(rows pgx.Rows) error {
			d, err := scanDelivery(rows.Scan)
			if err != nil {
				return err
			}
			d.Payload = nil // 列表不带载荷
			items = append(items, d)
			return nil
		},
	})
	return items, total, err
}

// Get implements biz.DeliveryRepo.
func (r *deliveryRepo) Get(ctx context.Context, id string) (*biz.WebhookDelivery, error) {
	d, err := scanDelivery(r.data.Pool.QueryRow(ctx, "SELECT "+deliveryColumns+" FROM cicd_webhook_delivery d WHERE d.id = $1", id).Scan)
	if err != nil {
		return nil, dbx.OrNotFoundf(err, biz.ErrWebhookInvalid, "get cicd webhook delivery")
	}
	return d, nil
}

// Purge implements biz.DeliveryRepo.
func (r *deliveryRepo) Purge(ctx context.Context, retention time.Duration, limit int) (int, error) {
	tag, err := r.data.Pool.Exec(ctx,
		"DELETE FROM cicd_webhook_delivery WHERE id IN (SELECT id FROM cicd_webhook_delivery WHERE create_time < now() - make_interval(secs => $1::float8) LIMIT $2)", retention.Seconds(), limit)
	if err != nil {
		return 0, fmt.Errorf("purge cicd webhook deliveries: %w", err)
	}
	return int(tag.RowsAffected()), nil
}

// sqlClaimStamp 认领时刻的定宽写法（UTC）：定宽所以按 C 排序规则的字符串比较就是时间比较，FailStuck 不必解析。
const sqlClaimStamp = `'YYYY-MM-DD"T"HH24:MI:SS"Z"'`

// ClaimStuck implements biz.DeliveryRepo：时间窗两端都有界，走 idx_cicd_webhook_delivery_time。
// 表上没有单独的认领时间列，认领时刻记在原因里（claimPrefix + 时刻 + "）"）。
func (r *deliveryRepo) ClaimStuck(ctx context.Context, from, claimPrefix string, olderThan, window time.Duration, limit int) ([]*biz.WebhookDelivery, error) {
	rows, err := r.data.Pool.Query(ctx,
		`UPDATE cicd_webhook_delivery d SET reason = $2::text || to_char(now() AT TIME ZONE 'UTC', `+sqlClaimStamp+`) || '）' WHERE d.id IN (
		   SELECT id FROM cicd_webhook_delivery WHERE result = $6 AND reason = $1
		     AND create_time < now() - make_interval(secs => $3::float8) AND create_time > now() - make_interval(secs => $4::float8)
		   ORDER BY create_time LIMIT $5 FOR UPDATE SKIP LOCKED)
		 RETURNING `+deliveryColumns, from, claimPrefix, olderThan.Seconds(), window.Seconds(), limit, cc.DeliverySkipped)
	if err != nil {
		return nil, fmt.Errorf("claim stuck cicd webhook deliveries: %w", err)
	}
	defer rows.Close()
	var out []*biz.WebhookDelivery
	for rows.Next() {
		d, err := scanDelivery(rows.Scan)
		if err != nil {
			return nil, err
		}
		out = append(out, d)
	}
	return out, rows.Err()
}

// FailStuck implements biz.DeliveryRepo：按原因里的认领时刻判（不是登记时刻）——别的副本刚认领、还没轮到处理的投递不会被判失败。
// create_time 的下界只为走时间索引。
func (r *deliveryRepo) FailStuck(ctx context.Context, claimPrefix, message string, staleAfter, window time.Duration) (int, error) {
	tag, err := r.data.Pool.Exec(ctx,
		`UPDATE cicd_webhook_delivery SET result = $5, reason = $2
		 WHERE result = $6 AND create_time > now() - make_interval(secs => $4::float8) AND left(reason, char_length($1::text)) = $1::text
		   AND reason COLLATE "C" < ($1::text || to_char((now() - make_interval(secs => $3::float8)) AT TIME ZONE 'UTC', `+sqlClaimStamp+`)) COLLATE "C"`,
		claimPrefix, message, staleAfter.Seconds(), window.Seconds(), cc.DeliveryFailed, cc.DeliverySkipped)
	if err != nil {
		return 0, fmt.Errorf("fail stuck cicd webhook deliveries: %w", err)
	}
	return int(tag.RowsAffected()), nil
}

// ---------------------------------------------------------------------------
// 账号映射
// ---------------------------------------------------------------------------

type identityRepo struct {
	data *basedata.Data
}

// NewIdentityRepo new an identityRepo.
func NewIdentityRepo(data *basedata.Data) *identityRepo { return &identityRepo{data: data} }

// Resolve implements biz.IdentityRepo.
func (r *identityRepo) Resolve(ctx context.Context, sourceID, login, email string) (string, error) {
	var userID string
	err := r.data.Pool.QueryRow(ctx,
		`SELECT user_id::text FROM cicd_identity WHERE source_id = $1 AND ((login <> '' AND login = $2) OR (email <> '' AND $3 <> '' AND lower(email) = lower($3)))
		 ORDER BY manual DESC LIMIT 1`, sourceID, login, email).Scan(&userID)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", nil
	}
	if err != nil {
		return "", fmt.Errorf("resolve cicd identity: %w", err)
	}
	return userID, nil
}

// Put implements biz.IdentityRepo。手动（重新）绑定时清空已记下的代码平台用户 ID（external_id），由下一条评论命令重新核实。
func (r *identityRepo) Put(ctx context.Context, id *biz.Identity) error {
	_, err := r.data.Pool.Exec(ctx,
		`INSERT INTO cicd_identity (source_id, login, email, user_id, manual) VALUES ($1, $2, $3, $4, $5)
		 ON CONFLICT (source_id, login) DO UPDATE SET email = EXCLUDED.email, user_id = EXCLUDED.user_id, manual = EXCLUDED.manual OR cicd_identity.manual, update_time = now(),
		   external_id = CASE WHEN EXCLUDED.manual THEN NULL ELSE cicd_identity.external_id END
		 WHERE NOT cicd_identity.manual OR EXCLUDED.manual`, id.SourceID, id.Login, id.Email, id.UserID, id.Manual)
	if err != nil {
		return fmt.Errorf("put cicd identity: %w", err)
	}
	return nil
}

// logIdentity 记一条绑定变更（与变更同一事务），写进统一变更记录表（audit_event，module = cicd）：对象是
// 「某个代码源上的某个账号」，标识取账号名，scope 是代码源 ID；变更后的持有人、被顶替的原持有人、代码平台用户 ID
// 进明细。actor 是操作人（评论命令触发的验证没有登录态，由调用方给出）。
func logIdentity(ctx context.Context, tx pgx.Tx, sourceID, login, externalID, action, userID, prevUserID, actor string) error {
	detail := map[string]any{}
	for key, value := range map[string]string{"external_id": externalID, "user_id": userID, "prev_user_id": prevUserID} {
		if value != "" {
			detail[key] = value
		}
	}
	sql, args, err := biz.AuditModule().Statement(ctx, auditevent.Entry{
		ObjectType: biz.AuditObjectIdentity, ObjectID: login, ObjectName: login, Scope: sourceID,
		Action: action, Detail: detail, OperatorID: actor,
	})
	if err != nil {
		return fmt.Errorf("build cicd identity change: %w", err)
	}
	if _, err := tx.Exec(ctx, sql, args...); err != nil {
		return fmt.Errorf("log cicd identity change: %w", err)
	}
	return nil
}

// Bind implements biz.IdentityRepo（手填绑定，未验证）。同一事务里：先写入（登录名已被别的用户手动 / 授权绑定则不写、返回
// ErrIdentityTaken；自动匹配出来的映射可以被覆盖），再解除该用户在这个代码源的其它绑定。并发绑定同一登录名时后到的
// 一方等行锁后按已提交的行判定，同样被拒绝。
func (r *identityRepo) Bind(ctx context.Context, sourceID, login, userID string) error {
	return dbx.WithTx(ctx, r.data.Pool, func(tx pgx.Tx) error {
		tag, err := tx.Exec(ctx,
			`INSERT INTO cicd_identity (source_id, login, email, user_id, manual) VALUES ($1, $2, '', $3, true)
			 ON CONFLICT (source_id, login) DO UPDATE SET email = '', user_id = EXCLUDED.user_id, manual = true, verified = false,
			   update_time = now(), external_id = NULL
			 WHERE NOT cicd_identity.manual OR cicd_identity.user_id = EXCLUDED.user_id`, sourceID, login, userID)
		if err != nil {
			return fmt.Errorf("bind cicd identity: %w", err)
		}
		if tag.RowsAffected() == 0 {
			return biz.ErrIdentityTaken
		}
		if _, err := tx.Exec(ctx, "DELETE FROM cicd_identity WHERE source_id = $1 AND user_id = $3 AND manual AND login <> $2", sourceID, login, userID); err != nil {
			return fmt.Errorf("release previous cicd identity: %w", err)
		}
		return logIdentity(ctx, tx, sourceID, login, "", biz.IdentityActionBind, userID, "", userID)
	})
}

// BindVerified implements biz.IdentityRepo。同一事务里锁住相关的行再判定：
//   - 这个登录名上别人的绑定：已验证且记的是另一个代码平台用户 → 拒绝；未验证（手填的声明）→ 顶替；
//   - 这个代码平台用户 ID 名下的旧绑定（改过登录名，或换了平台用户重新验证）、该用户在这个代码源的其它绑定 → 解除。
//
// 并发写入撞上主键或「一个代码平台用户一条已验证绑定」的唯一索引时按已被占用返回。
func (r *identityRepo) BindVerified(ctx context.Context, sourceID string, account biz.SCMAccount, userID string) (string, error) {
	displaced := ""
	err := dbx.WithTx(ctx, r.data.Pool, func(tx pgx.Tx) error {
		rows, err := tx.Query(ctx,
			`SELECT login, user_id::text, manual, verified, COALESCE(external_id, '') FROM cicd_identity
			 WHERE source_id = $1 AND (login = $2 OR (verified AND external_id = $3) OR (user_id = $4 AND manual)) FOR UPDATE`,
			sourceID, account.Login, account.ID, userID)
		if err != nil {
			return fmt.Errorf("lock cicd identities: %w", err)
		}
		type held struct {
			login, userID, externalID string
			manual, verified          bool
		}
		var locked []held
		for rows.Next() {
			var h held
			if err := rows.Scan(&h.login, &h.userID, &h.manual, &h.verified, &h.externalID); err != nil {
				rows.Close()
				return err
			}
			locked = append(locked, h)
		}
		rows.Close()
		if err := rows.Err(); err != nil {
			return err
		}
		action, prev := biz.IdentityActionVerify, ""
		for _, h := range locked {
			if h.userID == userID {
				continue
			}
			sameAccount := h.verified && h.externalID == account.ID
			switch {
			case sameAccount:
				prev = h.userID // 同一个代码平台账号换了平台用户重新验证
			case h.login != account.Login:
			case h.verified:
				return biz.ErrIdentityTaken
			case h.manual:
				action, prev, displaced = biz.IdentityActionTakeover, h.userID, h.userID
			}
		}
		if _, err := tx.Exec(ctx,
			`DELETE FROM cicd_identity WHERE source_id = $1 AND (login = $2 OR (verified AND external_id = $3) OR (user_id = $4 AND manual))`,
			sourceID, account.Login, account.ID, userID); err != nil {
			return fmt.Errorf("replace cicd identities: %w", err)
		}
		if _, err := tx.Exec(ctx,
			`INSERT INTO cicd_identity (source_id, login, email, user_id, manual, verified, external_id) VALUES ($1, $2, '', $3, true, true, $4)`,
			sourceID, account.Login, userID, account.ID); err != nil {
			if dbx.IsUniqueViolation(err) {
				return biz.ErrIdentityTaken
			}
			return fmt.Errorf("insert verified cicd identity: %w", err)
		}
		return logIdentity(ctx, tx, sourceID, account.Login, account.ID, action, userID, prev, userID)
	})
	if err != nil {
		return "", err
	}
	return displaced, nil
}

// Delete implements biz.IdentityRepo.
func (r *identityRepo) Delete(ctx context.Context, sourceID, userID string) error {
	return dbx.WithTx(ctx, r.data.Pool, func(tx pgx.Tx) error {
		rows, err := tx.Query(ctx,
			"DELETE FROM cicd_identity WHERE source_id = $1 AND user_id = $2 RETURNING login, manual, COALESCE(external_id, '')", sourceID, userID)
		if err != nil {
			return fmt.Errorf("delete cicd identity: %w", err)
		}
		type gone struct{ login, externalID string }
		var removed []gone
		for rows.Next() {
			var (
				g      gone
				manual bool
			)
			if err := rows.Scan(&g.login, &manual, &g.externalID); err != nil {
				rows.Close()
				return err
			}
			if manual {
				removed = append(removed, g)
			}
		}
		rows.Close()
		if err := rows.Err(); err != nil {
			return err
		}
		for _, g := range removed {
			if err := logIdentity(ctx, tx, sourceID, g.login, g.externalID, biz.IdentityActionUnbind, userID, "", userID); err != nil {
				return err
			}
		}
		return nil
	})
}

// Release implements biz.IdentityRepo.
func (r *identityRepo) Release(ctx context.Context, sourceID, login, actor string) error {
	return dbx.WithTx(ctx, r.data.Pool, func(tx pgx.Tx) error {
		var userID, externalID string
		err := tx.QueryRow(ctx,
			"DELETE FROM cicd_identity WHERE source_id = $1 AND login = $2 AND manual RETURNING user_id::text, COALESCE(external_id, '')", sourceID, login).
			Scan(&userID, &externalID)
		if err != nil {
			return dbx.OrNotFoundf(err, biz.ErrIdentityNotFound, "release cicd identity")
		}
		return logIdentity(ctx, tx, sourceID, login, externalID, biz.IdentityActionRelease, userID, "", actor)
	})
}

const identityColumns = `source_id::text, login, email, user_id::text, manual, verified, COALESCE(external_id, ''), update_time`

func scanIdentities(rows pgx.Rows) ([]*biz.Identity, error) {
	defer rows.Close()
	var items []*biz.Identity
	for rows.Next() {
		var it biz.Identity
		if err := rows.Scan(&it.SourceID, &it.Login, &it.Email, &it.UserID, &it.Manual, &it.Verified, &it.ExternalID, &it.UpdateTime); err != nil {
			return nil, err
		}
		items = append(items, &it)
	}
	return items, rows.Err()
}

// ByUser implements biz.IdentityRepo.
func (r *identityRepo) ByUser(ctx context.Context, userID string) ([]*biz.Identity, error) {
	rows, err := r.data.Pool.Query(ctx, "SELECT "+identityColumns+" FROM cicd_identity WHERE user_id = $1 ORDER BY source_id, verified DESC, update_time DESC", userID)
	if err != nil {
		return nil, fmt.Errorf("list cicd identities: %w", err)
	}
	return scanIdentities(rows)
}

// List implements biz.IdentityRepo（只列手动 / 授权绑定）。
func (r *identityRepo) List(ctx context.Context, filter biz.IdentityFilter, page, pageSize int64) ([]*biz.Identity, int64, error) {
	cond := dbx.Where().Raw("manual")
	if filter.SourceID != "" {
		cond.And("source_id = ?", filter.SourceID)
	}
	if filter.UserID != "" {
		cond.And("user_id = ?", filter.UserID)
	}
	if filter.Login != "" {
		cond.And("login ILIKE ?", dbx.LikeContains(filter.Login))
	}
	where, args := cond.Build()
	var total int64
	if err := r.data.Pool.QueryRow(ctx, "SELECT count(*) FROM cicd_identity WHERE "+where, args...).Scan(&total); err != nil {
		return nil, 0, fmt.Errorf("count cicd identities: %w", err)
	}
	args = append(args, pageSize, (page-1)*pageSize)
	rows, err := r.data.Pool.Query(ctx, fmt.Sprintf("SELECT "+identityColumns+" FROM cicd_identity WHERE "+where+
		" ORDER BY update_time DESC, source_id, login LIMIT $%d OFFSET $%d", len(args)-1, len(args)), args...)
	if err != nil {
		return nil, 0, fmt.Errorf("list cicd identities: %w", err)
	}
	items, err := scanIdentities(rows)
	return items, total, err
}

// SaveState implements biz.IdentityRepo：插入状态并清理过期行（同一条语句，表不会无限增长）。
func (r *identityRepo) SaveState(ctx context.Context, st *biz.IdentityState) error {
	if _, err := r.data.Pool.Exec(ctx,
		`WITH expired AS (DELETE FROM cicd_identity_state WHERE expire_time < now())
		 INSERT INTO cicd_identity_state (state_hash, source_id, user_id, code_verifier, expire_time) VALUES ($1, $2, $3, $4, $5)`,
		st.Hash, st.SourceID, st.UserID, st.CodeVerifier, st.ExpireTime); err != nil {
		return fmt.Errorf("insert cicd identity state: %w", err)
	}
	return nil
}

// ConsumeState implements biz.IdentityRepo：DELETE … RETURNING 保证一条 state 只被取走一次；已过期的行删掉但不返回。
func (r *identityRepo) ConsumeState(ctx context.Context, hash []byte) (*biz.IdentityState, error) {
	st := biz.IdentityState{Hash: hash}
	err := r.data.Pool.QueryRow(ctx,
		"DELETE FROM cicd_identity_state WHERE state_hash = $1 RETURNING source_id::text, user_id::text, code_verifier, expire_time", hash).
		Scan(&st.SourceID, &st.UserID, &st.CodeVerifier, &st.ExpireTime)
	if err != nil {
		return nil, dbx.OrNotFoundf(err, biz.ErrIdentityStateNotFound, "consume cicd identity state")
	}
	if !st.ExpireTime.After(time.Now()) {
		return nil, biz.ErrIdentityStateNotFound
	}
	return &st, nil
}

// ---------------------------------------------------------------------------
// 设置
// ---------------------------------------------------------------------------

type settingRepo struct {
	data *basedata.Data
}

// NewSettingRepo new a settingRepo.
func NewSettingRepo(data *basedata.Data) *settingRepo { return &settingRepo{data: data} }

// Get implements biz.SettingRepo.
// 经 QueryerFrom：ctx 携带事务句柄（txrun.NewContext）时复用该事务的连接，不带句柄时行为不变。
func (r *settingRepo) Get(ctx context.Context) (*biz.Settings, error) {
	var raw []byte
	err := basedata.QueryerFrom(ctx, r.data.Pool).QueryRow(ctx, "SELECT value FROM cicd_setting WHERE key = $1", biz.SettingMaintenance).Scan(&raw)
	if errors.Is(err, pgx.ErrNoRows) {
		return &biz.Settings{}, nil
	}
	if err != nil {
		return nil, fmt.Errorf("get cicd settings: %w", err)
	}
	var s biz.Settings
	if err := json.Unmarshal(raw, &s); err != nil {
		return nil, fmt.Errorf("decode cicd settings: %w", err)
	}
	return &s, nil
}

// Put implements biz.SettingRepo.
func (r *settingRepo) Put(ctx context.Context, s *biz.Settings, actor string) error {
	raw, err := json.Marshal(s)
	if err != nil {
		return err
	}
	if _, err := r.data.Pool.Exec(ctx,
		`INSERT INTO cicd_setting (key, value, update_user) VALUES ($1, $2, $3)
		 ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value, update_user = EXCLUDED.update_user, update_time = now()`,
		biz.SettingMaintenance, raw, dbx.NilIfEmpty(actor)); err != nil {
		return fmt.Errorf("put cicd settings: %w", err)
	}
	return nil
}

// GetProbe implements biz.SettingRepo.
func (r *settingRepo) GetProbe(ctx context.Context) (*biz.ProbeSettings, error) {
	var raw []byte
	err := r.data.Pool.QueryRow(ctx, "SELECT value FROM cicd_setting WHERE key = $1", cc.SettingProbe).Scan(&raw)
	if errors.Is(err, pgx.ErrNoRows) {
		return &biz.ProbeSettings{}, nil
	}
	if err != nil {
		return nil, fmt.Errorf("get cicd probe settings: %w", err)
	}
	var p biz.ProbeSettings
	if err := json.Unmarshal(raw, &p); err != nil {
		return nil, fmt.Errorf("decode cicd probe settings: %w", err)
	}
	return &p, nil
}

// PutProbe implements biz.SettingRepo.
func (r *settingRepo) PutProbe(ctx context.Context, p *biz.ProbeSettings, actor string) error {
	raw, err := json.Marshal(p)
	if err != nil {
		return err
	}
	if _, err := r.data.Pool.Exec(ctx,
		`INSERT INTO cicd_setting (key, value, update_user) VALUES ($1, $2, $3)
		 ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value, update_user = COALESCE(EXCLUDED.update_user, cicd_setting.update_user), update_time = now()`,
		cc.SettingProbe, raw, dbx.NilIfEmpty(actor)); err != nil {
		return fmt.Errorf("put cicd probe settings: %w", err)
	}
	return nil
}

// ---------------------------------------------------------------------------
// 统计
// ---------------------------------------------------------------------------

type statsRepo struct {
	data *basedata.Data
}

// NewStatsRepo new a statsRepo.
func NewStatsRepo(data *basedata.Data) *statsRepo { return &statsRepo{data: data} }

// Stats implements biz.StatsRepo.
func (r *statsRepo) Stats(ctx context.Context, q biz.StatsQuery, since time.Time) (*biz.Stats, error) {
	cond := dbx.Where().UUIDs("project_id", q.ProjectIDs).And("create_time >= ?", since).And("trigger <> ?", cc.TriggerRelease)
	if q.ProjectID != "" {
		cond.And("project_id = ?", q.ProjectID)
	}
	if q.PipelineID != "" {
		cond.And("pipeline_id = ?", q.PipelineID)
	}
	where, args := cond.Build()
	s := &biz.Stats{Timezone: q.Timezone}
	var p50, p95, queue *float64
	if err := r.data.Pool.QueryRow(ctx,
		`SELECT count(*) FILTER (WHERE status >= 4), count(*) FILTER (WHERE status = 4), count(*) FILTER (WHERE status IN (5, 7)), count(*) FILTER (WHERE status = 6),
		        percentile_cont(0.5) WITHIN GROUP (ORDER BY EXTRACT(EPOCH FROM finish_time - start_time)) FILTER (WHERE status = 4 AND start_time IS NOT NULL),
		        percentile_cont(0.95) WITHIN GROUP (ORDER BY EXTRACT(EPOCH FROM finish_time - start_time)) FILTER (WHERE status = 4 AND start_time IS NOT NULL),
		        avg(EXTRACT(EPOCH FROM start_time - create_time)) FILTER (WHERE start_time IS NOT NULL)
		 FROM cicd_run WHERE `+where, args...).Scan(&s.Total, &s.Succeeded, &s.Failed, &s.Cancelled, &p50, &p95, &queue); err != nil {
		return nil, fmt.Errorf("cicd stats totals: %w", err)
	}
	if p50 != nil {
		s.P50Seconds = int64(*p50)
	}
	if p95 != nil {
		s.P95Seconds = int64(*p95)
	}
	if queue != nil {
		s.AvgQueueSeconds = int64(*queue)
	}
	// 趋势（按 q.Timezone 的自然日；时区名走实参，占位符排在 where 的实参之后）。
	rows, err := r.data.Pool.Query(ctx,
		`SELECT to_char(create_time AT TIME ZONE $`+strconv.Itoa(len(args)+1)+`::text, 'YYYY-MM-DD') AS day, count(*), count(*) FILTER (WHERE status = 4), count(*) FILTER (WHERE status IN (5, 7)),
		        COALESCE(avg(EXTRACT(EPOCH FROM finish_time - start_time)) FILTER (WHERE status = 4 AND start_time IS NOT NULL), 0)
		 FROM cicd_run WHERE `+where+` GROUP BY day ORDER BY day`, append(slices.Clone(args), q.Timezone)...)
	if err != nil {
		return nil, fmt.Errorf("cicd stats trend: %w", err)
	}
	for rows.Next() {
		var p biz.TrendPoint
		var avg float64
		if err := rows.Scan(&p.Day, &p.Total, &p.Succeeded, &p.Failed, &avg); err != nil {
			rows.Close()
			return nil, err
		}
		p.AvgSeconds = int64(avg)
		s.Trend = append(s.Trend, p)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return nil, err
	}
	// 失败分类 / 触发来源分布。
	if s.ByFailureClass, err = r.counts(ctx, "SELECT failure_class, count(*) FROM cicd_run WHERE "+where+" AND status = 5 GROUP BY failure_class ORDER BY 2 DESC", args); err != nil {
		return nil, err
	}
	if s.ByTrigger, err = r.counts(ctx, "SELECT trigger::text, count(*) FROM cicd_run WHERE "+where+" GROUP BY trigger ORDER BY 2 DESC", args); err != nil {
		return nil, err
	}
	// 最常失败的作业（流水线名 / 作业名）。
	jobWhere, jobArgs := dbx.Where().UUIDs("r.project_id", q.ProjectIDs).And("r.create_time >= ?", since).And("j.status = ?", cc.JobFailed).Build()
	if q.PipelineID != "" {
		jobWhere += " AND r.pipeline_id = $" + fmt.Sprint(len(jobArgs)+1)
		jobArgs = append(jobArgs, q.PipelineID)
	}
	if s.TopFailedJobs, err = r.counts(ctx, "SELECT r.pipeline_name || ' / ' || j.name, count(*) FROM cicd_run_job j JOIN cicd_run r ON r.id = j.run_id WHERE "+jobWhere+" GROUP BY 1 ORDER BY 2 DESC LIMIT 10", jobArgs); err != nil {
		return nil, err
	}
	relWhere, relArgs := dbx.Where().UUIDs("project_id", q.ProjectIDs).And("create_time >= ?", since).Build()
	if q.ProjectID != "" {
		relWhere += " AND project_id = $" + fmt.Sprint(len(relArgs)+1)
		relArgs = append(relArgs, q.ProjectID)
	}
	if err := r.data.Pool.QueryRow(ctx, "SELECT count(*) FILTER (WHERE status >= 4), count(*) FILTER (WHERE status = 4) FROM cicd_release WHERE "+relWhere, relArgs...).Scan(&s.ReleasesTotal, &s.ReleasesSucceeded); err != nil {
		return nil, fmt.Errorf("cicd stats releases: %w", err)
	}
	return s, nil
}

func (r *statsRepo) counts(ctx context.Context, query string, args []any) ([]biz.NamedCount, error) {
	rows, err := r.data.Pool.Query(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("cicd stats counts: %w", err)
	}
	defer rows.Close()
	var out []biz.NamedCount
	for rows.Next() {
		var c biz.NamedCount
		if err := rows.Scan(&c.Key, &c.Count); err != nil {
			return nil, err
		}
		c.Name = c.Key
		out = append(out, c)
	}
	return out, rows.Err()
}

// Overview implements biz.StatsRepo.
func (r *statsRepo) Overview(ctx context.Context) (*biz.Overview, error) {
	o := &biz.Overview{}
	var oldest *float64
	if err := r.data.Pool.QueryRow(ctx,
		`SELECT count(*) FILTER (WHERE kind = 1 AND status = 2), EXTRACT(EPOCH FROM now() - min(create_time) FILTER (WHERE kind = 1 AND status = 2)),
		        count(*) FILTER (WHERE status = 3), count(*) FILTER (WHERE status = 9)
		 FROM cicd_run_job WHERE status IN (2, 3, 9)`).Scan(&o.QueuedJobs, &oldest, &o.RunningJobs, &o.UnknownJobs); err != nil {
		return nil, fmt.Errorf("cicd overview jobs: %w", err)
	}
	if oldest != nil {
		o.OldestQueuedSeconds = int64(*oldest)
	}
	if err := r.data.Pool.QueryRow(ctx,
		`SELECT count(*), count(*) FILTER (WHERE last_seen > now() - make_interval(secs => $1) AND enabled),
		        COALESCE(sum(capacity) FILTER (WHERE last_seen > now() - make_interval(secs => $1) AND enabled), 0)
		 FROM cicd_runner WHERE delete_time IS NULL`, biz.RunnerOnlineWindow.Seconds()).Scan(&o.RunnersTotal, &o.RunnersOnline, &o.CapacityTotal); err != nil {
		return nil, fmt.Errorf("cicd overview runners: %w", err)
	}
	if err := r.data.Pool.QueryRow(ctx,
		`SELECT (SELECT count(*) FROM cicd_run WHERE create_time > now() - interval '24 hours' AND trigger <> $1),
		        (SELECT count(*) FROM cicd_run_job WHERE finish_time > now() - interval '24 hours' AND status = 6 AND failure_class = $2),
		        (SELECT count(*) FROM cicd_release WHERE create_time > now() - interval '24 hours'),
		        (SELECT count(*) FROM cicd_release WHERE create_time > now() - interval '24 hours' AND status = 5)`,
		cc.TriggerRelease, cc.FailureInfra).Scan(&o.Runs24h, &o.InfraFailures24h, &o.Releases24h, &o.ReleasesFailed24h); err != nil {
		return nil, fmt.Errorf("cicd overview counts: %w", err)
	}
	if err := r.overviewP2(ctx, o); err != nil {
		return nil, err
	}
	return o, nil
}

// FailedRunsByActor implements biz.StatsRepo.
func (r *statsRepo) FailedRunsByActor(ctx context.Context, actor string, since time.Time, limit int) ([]*biz.Run, error) {
	rows, err := r.data.Pool.Query(ctx, "SELECT "+runColumns+" FROM cicd_run r WHERE r.actor = $1 AND r.status IN (5, 7) AND r.finish_time >= $2 ORDER BY r.finish_time DESC LIMIT $3", actor, since, limit)
	if err != nil {
		return nil, fmt.Errorf("list failed cicd runs: %w", err)
	}
	defer rows.Close()
	var items []*biz.Run
	for rows.Next() {
		run, err := scanRun(rows.Scan)
		if err != nil {
			return nil, err
		}
		items = append(items, run)
	}
	return items, rows.Err()
}
