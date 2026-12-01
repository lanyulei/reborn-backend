package data

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	biz "github.com/lanyulei/reborn/backend/core/internal/biz/notify"
	basedata "github.com/lanyulei/reborn/backend/core/internal/data"
	"github.com/lanyulei/reborn/backend/kit/dbx"
	"github.com/lanyulei/reborn/backend/kit/pluginhost"

	"github.com/jackc/pgerrcode"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// 编译期断言锁住 biz 契约。
var _ biz.ChannelRepo = (*channelRepo)(nil)

// channelRepo 渠道仓储 PostgreSQL 实现；每次写操作同事务 bump notify_cfg_version
// （管道服务 10s 轮询该版本号刷新配置缓存，见 notify-design.md §5.1）。
type channelRepo struct {
	data *basedata.Data
	box  *SecretBox
}

// NewChannelRepo new a channelRepo.
func NewChannelRepo(data *basedata.Data, box *SecretBox) *channelRepo {
	return &channelRepo{data: data, box: box}
}

// mapChannelUniqueViolation 将唯一约束冲突（23505）映射为业务哨兵错误。
func mapChannelUniqueViolation(err error) error {
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) && pgErr.Code == pgerrcode.UniqueViolation {
		if pgErr.ConstraintName == "uk_notify_channel_name" {
			return biz.ErrChannelNameExists
		}
	}
	return err
}

// bumpChannelCfgVersion 同事务递增 notify_channel 的配置版本号（通用实现见
// version.go）。
func bumpChannelCfgVersion(ctx context.Context, tx pgx.Tx) error {
	return bumpCfgVersion(ctx, tx, "notify_channel")
}

// sealChannelSecret 加密渠道凭据；空明文返回 nil（落 NULL，如 webhook 未配密钥）。
func (r *channelRepo) sealChannelSecret(plaintext string) ([]byte, error) {
	if plaintext == "" {
		return nil, nil
	}
	return r.box.Seal(plaintext)
}

// encodeChannelConfig 将类型化配置序列化为 config jsonb（schema 见 §5.1.1）。
func encodeChannelConfig(cfg *biz.ChannelConfig) ([]byte, error) {
	var target any
	switch {
	case cfg.Email != nil:
		target = cfg.Email
	case cfg.Webhook != nil:
		target = cfg.Webhook
	case cfg.Robot != nil:
		target = cfg.Robot
	case cfg.Plugin != nil:
		// 插件自己定义的那部分恒落 JSON 对象（biz 已规整；这里兜住未经 biz 的调用）。
		plugin := *cfg.Plugin
		if len(plugin.Config) == 0 {
			plugin.Config = json.RawMessage("{}")
		}
		target = plugin
	default:
		return nil, fmt.Errorf("encode channel config: no branch set")
	}
	return json.Marshal(target)
}

// decodeChannelConfig 按渠道类型将 config jsonb 严格解码为类型化配置
// （DisallowUnknownFields：落库结构漂移即刻暴露而非静默吞字段）。
//
// 为什么不放宽：更新是「读出渠道 → 整份 config 按本版本的结构体重新编码写回」。容忍未知字段的话，
// 滚动发布期间还没升级的副本能读出一个带新字段的渠道，用户一保存，新字段就被旧结构静默抹掉；报错反而
// 挡住了这次覆盖。因此新增 config 字段受发布顺序约束：先把 core 与 notify 管道全部升级到位，再启用新字段
// （管道侧同样是严格解码，未升级的副本会把这类渠道当作不健康、投递延后）。
func decodeChannelConfig(channelType string, raw []byte) (*biz.ChannelConfig, error) {
	cfg := &biz.ChannelConfig{}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	var err error
	switch channelType {
	case biz.ChannelTypeEmail:
		cfg.Email = &biz.EmailConfig{}
		err = dec.Decode(cfg.Email)
	case biz.ChannelTypeWebhook:
		cfg.Webhook = &biz.WebhookConfig{}
		err = dec.Decode(cfg.Webhook)
	case biz.ChannelTypeDingtalk, biz.ChannelTypeWecom, biz.ChannelTypeFeishu:
		cfg.Robot = &biz.RobotConfig{}
		err = dec.Decode(cfg.Robot)
	case biz.ChannelTypePlugin:
		cfg.Plugin = &biz.PluginChannelConfig{}
		if err = dec.Decode(cfg.Plugin); err == nil {
			// jsonb 的文本输出带空白：还原成去掉多余空白的规范形式，与写入时一致。
			var compact bytes.Buffer
			if err = json.Compact(&compact, cfg.Plugin.Config); err == nil {
				cfg.Plugin.Config = compact.Bytes()
			}
		}
	default:
		return nil, fmt.Errorf("decode channel config: unknown type %q", channelType)
	}
	if err != nil {
		return nil, fmt.Errorf("decode channel config (type %s): %w", channelType, err)
	}
	return cfg, nil
}

// channelSelectColumns 是渠道查询列序（不含 secret——只写不读），与 scanChannel 对应。
const channelSelectColumns = "id, biz_id, type, name, config, rate_limit, enabled, create_time, update_time"

// scanChannel 按列序扫描一行渠道数据并解码为 DO。
func scanChannel(scan func(dest ...any) error) (*biz.Channel, error) {
	var (
		id, bizID, typ, name   string
		cfgRaw, rlRaw          []byte
		enabled                bool
		createTime, updateTime time.Time
	)
	if err := scan(&id, &bizID, &typ, &name, &cfgRaw, &rlRaw, &enabled, &createTime, &updateTime); err != nil {
		return nil, err
	}
	cfg, err := decodeChannelConfig(typ, cfgRaw)
	if err != nil {
		return nil, err
	}
	var rl biz.RateLimit
	if err := json.Unmarshal(rlRaw, &rl); err != nil {
		return nil, fmt.Errorf("decode channel rate_limit: %w", err)
	}
	return &biz.Channel{
		ID:         id,
		BizID:      bizID,
		Type:       typ,
		Name:       name,
		Config:     cfg,
		RateLimit:  rl,
		Enabled:    enabled,
		CreateTime: createTime,
		UpdateTime: updateTime,
	}, nil
}

// pluginShareLockAttempts 对插件登记行加共享锁的尝试次数。替换插件清单是「删掉再插回」：
// 等锁期间旧行被删、同名新行不在本语句的快照里，第一次会落空；换一条语句（新快照）再看一次，
// 才能区分「被替换了」与「真的没了」（与 data/cmdb 的采集源创建同一做法）。
const pluginShareLockAttempts = 2

// lockChannelPlugin 在事务内对插件登记行加共享锁（FOR SHARE），登记行不在返回 biz.ChannelPluginGone。
// 共享锁与插件包删除 / 替换插件清单时的排他锁互斥（见 data/plugin 的 lockBundle）：要么删除方等到
// 本事务提交后在引用检查里看到这个渠道，要么本事务等到对方提交后发现插件已不在——不会留下
// 「渠道在、插件没了」的悬挂引用。
func lockChannelPlugin(ctx context.Context, tx pgx.Tx, name string) error {
	for attempt := 0; attempt < pluginShareLockAttempts; attempt++ {
		var one int
		err := tx.QueryRow(ctx,
			"SELECT 1 FROM plugin_item WHERE name = $1 AND group_code = $2 FOR SHARE", name, pluginhost.GroupNotify).Scan(&one)
		switch {
		case err == nil:
			return nil
		case !errors.Is(err, pgx.ErrNoRows):
			return fmt.Errorf("lock notify plugin %s: %w", name, err)
		}
	}
	return biz.ChannelPluginGone(name)
}

// PluginsInUse implements biz.PluginUsageRepo：names 中仍被未删除的插件渠道引用的插件名（去重、升序）。
func (r *channelRepo) PluginsInUse(ctx context.Context, names []string) ([]string, error) {
	if len(names) == 0 {
		return nil, nil
	}
	rows, err := r.data.Pool.Query(ctx,
		"SELECT DISTINCT config->>'plugin' AS plugin FROM notify_channel"+
			" WHERE type = $2 AND config->>'plugin' = ANY($1) AND delete_time IS NULL ORDER BY plugin", names, biz.ChannelTypePlugin)
	if err != nil {
		return nil, fmt.Errorf("list notify plugins in use: %w", err)
	}
	return pgx.CollectRows(rows, pgx.RowTo[string])
}

// CreateChannel implements biz.ChannelRepo：落库（secret 加密）并同事务 bump 版本。插件渠道在同一
// 事务里先对插件登记行加共享锁复查（见 lockChannelPlugin）；其余类型不经过这一步。
func (r *channelRepo) CreateChannel(ctx context.Context, ch *biz.Channel) error {
	cfgJSON, err := encodeChannelConfig(ch.Config)
	if err != nil {
		return err
	}
	rlJSON, err := json.Marshal(ch.RateLimit)
	if err != nil {
		return fmt.Errorf("encode channel rate_limit: %w", err)
	}
	secret, err := r.sealChannelSecret(ch.Secret)
	if err != nil {
		return err
	}
	signSecret, err := r.sealChannelSecret(ch.SignSecret)
	if err != nil {
		return err
	}
	return dbx.WithTx(ctx, r.data.Pool, func(tx pgx.Tx) error {
		if ch.Type == biz.ChannelTypePlugin {
			if ch.Config.Plugin == nil {
				return fmt.Errorf("create plugin channel: config has no plugin branch")
			}
			if err := lockChannelPlugin(ctx, tx, ch.Config.Plugin.Plugin); err != nil {
				return err
			}
		}
		if _, err := tx.Exec(ctx,
			`INSERT INTO notify_channel
			     (id, biz_id, type, name, config, secret, sign_secret, rate_limit, enabled, create_time, update_time, create_user, update_user)
			 VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $12)`,
			ch.ID, ch.BizID, ch.Type, ch.Name, cfgJSON, secret, signSecret, rlJSON, ch.Enabled, ch.CreateTime, ch.UpdateTime, operatorArg(ctx)); err != nil {
			return mapChannelUniqueViolation(err)
		}
		return bumpChannelCfgVersion(ctx, tx)
	})
}

// UpdateChannel implements biz.ChannelRepo：动态 SET 只允许静态列名白名单；
// secret 为 nil 不更新（保留旧密文）；无可更新字段时幂等 no-op。
func (r *channelRepo) UpdateChannel(ctx context.Context, id string, upd biz.ChannelUpdate) error {
	sets := make([]string, 0, 5)
	args := make([]any, 0, 6)
	add := func(column string, value any) {
		args = append(args, value)
		sets = append(sets, column+" = $"+strconv.Itoa(len(args)))
	}
	if upd.Name != nil {
		add("name", *upd.Name)
	}
	if upd.Config != nil {
		cfgJSON, err := encodeChannelConfig(upd.Config)
		if err != nil {
			return err
		}
		add("config", cfgJSON)
	}
	if upd.RateLimit != nil {
		rlJSON, err := json.Marshal(*upd.RateLimit)
		if err != nil {
			return fmt.Errorf("encode channel rate_limit: %w", err)
		}
		add("rate_limit", rlJSON)
	}
	if upd.Enabled != nil {
		add("enabled", *upd.Enabled)
	}
	if upd.Secret != nil {
		secret, err := r.sealChannelSecret(*upd.Secret)
		if err != nil {
			return err
		}
		add("secret", secret)
	}
	if upd.SignSecret != nil {
		// 空串 → sealChannelSecret 返回 nil → 列落 NULL（清除签名）。
		signSecret, err := r.sealChannelSecret(*upd.SignSecret)
		if err != nil {
			return err
		}
		add("sign_secret", signSecret)
	}
	if len(sets) == 0 {
		return nil
	}
	add("update_user", operatorArg(ctx))

	args = append(args, id)
	query := "UPDATE notify_channel SET " + strings.Join(sets, ", ") +
		", update_time = now() WHERE id = $" + strconv.Itoa(len(args)) + " AND delete_time IS NULL"
	return dbx.WithTx(ctx, r.data.Pool, func(tx pgx.Tx) error {
		tag, err := tx.Exec(ctx, query, args...)
		if err != nil {
			return mapChannelUniqueViolation(err)
		}
		if tag.RowsAffected() == 0 {
			return biz.ErrChannelNotFound
		}
		return bumpChannelCfgVersion(ctx, tx)
	})
}

// DeleteChannel implements biz.ChannelRepo：软删并同事务 bump 版本。
func (r *channelRepo) DeleteChannel(ctx context.Context, id string) error {
	return dbx.WithTx(ctx, r.data.Pool, func(tx pgx.Tx) error {
		tag, err := tx.Exec(ctx,
			"UPDATE notify_channel SET delete_time = now(), update_time = now(), delete_user = $2"+
				" WHERE id = $1 AND delete_time IS NULL", id, operatorArg(ctx))
		if err != nil {
			return fmt.Errorf("soft delete channel: %w", err)
		}
		if tag.RowsAffected() == 0 {
			return biz.ErrChannelNotFound
		}
		// 锁内复查路由引用：biz 层的检查在事务之外，与此并发的「建路由」可能在检查之后才提交。建路由
		// 在事务内对渠道行加共享锁（见 lockRouteChannels），与上面的行锁互斥——走到这里时要么对方已
		// 提交（这里数得到并拒绝），要么它随后会看到渠道已删除而失败，不会留下指向已删渠道的悬挂绑定。
		var n int64
		if err := tx.QueryRow(ctx, routesUsingChannelSQL, id).Scan(&n); err != nil {
			return fmt.Errorf("count routes using channel: %w", err)
		}
		if n > 0 {
			return fmt.Errorf("%w: %d route(s)", biz.ErrChannelInUse, n)
		}
		return bumpChannelCfgVersion(ctx, tx)
	})
}

// GetChannel implements biz.ChannelRepo。
func (r *channelRepo) GetChannel(ctx context.Context, id string) (*biz.Channel, error) {
	row := r.data.Pool.QueryRow(ctx,
		"SELECT "+channelSelectColumns+" FROM notify_channel WHERE id = $1 AND delete_time IS NULL", id)
	ch, err := scanChannel(row.Scan)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, biz.ErrChannelNotFound
		}
		return nil, fmt.Errorf("get channel: %w", err)
	}
	return ch, nil
}

// ChannelBiz implements biz.ChannelRepo：不带软删过滤——渠道删掉之后，它的任务 / 死信仍按这个 biz 判数据范围。
func (r *channelRepo) ChannelBiz(ctx context.Context, id string) (string, error) {
	var bizID string
	err := r.data.Pool.QueryRow(ctx, "SELECT biz_id FROM notify_channel WHERE id = $1", id).Scan(&bizID)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return "", biz.ErrChannelNotFound
		}
		return "", fmt.Errorf("get channel biz: %w", err)
	}
	return bizID, nil
}

// ListChannelsByIDs implements biz.ChannelRepo：单条查询 ID 集合内的未删除
// 渠道（缺失 ID 不报错，由调用方比对）；空输入不查库。
func (r *channelRepo) ListChannelsByIDs(ctx context.Context, ids []string) ([]*biz.Channel, error) {
	if len(ids) == 0 {
		return nil, nil
	}
	rows, err := r.data.Pool.Query(ctx,
		"SELECT "+channelSelectColumns+" FROM notify_channel WHERE id = ANY($1::uuid[]) AND delete_time IS NULL", ids)
	if err != nil {
		return nil, fmt.Errorf("list channels by ids: %w", err)
	}
	defer rows.Close()

	channels := make([]*biz.Channel, 0, len(ids))
	for rows.Next() {
		ch, err := scanChannel(rows.Scan)
		if err != nil {
			return nil, fmt.Errorf("scan channel: %w", err)
		}
		channels = append(channels, ch)
	}
	return channels, rows.Err()
}

// ListChannels implements biz.ChannelRepo：条件过滤 + 分页，两条参数化查询。
func (r *channelRepo) ListChannels(ctx context.Context, filter biz.ChannelFilter, page, pageSize int64) ([]*biz.Channel, int64, error) {
	where := []string{"delete_time IS NULL"}
	args := make([]any, 0, 5)
	if filter.BizID != "" {
		args = append(args, filter.BizID)
		where = append(where, "biz_id = $"+strconv.Itoa(len(args)))
	}
	if filter.Keyword != "" {
		args = append(args, dbx.LikeContains(filter.Keyword))
		n := strconv.Itoa(len(args))
		where = append(where, "(name ILIKE $"+n+" OR type ILIKE $"+n+")")
	}
	if filter.Type != nil {
		args = append(args, *filter.Type)
		where = append(where, "type = $"+strconv.Itoa(len(args)))
	}
	if filter.Enabled != nil {
		args = append(args, *filter.Enabled)
		where = append(where, "enabled = $"+strconv.Itoa(len(args)))
	}
	whereClause := strings.Join(where, " AND ")

	var total int64
	if err := r.data.Pool.QueryRow(ctx,
		"SELECT count(*) FROM notify_channel WHERE "+whereClause, args...).Scan(&total); err != nil {
		return nil, 0, fmt.Errorf("count channels: %w", err)
	}
	if total == 0 {
		return nil, 0, nil
	}

	args = append(args, pageSize, (page-1)*pageSize)
	query := "SELECT " + channelSelectColumns + " FROM notify_channel WHERE " + whereClause +
		" ORDER BY create_time DESC, id DESC LIMIT $" + strconv.Itoa(len(args)-1) +
		" OFFSET $" + strconv.Itoa(len(args))
	rows, err := r.data.Pool.Query(ctx, query, args...)
	if err != nil {
		return nil, 0, fmt.Errorf("list channels: %w", err)
	}
	defer rows.Close()

	channels := make([]*biz.Channel, 0, pageSize)
	for rows.Next() {
		ch, err := scanChannel(rows.Scan)
		if err != nil {
			return nil, 0, fmt.Errorf("scan channel: %w", err)
		}
		channels = append(channels, ch)
	}
	return channels, total, rows.Err()
}
