package data

import (
	"context"
	"fmt"
	"strconv"

	biz "github.com/lanyulei/reborn/backend/core/internal/biz/cicd"
	basedata "github.com/lanyulei/reborn/backend/core/internal/data"
	cc "github.com/lanyulei/reborn/backend/kit/cicdcontract"
	"github.com/lanyulei/reborn/backend/kit/dbx"
)

var _ biz.DoraRepo = (*doraRepo)(nil)

// doraRepo DORA 指标的只读查询。
type doraRepo struct {
	data *basedata.Data
}

// NewDoraRepo new a doraRepo.
func NewDoraRepo(data *basedata.Data) *doraRepo { return &doraRepo{data: data} }

// 发布状态 / 类型的 SQL 字面量（只在本文件用）。
var (
	doraSucceeded = strconv.Itoa(int(cc.ReleaseSucceeded))
	doraFailed    = strconv.Itoa(int(cc.ReleaseFailed))
	doraRejected  = strconv.Itoa(int(cc.ReleaseRejected))
	doraCancelled = strconv.Itoa(int(cc.ReleaseCancelled))
	doraDeploy    = strconv.Itoa(int(cc.ReleaseDeploy))
	doraRollback  = strconv.Itoa(int(cc.ReleaseRollback))
)

// doraAggColumns 一组部署（CTE m 的行）的聚合列，顺序与 scanDoraAgg 对应。
var doraAggColumns = `count(*) FILTER (WHERE m.status = ` + doraSucceeded + `) AS c1,
	count(*) FILTER (WHERE m.status = ` + doraFailed + `) AS c2,
	count(*) FILTER (WHERE m.rolled_back) AS c3,
	count(*) FILTER (WHERE m.status = ` + doraSucceeded + ` AND m.approx) AS c4,
	count(*) FILTER (WHERE m.failure AND m.restore_s IS NULL) AS c5,
	percentile_cont(0.5) WITHIN GROUP (ORDER BY m.lead_s) FILTER (WHERE m.status = ` + doraSucceeded + `) AS p1,
	percentile_cont(0.9) WITHIN GROUP (ORDER BY m.lead_s) FILTER (WHERE m.status = ` + doraSucceeded + `) AS p2,
	percentile_cont(0.5) WITHIN GROUP (ORDER BY m.restore_s) FILTER (WHERE m.failure) AS p3`

// Dora implements biz.DoraRepo：一条语句算出两个窗口的汇总、本窗口的走势与应用排行。
//
//   - rbk：范围内的回滚发布按「被它替换掉的那次发布」（previous_release_id，回滚发布记的正是它）归并，取最早的发起时间；
//     驳回 / 取消的回滚不算。previous_release_id 是绑定上「当前成功的发布」：部署 B 失败后回滚到 A，回滚记的
//     previous 仍是健康的 A（也正是回滚目标）——只有回滚的版本与被替换的发布不同（真的离开了它）才算它被回滚，
//     否则 A 会被误记为失败（那次失败已由 B 自己计一次）。
//   - base：窗口内已结束的部署（经 cicd_environment 按类别收窄），并判定「成功后被回滚」：带自动回滚标记，或在它
//     结束后 24 小时内有回滚发布指向它。
//   - m：给每条失败补上恢复时间——同应用同环境下一次成功的部署 / 回滚的结束时间（相关子查询只对失败行执行，
//     走部分索引 idx_cicd_release_restore）。
//
// 三个 CTE 各算一次，三段聚合共用；项目 / 应用范围同时下推到 rbk 与 base。
func (r *doraRepo) Dora(ctx context.Context, s biz.DoraScope) (*biz.DoraRows, error) {
	c := dbx.Where()
	class, prev, start, end := c.Add(s.EnvClass), c.Add(s.PrevStart)+"::timestamptz", c.Add(s.Start)+"::timestamptz", c.Add(s.End)+"::timestamptz"
	bucket, tz := c.Add(s.Bucket)+"::text", c.Add(biz.DoraTimezone)+"::text"
	// scope 项目 / 应用范围（同一实参在两处引用，显式转型）。
	var scope string
	if len(s.ProjectIDs) > 0 {
		scope += " AND r.project_id = ANY(" + c.Add(s.ProjectIDs) + "::uuid[])"
	}
	if s.AppID != "" {
		scope += " AND r.app_id = " + c.Add(s.AppID) + "::uuid"
	}
	query := `WITH rbk AS (
	SELECT r.previous_release_id AS id, min(r.create_time) AS first_time
	FROM cicd_release r
	JOIN cicd_release x ON x.id = r.previous_release_id AND x.version_id IS DISTINCT FROM r.version_id
	WHERE r.kind = ` + doraRollback + ` AND r.previous_release_id IS NOT NULL AND r.status NOT IN (` + doraRejected + `, ` + doraCancelled + `)
	  AND r.create_time >= ` + prev + scope + `
	GROUP BY r.previous_release_id
), base AS MATERIALIZED (
	SELECT r.id, r.app_id, r.env_id, r.status, r.finish_time, r.finish_time >= ` + start + ` AS cur,
	       CASE WHEN v.id IS NOT NULL THEN GREATEST(EXTRACT(EPOCH FROM r.finish_time - COALESCE(v.commit_time, v.create_time)), 0)::float8 END AS lead_s,
	       (v.id IS NOT NULL AND v.commit_time IS NULL) AS approx,
	       (r.status = ` + doraSucceeded + ` AND (r.rolled_back_by IS NOT NULL OR COALESCE(rbk.first_time <= r.finish_time + interval '24 hours', false))) AS rolled_back
	FROM cicd_environment e
	JOIN cicd_release r ON r.env_id = e.id
	LEFT JOIN cicd_version v ON v.id = r.version_id
	LEFT JOIN rbk ON rbk.id = r.id
	WHERE e.class = ` + class + ` AND r.finish_time >= ` + prev + ` AND r.finish_time < ` + end + ` AND r.kind = ` + doraDeploy + `
	  AND (r.status = ` + doraSucceeded + ` OR (r.status = ` + doraFailed + ` AND r.start_time IS NOT NULL))` + scope + `
), m AS MATERIALIZED (
	SELECT b.*, f.failure,
	       CASE WHEN f.failure THEN (
	            SELECT EXTRACT(EPOCH FROM n.finish_time - b.finish_time)::float8 FROM cicd_release n
	            WHERE n.app_id = b.app_id AND n.env_id = b.env_id AND n.status = ` + doraSucceeded + `
	              AND n.kind IN (` + doraDeploy + `, ` + doraRollback + `) AND n.finish_time > b.finish_time
	            ORDER BY n.finish_time LIMIT 1) END AS restore_s
	FROM base b CROSS JOIN LATERAL (SELECT (b.status = ` + doraFailed + ` OR b.rolled_back) AS failure) f
)
SELECT 'summary' AS section, CASE WHEN m.cur THEN 'current' ELSE 'previous' END AS key, '' AS app_name, '' AS project_name, ` + doraAggColumns + `
FROM m GROUP BY m.cur
UNION ALL
SELECT 'trend', to_char(date_trunc(` + bucket + `, m.finish_time AT TIME ZONE ` + tz + `), 'YYYY-MM-DD') AS key, '', '', ` + doraAggColumns + `
FROM m WHERE m.cur GROUP BY 2
UNION ALL
SELECT 'app', t.app_id::text, COALESCE(a.name, ''), COALESCE(p.name, ''), t.c1, t.c2, t.c3, t.c4, t.c5, t.p1, t.p2, t.p3
FROM (SELECT m.app_id, ` + doraAggColumns + ` FROM m WHERE m.cur GROUP BY m.app_id ORDER BY 2 DESC, m.app_id LIMIT 20) t
LEFT JOIN cicd_application a ON a.id = t.app_id
LEFT JOIN cicd_project p ON p.id = a.project_id
ORDER BY 1, 5 DESC, 2`
	rows, err := r.data.Pool.Query(ctx, query, c.Args()...)
	if err != nil {
		return nil, fmt.Errorf("query cicd dora: %w", err)
	}
	defer rows.Close()
	out := &biz.DoraRows{}
	for rows.Next() {
		var section, key, appName, projectName string
		var a biz.DoraAgg
		if err := rows.Scan(&section, &key, &appName, &projectName, &a.Deployments, &a.Failed, &a.RolledBack, &a.LeadApprox, &a.Unrestored, &a.LeadP50, &a.LeadP90, &a.RestoreP50); err != nil {
			return nil, fmt.Errorf("scan cicd dora: %w", err)
		}
		switch {
		case section == "summary" && key == "current":
			out.Current = a
		case section == "summary":
			out.Previous = a
		case section == "trend":
			out.Trend = append(out.Trend, biz.DoraBucketAgg{BucketStart: key, DoraAgg: a})
		default:
			out.Apps = append(out.Apps, biz.DoraAppAgg{AppID: key, AppName: appName, ProjectName: projectName, DoraAgg: a})
		}
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("query cicd dora: %w", err)
	}
	return out, nil
}
