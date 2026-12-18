package data

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	biz "github.com/lanyulei/reborn/backend/core/internal/biz/provision"
	basedata "github.com/lanyulei/reborn/backend/core/internal/data"
	"github.com/lanyulei/reborn/backend/kit/dbx"
	"github.com/lanyulei/reborn/backend/kit/idgen"
	pc "github.com/lanyulei/reborn/backend/kit/provisioncontract"
	"github.com/lanyulei/reborn/backend/kit/txrun"
	"github.com/lanyulei/reborn/backend/kit/workq"

	"github.com/jackc/pgx/v5"
)

var (
	_ biz.DriftRepo      = (*driftRepo)(nil)
	_ biz.ResolutionRepo = (*resolutionRepo)(nil)
	_ biz.WaiverRepo     = (*waiverRepo)(nil)
)

// jsonOrNull 可空的变更集列的实参：nil 落 NULL。
func jsonOrNull(cs *pc.ChangeSet) any {
	if cs == nil {
		return nil
	}
	return dbx.JSON[*pc.ChangeSet]{V: cs}
}

// ---------------------------------------------------------------------------
// 漂移项
// ---------------------------------------------------------------------------

// driftColumns 漂移项的列序（d = 漂移项，s = 栈）。
const (
	driftColumns = `d.id::text, d.stack_id::text, s.name, d.kind, d.source, d.certainty, d.status, d.fingerprint, d.address,
	d.resource_type, d.external_id, d.action, d.attributes, d.detail, COALESCE(d.run_id::text, ''), d.seen_count,
	d.first_time, d.last_time, d.resolution, COALESCE(d.resolution_id::text, ''), COALESCE(d.resolve_user::text, ''),
	d.resolve_note, d.resolve_time, d.adopt_values, d.adopt_blocker, COALESCE(s.project_id::text, '')`
	driftFrom = `provision_drift d JOIN provision_stack s ON s.id = d.stack_id`
)

func scanDrift(scan func(dest ...any) error) (*biz.Drift, error) {
	var (
		d      biz.Drift
		detail []byte
		adopt  dbx.JSON[map[string]json.RawMessage]
	)
	if err := scan(&d.ID, &d.StackID, &d.StackName, &d.Kind, &d.Source, &d.Certainty, &d.Status, &d.Fingerprint, &d.Address,
		&d.ResourceType, &d.ExternalID, &d.Action, &d.Attributes, &detail, &d.RunID, &d.SeenCount, &d.FirstTime, &d.LastTime,
		&d.Resolution, &d.ResolutionID, &d.ResolveUser, &d.ResolveNote, &d.ResolveTime, &adopt, &d.AdoptBlocker, &d.ProjectID); err != nil {
		return nil, err
	}
	d.Detail = json.RawMessage(detail)
	if len(adopt.V) > 0 {
		d.AdoptValues = adopt.V
	}
	return &d, nil
}

type driftRepo struct {
	data *basedata.Data
}

// NewDriftRepo new a driftRepo.
func NewDriftRepo(data *basedata.Data) *driftRepo { return &driftRepo{data: data} }

// List implements biz.DriftRepo。待处理的排在前面，其次按最近发现时间。
func (r *driftRepo) List(ctx context.Context, f biz.DriftFilter) ([]*biz.Drift, int64, error) {
	cond := dbx.Where().And("s.delete_time IS NULL")
	if f.StackID != "" {
		cond.And("d.stack_id = ?", f.StackID)
	}
	if f.Status != "" {
		cond.And("d.status = ?", f.Status)
	}
	if f.Kind != "" {
		cond.And("d.kind = ?", f.Kind)
	}
	scopeStacks(cond, "s", f.Projects)
	items := make([]*biz.Drift, 0, f.PageSize)
	total, err := dbx.Page(ctx, queryer(ctx, r.data), dbx.PageQuery{
		Name: "provision drifts", Select: driftColumns, From: driftFrom, Where: cond,
		Sort: dbx.Sort{"": "(d.status = '" + pc.DriftOpen + "') DESC, d.last_time DESC, d.id DESC"}, Page: f.Page, Size: f.PageSize,
		Scan: func(rows pgx.Rows) error {
			item, err := scanDrift(rows.Scan)
			if err != nil {
				return err
			}
			items = append(items, item)
			return nil
		},
	})
	return items, total, err
}

// ByIDs implements biz.DriftRepo.
func (r *driftRepo) ByIDs(ctx context.Context, stackID string, ids []string) ([]*biz.Drift, error) {
	rows, err := queryer(ctx, r.data).Query(ctx,
		"SELECT "+driftColumns+" FROM "+driftFrom+" WHERE d.stack_id = $1 AND d.id = ANY($2::uuid[]) ORDER BY d.id", stackID, uuids(ids))
	if err != nil {
		return nil, fmt.Errorf("query provision drifts by ids: %w", err)
	}
	defer rows.Close()
	out := make([]*biz.Drift, 0, len(ids))
	for rows.Next() {
		item, err := scanDrift(rows.Scan)
		if err != nil {
			return nil, fmt.Errorf("scan provision drift: %w", err)
		}
		out = append(out, item)
	}
	return out, rows.Err()
}

// OpenIDs implements biz.DriftRepo.
func (r *driftRepo) OpenIDs(ctx context.Context, stackID, kind string, limit int) ([]string, error) {
	rows, err := queryer(ctx, r.data).Query(ctx,
		`SELECT id::text FROM provision_drift WHERE stack_id = $1 AND status = $2 AND kind = $3 ORDER BY first_time, id LIMIT $4`,
		stackID, pc.DriftOpen, kind, limit)
	if err != nil {
		return nil, fmt.Errorf("query open provision drifts: %w", err)
	}
	defer rows.Close()
	out := []string{}
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return nil, fmt.Errorf("scan open provision drift: %w", err)
		}
		out = append(out, id)
	}
	return out, rows.Err()
}

// driftRow Upsert 一行的 JSON 形态（jsonb_to_recordset 的输入；键名即列名）。
type driftRow struct {
	ID           string          `json:"id"`
	Kind         string          `json:"kind"`
	Source       string          `json:"source"`
	Certainty    string          `json:"certainty"`
	Fingerprint  string          `json:"fingerprint"`
	Address      string          `json:"address"`
	ResourceType string          `json:"resource_type"`
	ExternalID   string          `json:"external_id"`
	Action       string          `json:"action"`
	Attributes   []string        `json:"attributes"`
	Detail       json.RawMessage `json:"detail"`
	AdoptValues  json.RawMessage `json:"adopt_values"`
	AdoptBlocker string          `json:"adopt_blocker"`
}

// 漂移项各文本列的宽度（与迁移 0194 一致）：超出的截断，不让一条超长的地址挡住整批写入。
const (
	driftFingerprintMax = 700
	driftAddressMax     = 512
	driftTypeMax        = 128
	driftExternalMax    = 255
	driftBlockerMax     = 255
)

// Upsert implements biz.DriftRepo。一条语句整批写入：撞上「栈内同一个去重键至多一条待处理」的部分唯一索引时并进
// 已有的那条。调用方持有栈行锁，同一个栈不会有两个事务同时写；唯一索引是最后防线。
func (r *driftRepo) Upsert(ctx context.Context, tx txrun.Tx, stackID, runID string, items []biz.DriftSeen) (int64, error) {
	if len(items) == 0 {
		return 0, nil
	}
	rows := make([]driftRow, 0, len(items))
	seen := make(map[string]struct{}, len(items))
	for i := range items {
		it := &items[i]
		fp := workq.Truncate(it.Fingerprint, driftFingerprintMax)
		if _, dup := seen[fp]; dup {
			// 同一批里重复的去重键只留第一条（ON CONFLICT 不能在一条语句里两次命中同一行）。
			continue
		}
		seen[fp] = struct{}{}
		id, err := idgen.NewID()
		if err != nil {
			return 0, err
		}
		row := driftRow{
			ID: id, Kind: it.Kind, Source: it.Source, Certainty: it.Certainty, Fingerprint: fp,
			Address: workq.Truncate(it.Address, driftAddressMax), ResourceType: workq.Truncate(it.ResourceType, driftTypeMax),
			ExternalID: workq.Truncate(it.ExternalID, driftExternalMax), Action: it.Action, Attributes: it.Attributes, Detail: it.Detail,
			AdoptBlocker: workq.Truncate(it.AdoptBlocker, driftBlockerMax), AdoptValues: json.RawMessage(`{}`),
		}
		if row.Attributes == nil {
			row.Attributes = []string{}
		}
		if len(row.Detail) == 0 {
			row.Detail = json.RawMessage(`{}`)
		}
		if len(it.AdoptValues) > 0 {
			raw, err := json.Marshal(it.AdoptValues)
			if err != nil {
				return 0, fmt.Errorf("encode adopt values: %w", err)
			}
			row.AdoptValues = raw
		}
		rows = append(rows, row)
	}
	var inserted int64
	err := tx.QueryRow(ctx,
		`WITH up AS (
		   INSERT INTO provision_drift (id, stack_id, kind, source, certainty, fingerprint, address, resource_type,
		     external_id, action, attributes, detail, run_id, adopt_values, adopt_blocker)
		   SELECT x.id, $1, x.kind, x.source, x.certainty, x.fingerprint, x.address, x.resource_type, x.external_id,
		          x.action, x.attributes, x.detail, $3::uuid, x.adopt_values, x.adopt_blocker
		     FROM jsonb_to_recordset($2::jsonb) AS x(id uuid, kind text, source text, certainty text, fingerprint text,
		          address text, resource_type text, external_id text, action text, attributes text[], detail jsonb,
		          adopt_values jsonb, adopt_blocker text)
		   ON CONFLICT (stack_id, fingerprint) WHERE status = 'open' DO UPDATE
		      SET seen_count = provision_drift.seen_count + 1, last_time = now(), action = EXCLUDED.action,
		          attributes = EXCLUDED.attributes, detail = EXCLUDED.detail, external_id = EXCLUDED.external_id,
		          adopt_values = EXCLUDED.adopt_values, adopt_blocker = EXCLUDED.adopt_blocker,
		          resource_type = EXCLUDED.resource_type, run_id = COALESCE(EXCLUDED.run_id, provision_drift.run_id),
		          certainty = CASE WHEN EXCLUDED.certainty = 'confirmed' THEN 'confirmed' ELSE provision_drift.certainty END
		   RETURNING (xmax = 0) AS created)
		 SELECT count(*) FILTER (WHERE created) FROM up`,
		stackID, dbx.JSON[[]driftRow]{V: rows}, dbx.NilIfEmpty(runID)).Scan(&inserted)
	if err != nil {
		return 0, fmt.Errorf("upsert provision drifts: %w", err)
	}
	return inserted, nil
}

// Close implements biz.DriftRepo。只动待处理的行（条件更新）：两个事务同时处理同一条，恰有一个生效。
func (r *driftRepo) Close(ctx context.Context, tx txrun.Tx, stackID string, sel biz.DriftSelect, c biz.DriftClose) (int64, error) {
	a := sqlArgs{args: []any{stackID}}
	where := ""
	if len(sel.Kinds) > 0 {
		where += " AND d.kind = ANY(" + a.add(sel.Kinds) + "::text[])"
	}
	if len(sel.Sources) > 0 {
		where += " AND d.source = ANY(" + a.add(sel.Sources) + "::text[])"
	}
	if sel.IDs != nil {
		where += " AND d.id = ANY(" + a.add(sel.IDs) + "::uuid[])"
	}
	if len(sel.ExceptFingerprints) > 0 {
		where += " AND d.fingerprint <> ALL(" + a.add(sel.ExceptFingerprints) + "::text[])"
	}
	match := "(TRUE" + where + ")"
	if sel.WithWrites {
		// 同一条语句里的子查询看到的是语句开始时的快照：属性差异项此刻都还待处理。
		match += ` OR (d.kind = '` + pc.DriftExternalWrite + `' AND d.external_id <> '' AND d.external_id IN (
			SELECT a.external_id FROM provision_drift a
			 WHERE a.stack_id = $1 AND a.status = '` + pc.DriftOpen + `' AND a.kind = '` + pc.DriftAttribute + `'))`
	}
	n, err := tx.Exec(ctx,
		`UPDATE provision_drift d SET status = `+a.add(c.Status)+`, resolution = `+a.add(c.Resolution)+
			`, resolution_id = `+a.add(dbx.NilIfEmpty(c.ResolutionID))+`::uuid, resolve_user = `+a.add(dbx.NilIfEmpty(c.User))+
			`::uuid, resolve_note = `+a.add(workq.Truncate(c.Note, 512))+`, resolve_time = now()
		  WHERE d.stack_id = $1 AND d.status = '`+pc.DriftOpen+`' AND (`+match+`)`, a.args...)
	if err != nil {
		return 0, fmt.Errorf("close provision drifts: %w", err)
	}
	return n, nil
}

// Counts implements biz.DriftRepo。走部分唯一索引 uk_provision_drift_open（stack_id 前缀、只含待处理的行）。
func (r *driftRepo) Counts(ctx context.Context, stackID string) (biz.DriftCounts, error) {
	var c biz.DriftCounts
	err := queryer(ctx, r.data).QueryRow(ctx,
		`SELECT count(*) FILTER (WHERE kind = $2)::int,
		        count(*) FILTER (WHERE kind <> $2 AND certainty = $3)::int,
		        count(*) FILTER (WHERE kind <> $2 AND certainty <> $3)::int
		   FROM provision_drift WHERE stack_id = $1 AND status = $4`,
		stackID, pc.DriftAttribute, pc.CertaintyConfirmed, pc.DriftOpen).Scan(&c.Attribute, &c.Blocking, &c.Suspected)
	if err != nil {
		return c, fmt.Errorf("count open provision drifts: %w", err)
	}
	return c, nil
}

// ---------------------------------------------------------------------------
// 处理申请
// ---------------------------------------------------------------------------

// resolutionColumns 处理申请的列序（r = 申请，s = 栈）。
const (
	resolutionColumns = `r.id::text, r.stack_id::text, s.name, r.kind, r.status, r.drift_ids::text[], r.waivers, r.reason,
	r.fail_reason, r.request_user::text, COALESCE(r.review_user::text, ''), r.review_note, r.review_time,
	COALESCE(r.run_id::text, ''), COALESCE(r.plan_id::text, ''), r.variables, COALESCE(r.revision_id::text, ''),
	r.create_time, r.done_time, COALESCE(s.project_id::text, '')`
	resolutionFrom = `provision_drift_resolution r JOIN provision_stack s ON s.id = r.stack_id`
)

func scanResolution(scan func(dest ...any) error) (*biz.Resolution, error) {
	var (
		r       biz.Resolution
		waivers dbx.JSON[[]pc.Waiver]
		vars    dbx.JSON[map[string]json.RawMessage]
	)
	if err := scan(&r.ID, &r.StackID, &r.StackName, &r.Kind, &r.Status, &r.DriftIDs, &waivers, &r.Reason, &r.FailReason,
		&r.RequestUser, &r.ReviewUser, &r.ReviewNote, &r.ReviewTime, &r.RunID, &r.PlanID, &vars, &r.RevisionID,
		&r.CreateTime, &r.DoneTime, &r.ProjectID); err != nil {
		return nil, err
	}
	r.Waivers = waivers.V
	if len(vars.V) > 0 {
		r.Variables = vars.V
	}
	return &r, nil
}

type resolutionRepo struct {
	data *basedata.Data
}

// NewResolutionRepo new a resolutionRepo.
func NewResolutionRepo(data *basedata.Data) *resolutionRepo { return &resolutionRepo{data: data} }

// List implements biz.ResolutionRepo.
func (r *resolutionRepo) List(ctx context.Context, f biz.ResolutionFilter) ([]*biz.Resolution, int64, error) {
	cond := dbx.Where().And("s.delete_time IS NULL")
	if f.StackID != "" {
		cond.And("r.stack_id = ?", f.StackID)
	}
	if f.Status != "" {
		cond.And("r.status = ?", f.Status)
	}
	scopeStacks(cond, "s", f.Projects)
	items := make([]*biz.Resolution, 0, f.PageSize)
	total, err := dbx.Page(ctx, queryer(ctx, r.data), dbx.PageQuery{
		Name: "provision drift resolutions", Select: resolutionColumns, From: resolutionFrom, Where: cond,
		Sort: dbx.Sort{"": "r.create_time DESC, r.id DESC"}, Page: f.Page, Size: f.PageSize,
		Scan: func(rows pgx.Rows) error {
			item, err := scanResolution(rows.Scan)
			if err != nil {
				return err
			}
			items = append(items, item)
			return nil
		},
	})
	return items, total, err
}

// Get implements biz.ResolutionRepo.
func (r *resolutionRepo) Get(ctx context.Context, id string) (*biz.Resolution, error) {
	item, err := scanResolution(queryer(ctx, r.data).QueryRow(ctx,
		"SELECT "+resolutionColumns+" FROM "+resolutionFrom+" WHERE r.id = $1", id).Scan)
	if err != nil {
		return nil, dbx.OrNotFoundf(err, biz.ErrNotFound, "get provision drift resolution")
	}
	return item, nil
}

// Insert implements biz.ResolutionRepo。一个栈至多一份未了结的申请：撞上部分唯一索引即返回 ErrDriftState。
func (r *resolutionRepo) Insert(ctx context.Context, tx txrun.Tx, s *biz.Resolution) error {
	waivers := s.Waivers
	if waivers == nil {
		waivers = []pc.Waiver{}
	}
	vars := s.Variables
	if vars == nil {
		vars = map[string]json.RawMessage{}
	}
	_, err := tx.Exec(ctx,
		`INSERT INTO provision_drift_resolution (id, stack_id, kind, status, drift_ids, waivers, reason, request_user,
		   review_user, review_note, review_time, run_id, done_time, variables)
		 VALUES ($1, $2, $3, $4::text, $5::uuid[], $6, $7, $8, $9::uuid, $10,
		   CASE WHEN $9::uuid IS NULL THEN NULL ELSE now() END, $11::uuid,
		   CASE WHEN $4::text IN ('pending', 'approved', 'running') THEN NULL ELSE now() END, $12)`,
		s.ID, s.StackID, s.Kind, s.Status, uuids(s.DriftIDs), dbx.JSON[[]pc.Waiver]{V: waivers}, s.Reason, s.RequestUser,
		dbx.NilIfEmpty(s.ReviewUser), s.ReviewNote, dbx.NilIfEmpty(s.RunID), dbx.JSON[map[string]json.RawMessage]{V: vars})
	if dbx.IsUniqueViolation(err, "uk_provision_drift_resolution_open") {
		return biz.DriftState("the stack already has an open drift resolution; wait for it to finish or cancel it")
	}
	if err != nil {
		return fmt.Errorf("insert provision drift resolution: %w", err)
	}
	return nil
}

// Transition implements biz.ResolutionRepo.
func (r *resolutionRepo) Transition(ctx context.Context, tx txrun.Tx, id string, from []string, p biz.ResolutionPatch) (bool, error) {
	a := sqlArgs{args: []any{id, from}}
	sets := "status = " + a.add(p.Status)
	if !pc.ResolutionOpen(p.Status) {
		sets += ", done_time = now()"
	}
	if p.FailReason != "" {
		sets += ", fail_reason = " + a.add(workq.Truncate(p.FailReason, 512))
	}
	if p.Review {
		sets += ", review_user = " + a.add(dbx.NilIfEmpty(p.ReviewUser)) + "::uuid, review_note = " + a.add(p.ReviewNote) + ", review_time = now()"
	}
	if p.RunID != "" {
		sets += ", run_id = " + a.add(p.RunID) + "::uuid"
	}
	if p.PlanID != "" {
		sets += ", plan_id = " + a.add(p.PlanID) + "::uuid"
	}
	if p.RevisionID != "" {
		sets += ", revision_id = " + a.add(p.RevisionID) + "::uuid"
	}
	if p.Variables != nil {
		sets += ", variables = " + a.add(dbx.JSON[map[string]json.RawMessage]{V: p.Variables})
	}
	n, err := tx.Exec(ctx, "UPDATE provision_drift_resolution SET "+sets+" WHERE id = $1 AND status = ANY($2::text[])", a.args...)
	if err != nil {
		return false, fmt.Errorf("transition provision drift resolution: %w", err)
	}
	return n == 1, nil
}

// Open implements biz.ResolutionRepo。走部分唯一索引 uk_provision_drift_resolution_open。
func (r *resolutionRepo) Open(ctx context.Context, stackID string) (*biz.Resolution, error) {
	item, err := scanResolution(queryer(ctx, r.data).QueryRow(ctx,
		"SELECT "+resolutionColumns+" FROM "+resolutionFrom+
			" WHERE r.stack_id = $1 AND r.status IN ('pending', 'approved', 'running')", stackID).Scan)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("get open provision drift resolution: %w", err)
	}
	return item, nil
}

// FailOpen implements biz.ResolutionRepo.
func (r *resolutionRepo) FailOpen(ctx context.Context, tx txrun.Tx, reason string) (int64, error) {
	n, err := tx.Exec(ctx,
		`UPDATE provision_drift_resolution SET status = $1, fail_reason = $2, done_time = now()
		  WHERE status IN ('pending', 'approved', 'running')`, pc.ResolutionFailed, reason)
	if err != nil {
		return 0, fmt.Errorf("fail open provision drift resolutions: %w", err)
	}
	return n, nil
}

// ---------------------------------------------------------------------------
// 豁免
// ---------------------------------------------------------------------------

type waiverRepo struct {
	data *basedata.Data
}

// NewWaiverRepo new a waiverRepo.
func NewWaiverRepo(data *basedata.Data) *waiverRepo { return &waiverRepo{data: data} }

// List implements biz.WaiverRepo。行数受契约上限约束（pc.MaxWaivers × pc.MaxWaiverAttributes）。
func (r *waiverRepo) List(ctx context.Context, stackID string) ([]biz.StackWaiver, error) {
	rows, err := queryer(ctx, r.data).Query(ctx,
		`SELECT address, attribute, COALESCE(resolution_id::text, ''), COALESCE(create_user::text, ''), create_time
		   FROM provision_waiver WHERE stack_id = $1 ORDER BY address, attribute`, stackID)
	if err != nil {
		return nil, fmt.Errorf("query provision waivers: %w", err)
	}
	defer rows.Close()
	out := []biz.StackWaiver{}
	for rows.Next() {
		var w biz.StackWaiver
		if err := rows.Scan(&w.Address, &w.Attribute, &w.ResolutionID, &w.CreateUser, &w.CreateTime); err != nil {
			return nil, fmt.Errorf("scan provision waiver: %w", err)
		}
		out = append(out, w)
	}
	return out, rows.Err()
}

// Add implements biz.WaiverRepo.
func (r *waiverRepo) Add(ctx context.Context, tx txrun.Tx, stackID string, ws []pc.Waiver, resolutionID, user string) error {
	var addrs, attrs []string
	for _, w := range ws {
		for _, attr := range w.Attributes {
			addrs, attrs = append(addrs, w.Address), append(attrs, attr)
		}
	}
	if len(addrs) == 0 {
		return nil
	}
	if _, err := tx.Exec(ctx,
		`INSERT INTO provision_waiver (stack_id, address, attribute, resolution_id, create_user)
		 SELECT $1, x.address, x.attribute, $4::uuid, $5::uuid FROM unnest($2::text[], $3::text[]) AS x(address, attribute)
		 ON CONFLICT (stack_id, address, attribute) DO NOTHING`,
		stackID, addrs, attrs, dbx.NilIfEmpty(resolutionID), dbx.NilIfEmpty(user)); err != nil {
		return fmt.Errorf("insert provision waivers: %w", err)
	}
	return nil
}

// Delete implements biz.WaiverRepo.
func (r *waiverRepo) Delete(ctx context.Context, tx txrun.Tx, stackID, address, attribute string) (bool, error) {
	n, err := tx.Exec(ctx, `DELETE FROM provision_waiver WHERE stack_id = $1 AND address = $2 AND attribute = $3`,
		stackID, address, attribute)
	if err != nil {
		return false, fmt.Errorf("delete provision waiver: %w", err)
	}
	return n == 1, nil
}

// DeleteByResolution implements biz.WaiverRepo.
func (r *waiverRepo) DeleteByResolution(ctx context.Context, tx txrun.Tx, resolutionID string) (int64, error) {
	n, err := tx.Exec(ctx, `DELETE FROM provision_waiver WHERE resolution_id = $1`, resolutionID)
	if err != nil {
		return 0, fmt.Errorf("delete provision waivers of resolution: %w", err)
	}
	return n, nil
}
