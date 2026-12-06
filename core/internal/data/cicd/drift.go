package data

import (
	"context"
	"encoding/json"
	"fmt"

	biz "github.com/lanyulei/reborn/backend/core/internal/biz/cicd"
	basedata "github.com/lanyulei/reborn/backend/core/internal/data"
	"github.com/lanyulei/reborn/backend/kit/dbx"
)

var _ biz.DriftRepo = (*driftRepo)(nil)

// driftRepo 漂移检测结果（cicd_app_env.drift）。
type driftRepo struct {
	data *basedata.Data
}

// NewDriftRepo new a driftRepo.
func NewDriftRepo(data *basedata.Data) *driftRepo { return &driftRepo{data: data} }

func decodeDrift(raw []byte) *biz.Drift {
	if len(raw) == 0 || string(raw) == "null" {
		return nil
	}
	var d biz.Drift
	if err := json.Unmarshal(raw, &d); err != nil {
		return nil
	}
	return &d
}

// ListBindings implements biz.DriftRepo：有当前发布的绑定，最久未检测的在前；只看启用的应用。
func (r *driftRepo) ListBindings(ctx context.Context, appID string, limit int) ([]*biz.DriftBinding, error) {
	cond := dbx.Where().And("b.current_release_id IS NOT NULL").And("a.delete_time IS NULL AND a.enabled")
	if appID != "" {
		cond.And("b.app_id = ?", appID)
	}
	where, args := cond.Build()
	args = append(args, limit)
	rows, err := r.data.Pool.Query(ctx,
		`SELECT b.app_id::text, b.env_id::text, b.method, b.current_release_id::text, b.drift
		 FROM cicd_app_env b JOIN cicd_application a ON a.id = b.app_id WHERE `+where+`
		 ORDER BY (b.drift->>'checked_time') ASC NULLS FIRST LIMIT $`+fmt.Sprint(len(args)), args...)
	if err != nil {
		return nil, fmt.Errorf("list cicd drift bindings: %w", err)
	}
	defer rows.Close()
	var items []*biz.DriftBinding
	for rows.Next() {
		var b biz.DriftBinding
		var raw []byte
		if err := rows.Scan(&b.AppID, &b.EnvID, &b.Method, &b.CurrentReleaseID, &raw); err != nil {
			return nil, err
		}
		b.Drift = decodeDrift(raw)
		items = append(items, &b)
	}
	return items, rows.Err()
}

// ByApp implements biz.DriftRepo.
func (r *driftRepo) ByApp(ctx context.Context, appID string) (map[string]*biz.Drift, error) {
	rows, err := r.data.Pool.Query(ctx, "SELECT env_id::text, drift FROM cicd_app_env WHERE app_id = $1 AND drift IS NOT NULL", appID)
	if err != nil {
		return nil, fmt.Errorf("list cicd drift by app: %w", err)
	}
	defer rows.Close()
	out := map[string]*biz.Drift{}
	for rows.Next() {
		var envID string
		var raw []byte
		if err := rows.Scan(&envID, &raw); err != nil {
			return nil, err
		}
		if d := decodeDrift(raw); d != nil {
			out[envID] = d
		}
	}
	return out, rows.Err()
}

// SetDrift implements biz.DriftRepo.
func (r *driftRepo) SetDrift(ctx context.Context, appID, envID string, d *biz.Drift) error {
	raw, err := json.Marshal(d)
	if err != nil {
		return err
	}
	if _, err := r.data.Pool.Exec(ctx, "UPDATE cicd_app_env SET drift = $3 WHERE app_id = $1 AND env_id = $2", appID, envID, raw); err != nil {
		return fmt.Errorf("set cicd drift: %w", err)
	}
	return nil
}
