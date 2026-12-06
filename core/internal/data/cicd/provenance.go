package data

import (
	"context"
	"encoding/json"
	"fmt"

	biz "github.com/lanyulei/reborn/backend/core/internal/biz/cicd"
	basedata "github.com/lanyulei/reborn/backend/core/internal/data"
	cc "github.com/lanyulei/reborn/backend/kit/cicdcontract"
	"github.com/lanyulei/reborn/backend/kit/dbx"
)

// decodeAttestation 解 cicd_version.attestation（jsonb，缺省 {}）；解不了按空处理（等于「没有签名 / SBOM」，策略照常拦）。
func decodeAttestation(raw []byte) cc.Attestation {
	var a cc.Attestation
	if len(raw) > 0 {
		_ = json.Unmarshal(raw, &a)
	}
	return a
}

// UpdateAttestationTx implements biz.VersionRepo：行锁下读出、合并、有变化才写回。
func (r *versionRepo) UpdateAttestationTx(ctx context.Context, tx biz.Tx, id string, merge func(cur cc.Attestation) (cc.Attestation, bool)) (cc.Attestation, error) {
	var raw []byte
	if err := tx.QueryRow(ctx, "SELECT attestation FROM cicd_version WHERE id = $1 FOR UPDATE", id).Scan(&raw); err != nil {
		return cc.Attestation{}, dbx.OrNotFoundf(err, biz.ErrVersionNotFound, "lock cicd version attestation")
	}
	cur := decodeAttestation(raw)
	next, changed := merge(cur)
	if !changed {
		return cur, nil
	}
	enc, err := json.Marshal(next)
	if err != nil {
		return cc.Attestation{}, err
	}
	if _, err := tx.Exec(ctx, "UPDATE cicd_version SET attestation = $2 WHERE id = $1", id, enc); err != nil {
		return cc.Attestation{}, fmt.Errorf("update cicd version attestation: %w", err)
	}
	return next, nil
}

var _ biz.ProvenanceRepo = (*provenanceRepo)(nil)

// provenanceRepo 来源证明视图的只读查询。
type provenanceRepo struct {
	data *basedata.Data
}

// NewProvenanceRepo new a provenanceRepo.
func NewProvenanceRepo(data *basedata.Data) *provenanceRepo { return &provenanceRepo{data: data} }

// Deployments implements biz.ProvenanceRepo：版本的发布记录（最新在前）。current = 该应用在该环境最近一次成功的发布就是这一条。
func (r *provenanceRepo) Deployments(ctx context.Context, versionID string, limit int) ([]*biz.ProvenanceDeployment, error) {
	rows, err := r.data.Pool.Query(ctx,
		`SELECT r.id::text, r.env_id::text, COALESCE(e.name, ''), COALESCE(e.class, ''), r.kind, r.status, r.actor::text,
		        COALESCE(r.ticket_id::text, ''), r.ticket_number, r.create_time, r.finish_time,
		        r.status = $2::smallint AND NOT EXISTS (
		            SELECT 1 FROM cicd_release n
		            WHERE n.app_id = r.app_id AND n.env_id = r.env_id AND n.status = $2::smallint AND n.finish_time > r.finish_time)
		 FROM cicd_release r LEFT JOIN cicd_environment e ON e.id = r.env_id
		 WHERE r.version_id = $1 ORDER BY r.create_time DESC, r.id DESC LIMIT $3`, versionID, cc.ReleaseSucceeded, limit)
	if err != nil {
		return nil, fmt.Errorf("list cicd version deployments: %w", err)
	}
	defer rows.Close()
	var out []*biz.ProvenanceDeployment
	for rows.Next() {
		var d biz.ProvenanceDeployment
		if err := rows.Scan(&d.ReleaseID, &d.EnvID, &d.EnvName, &d.EnvClass, &d.Kind, &d.Status, &d.Actor, &d.TicketID, &d.TicketNumber, &d.CreateTime, &d.FinishTime, &d.Current); err != nil {
			return nil, fmt.Errorf("scan cicd version deployment: %w", err)
		}
		out = append(out, &d)
	}
	return out, rows.Err()
}
