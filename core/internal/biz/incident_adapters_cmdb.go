package biz

import (
	"context"
	"time"

	bizcmdb "github.com/lanyulei/reborn/backend/core/internal/biz/cmdb"
	bizincident "github.com/lanyulei/reborn/backend/core/internal/biz/incident"
)

// ---------------------------------------------------------------------------
// cmdb：一行转发到 CIPort（权限、数据范围、拓扑展开都在端口里）
// ---------------------------------------------------------------------------

type incidentCMDB struct {
	port *CIPort
}

// NewIncidentCMDB 构造资源目录适配器。
func NewIncidentCMDB(port *CIPort) bizincident.CMDB { return incidentCMDB{port: port} }

func cardOf(ci *bizcmdb.CI) *bizincident.CICard {
	card := &bizincident.CICard{ID: ci.ID, Name: ci.Name, ModelCode: ci.ModelCode, ModelName: ci.ModelName, Env: ci.Env, Status: ci.Status, OwnerName: ci.OwnerName, Attrs: ci.Attrs}
	if ci.OwnerName != "" {
		card.OwnerID = ci.Owner
	}
	return card
}

func cardsOf(cis []*bizcmdb.CI) []*bizincident.CICard {
	out := make([]*bizincident.CICard, 0, len(cis))
	for _, ci := range cis {
		out = append(out, cardOf(ci))
	}
	return out
}

// Cards implements bizincident.CMDB：一次至多 bizincident.MaxCardsPerLookup 个，按入参顺序。
func (m incidentCMDB) Cards(ctx context.Context, userID string, ids []string) ([]*bizincident.CICard, error) {
	cis, err := m.port.Cards(ctx, userID, ids[:min(len(ids), bizincident.MaxCardsPerLookup)])
	if err != nil {
		return nil, err
	}
	return cardsOf(cis), nil
}

// Downstream implements bizincident.CMDB：不可见的下游不出现（名称也不下发）。
func (m incidentCMDB) Downstream(ctx context.Context, userID, ciID string, depth, limit int) ([]*bizincident.CINode, bool, error) {
	hits, truncated, err := m.port.Downstream(ctx, userID, ciID, depth, limit)
	if err != nil {
		return nil, false, err
	}
	out := make([]*bizincident.CINode, 0, len(hits))
	for _, h := range hits {
		if h.CanView {
			out = append(out, &bizincident.CINode{ID: h.ID, Name: h.Name, ModelCode: h.ModelCode, ModelName: h.ModelName, Depth: h.Depth, Via: ciID})
		}
	}
	return out, truncated, nil
}

// Upstream implements bizincident.CMDB.
func (m incidentCMDB) Upstream(ctx context.Context, userID, ciID string) ([]string, error) {
	return m.port.Upstream(ctx, userID, ciID)
}

// FindByNames implements bizincident.CMDB.
func (m incidentCMDB) FindByNames(ctx context.Context, userID string, names []string) ([]*bizincident.CICard, error) {
	cis, err := m.port.FindByNames(ctx, userID, names)
	if err != nil {
		return nil, err
	}
	return cardsOf(cis), nil
}

// History implements bizincident.CMDB.
func (m incidentCMDB) History(ctx context.Context, userID string, ciIDs []string, from, to time.Time, limit int) ([]*bizincident.ChangeItem, error) {
	items, err := m.port.History(ctx, userID, ciIDs, from, to, limit)
	if err != nil {
		return nil, err
	}
	out := make([]*bizincident.ChangeItem, 0, len(items))
	for _, h := range items {
		out = append(out, &bizincident.ChangeItem{
			Domain: "cmdb", Kind: h.Action, RefID: h.ID, Summary: h.CIName + " " + h.Action, Time: h.CreateTime, OperatorID: h.Operator, CIID: h.CIID,
			URL: "/cmdb/ci/" + h.CIID,
		})
	}
	return out, nil
}
