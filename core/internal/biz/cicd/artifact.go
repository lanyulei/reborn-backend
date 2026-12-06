package biz

import (
	"context"
	"time"

	cc "github.com/lanyulei/reborn/backend/kit/cicdcontract"
)

// Artifact 运行制品（cicd_artifact；引擎写，core 只读元数据）。
type Artifact struct {
	RunID   string
	Name    string
	JobID   string
	JobName string
	Bytes   int64
	Entries int32
	Sha256  string
	// CreateTime 上传时间；ExpireTime 到期时间（引擎清理）。
	CreateTime time.Time
	ExpireTime time.Time
}

// ArtifactRepo 运行制品的只读访问。
type ArtifactRepo interface {
	// ListByRun 一次运行的全部制品，按名字排序。
	ListByRun(ctx context.Context, runID string) ([]*Artifact, error)
}

// ListArtifacts 一次运行的制品元数据：与 Get 同一档位（项目 LevelView），运行不存在或无权返回 ErrRunNotFound。
func (uc *RunUsecase) ListArtifacts(ctx context.Context, userID, runID string) ([]*Artifact, error) {
	run, err := uc.d.Runs.Get(ctx, runID)
	if err != nil {
		return nil, err
	}
	if _, err := uc.d.Scopes.Require(ctx, userID, run.ProjectID, cc.LevelView); err != nil {
		if errorsIs(err, ErrProjectNotFound) {
			return nil, ErrRunNotFound
		}
		return nil, err
	}
	return uc.d.Artifacts.ListByRun(ctx, runID)
}
