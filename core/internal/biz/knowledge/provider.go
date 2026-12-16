package biz

import "github.com/google/wire"

// ProviderSet is knowledge 域 biz providers。跨域窄接口（RoleSource / Directory / RoleDirectory /
// Files / Summarizer / NotificationWriter）的绑定在 internal/biz/biz.go 聚合处完成。
var ProviderSet = wire.NewSet(
	NewConfig,
	NewEmbedGuard,
	NewSpaceUsecase,
	wire.Struct(new(SearchDeps), "*"), NewSearchUsecase,
	wire.Struct(new(DocumentDeps), "*"), NewDocumentUsecase,
	NewIngestUsecase,
	wire.Struct(new(IndexDeps), "*"), NewIndexUsecase,
	wire.Struct(new(GovernanceDeps), "*"), NewGovernanceUsecase,
	wire.Struct(new(HelpSyncDeps), "*"), NewHelpSyncUsecase,
	NewFileAccess,
	wire.Bind(new(Retriever), new(*SearchUsecase)),
)
