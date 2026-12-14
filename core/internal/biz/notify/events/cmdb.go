package events

// ---------------------------------------------------------------------------
// cmdb 域（biz_id=default）。同步服务（backend/cmdb）直插的 cmdb.sync.* / cmdb.ci.stale 事件不经这里；
// 这里只定义 core 自己发出的那一种，JSON 键与同步服务发的 cmdb.ci.retired 保持一致（模板共用）。
// ---------------------------------------------------------------------------

// CmdbCIRetiredEvent 资源被退役：人工在页面上退役，或随上游资源级联退役（同步服务自动退役的同名事件由它自己发）。
const CmdbCIRetiredEvent = "cmdb.ci.retired"

// CmdbCIRetired cmdb.ci.retired 的载荷。
type CmdbCIRetired struct {
	// CIID / CIName / ModelCode / Env / Owner 被退役的资源。
	CIID      string `json:"ci_id"`
	CIName    string `json:"ci_name"`
	ModelCode string `json:"model_code"`
	Env       string `json:"env"`
	Owner     string `json:"owner"`
	// Cascaded 是否随上游资源级联退役；RootCIID / RootCIName 级联时发起退役的根资源。
	Cascaded   bool   `json:"cascaded"`
	RootCIID   string `json:"root_ci_id,omitempty"`
	RootCIName string `json:"root_ci_name,omitempty"`
	// Operator 操作者用户 ID。
	Operator string `json:"operator"`
	// SourceID / SourceName 同步服务发的同名事件带的采集源；core 发的恒为空。
	SourceID   string `json:"source_id,omitempty"`
	SourceName string `json:"source_name,omitempty"`
}

func (CmdbCIRetired) EventName() string { return CmdbCIRetiredEvent }
