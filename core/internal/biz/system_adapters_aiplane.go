package biz

import (
	"context"
	"time"

	bizaiplane "github.com/lanyulei/reborn/backend/core/internal/biz/aiplane"
	bizsystem "github.com/lanyulei/reborn/backend/core/internal/biz/system"
	"github.com/lanyulei/reborn/backend/core/internal/conf"
	"github.com/lanyulei/reborn/backend/kit/aicontract"
	"github.com/lanyulei/reborn/backend/kit/planeid"
)

// system 域的系统状态用例所需的两样外部事实：AI 数据面的状态（以 biz/aiplane.Plane 适配——system 不能 import
// aiplane，既有方向是 aiplane → system）与只能从配置得知的开关（system 域不解释别的域的配置结构）。

// aiPlaneProbe 以 AI 数据面客户端实现 bizsystem.AIPlaneProbe。
type aiPlaneProbe struct {
	plane bizaiplane.Plane
}

// NewAIPlaneProbe 系统状态页的 AI 数据面探测。
func NewAIPlaneProbe(plane bizaiplane.Plane) bizsystem.AIPlaneProbe {
	return aiPlaneProbe{plane: plane}
}

// AIPlaneState implements bizsystem.AIPlaneProbe：未配置不发请求；已配置则以 core 服务身份调一次能力状态接口
// （受 ctx 截止时间约束），失败（不可达 / 超时 / 身份校验不过）一律按不可达处理，错误原文不外传。
func (p aiPlaneProbe) AIPlaneState(ctx context.Context) bizsystem.AIPlaneState {
	if !p.plane.Configured() {
		return bizsystem.AIPlaneState{}
	}
	st, err := p.plane.Status(ctx, planeid.Identity{Service: aicontract.ServiceCore, IssuedAt: time.Now().Unix()})
	if err != nil || st == nil {
		return bizsystem.AIPlaneState{Configured: true}
	}
	return bizsystem.AIPlaneState{Configured: true, Reachable: true, ModelEnabled: st.ModelEnabled}
}

// AppVersion 本进程的程序版本（cmd/server 的 main 给出；具名类型是为了让 wire 注入一个字符串）。
type AppVersion string

// NewStatusSettings 从配置读出系统状态页要展示的开关：
//   - 容器平台：内部密钥合法（至少 32 字节，与数据面客户端同一判定）才算已配置；
//   - 知识库向量化：api_key 非空（为空即不向量化）；
//   - 知识库重排：api_key 与 model 都非空（任一为空即不重排）。
//   - 程序版本：组合根给出（构建注入的版本号，见 kit/buildinfo）。
func NewStatusSettings(k8s *conf.K8S, knowledge *conf.Knowledge, version AppVersion) bizsystem.StatusSettings {
	keys, err := planeid.ParseKeyring(k8s.GetInternalKey())
	rerank := knowledge.GetRerank()
	return bizsystem.StatusSettings{
		K8sConfigured:       err == nil && !keys.Empty(),
		EmbeddingConfigured: knowledge.GetEmbedding().GetApiKey() != "",
		RerankConfigured:    rerank.GetApiKey() != "" && rerank.GetModel() != "",
		AppVersion:          string(version),
	}
}
