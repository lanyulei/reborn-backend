package testfake

import (
	"slices"
	"strings"
	"sync"
	"time"

	biz "github.com/lanyulei/reborn/backend/core/internal/biz/job"
	jc "github.com/lanyulei/reborn/backend/kit/jobcontract"
)

// JobStore 作业中心域的内存仓储，语义对齐 data 层（名称唯一、乐观锁、引用保护、幂等键、模板互斥位、
// 取消的状态分支）。执行引擎不在 core 内：测试用 Engine* 方法模拟它对执行记录的推进。
type JobStore struct {
	mu          sync.Mutex
	now         func() time.Time
	credentials map[string]*jobCredential
	projects    map[string]*jobProject
	templates   map[string]*biz.Template
	runners     map[string]*jobRunner
	executions  map[string]*biz.Execution
	hosts       map[string][]*biz.ExecutionHost
	logs        map[string][]string
	payloads    map[string][]byte
	scripts     map[string]*biz.Script
	rules       map[string]*biz.RiskRule
	policy      biz.Policy
	seq         int
}

type jobCredential struct {
	biz.Credential
	secret, becomeSecret []byte
}

type jobProject struct {
	biz.Project
	secret []byte
}

type jobRunner struct {
	biz.Runner
	tokenHash []byte
}

// NewJobStore new a JobStore.
func NewJobStore() *JobStore {
	return &JobStore{
		now:         time.Now,
		credentials: map[string]*jobCredential{},
		projects:    map[string]*jobProject{},
		templates:   map[string]*biz.Template{},
		runners:     map[string]*jobRunner{},
		executions:  map[string]*biz.Execution{},
		hosts:       map[string][]*biz.ExecutionHost{},
		logs:        map[string][]string{},
		payloads:    map[string][]byte{},
		scripts:     map[string]*biz.Script{},
		rules:       map[string]*biz.RiskRule{},
		policy:      biz.Policy{Version: 1},
	}
}

// JobSealer 作业凭据加密的测试替身：密文 = "sealed:" + 明文，便于断言「落库的是密文、接口不回显」。
type JobSealer struct {
	// Disabled 模拟主密钥未配置。
	Disabled bool
}

// Seal implements biz.SecretSealer.
func (s *JobSealer) Seal(plaintext string) ([]byte, error) {
	if s.Disabled {
		return nil, biz.ErrSecretUnavailable
	}
	return []byte("sealed:" + plaintext), nil
}

func jobPage[T any](items []T, page, pageSize int64) ([]T, int64) {
	total := int64(len(items))
	start := min((page-1)*pageSize, total)
	return items[start:min(start+pageSize, total)], total
}

func jobContains(keyword string, fields ...string) bool {
	if keyword == "" {
		return true
	}
	k := strings.ToLower(keyword)
	for _, f := range fields {
		if strings.Contains(strings.ToLower(f), k) {
			return true
		}
	}
	return false
}

// CredentialSecret 返回凭据落库的密文（主密文、提权密文），供测试断言。
func (s *JobStore) CredentialSecret(id string) (secret, becomeSecret []byte) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if c := s.credentials[id]; c != nil {
		return slices.Clone(c.secret), slices.Clone(c.becomeSecret)
	}
	return nil, nil
}

// RunnerTokenHash 返回执行节点落库的令牌摘要，供测试断言。
func (s *JobStore) RunnerTokenHash(id string) []byte {
	s.mu.Lock()
	defer s.mu.Unlock()
	if r := s.runners[id]; r != nil {
		return slices.Clone(r.tokenHash)
	}
	return nil
}

// EngineClaim 模拟引擎派发：排队中 → 执行中。
func (s *JobStore) EngineClaim(id, runnerID string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if e := s.executions[id]; e != nil && e.Status == jc.StatusQueued {
		now := s.now()
		e.Status, e.RunnerID, e.StartTime = jc.StatusRunning, runnerID, &now
	}
}

// EngineLog 模拟引擎写入日志块；content 为空表示日志已截断后的块（只推进序号）。
func (s *JobStore) EngineLog(id string, chunks ...string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	e := s.executions[id]
	if e == nil {
		return
	}
	for _, c := range chunks {
		s.logs[id] = append(s.logs[id], c)
		e.LogSeq++
		if c == "" {
			e.LogTruncated = true
		}
	}
}

// EngineLose 模拟引擎的租约清扫：执行中 → 结果未知（节点失联）。
func (s *JobStore) EngineLose(id string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if e := s.executions[id]; e != nil && e.Status == jc.StatusRunning {
		now := s.now()
		e.Status, e.FinishTime, e.Error = jc.StatusUnknown, &now, "runner lost"
	}
}

// EngineFinish 模拟引擎收到结束上报：写主机结果并推出终态。
func (s *JobStore) EngineFinish(id, outcome string, exitCode int32, results []jc.HostResult) {
	s.mu.Lock()
	defer s.mu.Unlock()
	e := s.executions[id]
	if e == nil {
		return
	}
	byAddr := map[string]jc.HostResult{}
	for _, r := range results {
		byAddr[r.Address] = r
	}
	e.HostOK, e.HostFailed, e.HostUnreachable = 0, 0, 0
	for _, h := range s.hosts[id] {
		r, ok := byAddr[h.Address]
		if !ok {
			continue
		}
		h.OK, h.Changed, h.Failed, h.Unreachable, h.Skipped, h.Status = r.OK, r.Changed, r.Failed, r.Unreachable, r.Skipped, r.Status()
		switch h.Status {
		case jc.HostOK, jc.HostChanged:
			e.HostOK++
		case jc.HostFailed:
			e.HostFailed++
		case jc.HostUnreachable:
			e.HostUnreachable++
		}
	}
	now := s.now()
	e.Status, e.FinishTime = jc.FinalStatus(outcome, exitCode, results), &now
}
