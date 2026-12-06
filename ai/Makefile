GOFLAGS?=
# 本地环境变量：backend/.env（不入库，模板见 ../.env.example），全部服务共用一份；只导出 REBORN_*（过渡期连同旧前缀 KRATOS_*）与 SERVER_ROLES。
-include ../.env
export $(filter REBORN_% KRATOS_% SERVER_ROLES,$(.VARIABLES))

# 工具版本锁定：禁止 @latest（依赖治理，契约见 ../notify/AGENTS.md）。
GOLANGCI_LINT_VERSION:=v2.15.0
GOVULNCHECK_VERSION:=v1.9.0
GOFUMPT_VERSION:=v0.12.0

.PHONY: init
# init 安装锁定的本地工具链（golangci-lint / govulncheck / gofumpt）。
init:
	go install github.com/golangci/golangci-lint/v2/cmd/golangci-lint@$(GOLANGCI_LINT_VERSION)
	go install golang.org/x/vuln/cmd/govulncheck@$(GOVULNCHECK_VERSION)
	go install mvdan.cc/gofumpt@$(GOFUMPT_VERSION)

.PHONY: gen
# gen 生成 proto（internal/conf）与 wire 依赖注入代码。AI 数据面不暴露 proto 接口
# （core → ai 的 HTTP 协议定义在 kit/aicontract），没有 api 目录，也没有远程 buf 依赖。
gen:
	buf generate --template buf.gen.config.yaml
	go tool wire gen ./cmd/ai

.PHONY: run
# run 本地运行（必须用 kratos CLI）；环境变量取自 ../.env（见 ../.env.example）。
run:
	kratos run

.PHONY: format
# format 按 gofumpt 规范格式化全部源码。
format:
	gofumpt -w .

.PHONY: lint
# lint 静态检查。
lint:
	golangci-lint run ./...

.PHONY: vuln
# vuln 漏洞扫描。
vuln:
	govulncheck ./...

.PHONY: test
# test 分层执行测试：biz / runner / 全量随机顺序。
test:
	go test ./internal/biz/... -race -count=1
	go test ./internal/data/... -race -count=1
	go test ./... -race -shuffle=on


.PHONY: eval
# eval 用真实模型回放离线评测集（evals/*.json）：需要 REBORN_LLM_API_KEY（.env）；EVAL_MIN_PASS 通过率门槛（缺省 0.8）。
eval:
	go test -tags eval -count=1 -timeout 60m -run TestEval_Live -v ./internal/eval
