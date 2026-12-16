# 全仓一键开发环境与自检（在 backend/ 执行）。各模块自己的 Makefile 仍负责各自的 gen / lint / test。
#   make dev-up        起 PostgreSQL + NATS（docker compose），等就绪，跑迁移（开发库 + 集成测试库）
#   make dev-run       前台起全部服务（SERVICES="core ai" 只起一部分；Ctrl-C 全部停）
#   make dev-down      停掉基础设施（保留数据）；make dev-clean 连数据卷一起删
#   make check-all     全部模块的 build + vet + lint + 单测
#   make integration   全仓集成测试（分片并行，需 dev-up 过的集成测试库）
#   make migrate       只跑迁移
#   make deps-update   各模块依赖升级（kit 先升，其余 3 路并行；直接依赖 @latest + tidy + build 自检，失败自动还原），升完跑 make check-all
# 环境变量取自 backend/.env（没有就用 .env.example 里的开发缺省值，见 scripts/dev-env.sh）。
SHELL := /bin/bash
COMPOSE := docker compose -f deploy/docker-compose.dev.yml
MODULES := kit core notify cmdb monitor job k8s ai telemetry provision

.PHONY: dev-up dev-down dev-clean dev-run migrate test-db check-all integration deps-update help

dev-up:
	$(COMPOSE) up -d --wait
	scripts/dev-env.sh migrate

dev-down:
	$(COMPOSE) down

dev-clean:
	$(COMPOSE) down -v

dev-run:
	scripts/dev-env.sh run $(SERVICES)

migrate:
	scripts/dev-env.sh migrate

check-all:
	@set -e; for m in $(MODULES); do echo "==> $$m"; (cd $$m && go build ./... && go vet ./... && golangci-lint run ./... && go test ./... -count=1); done

integration:
	scripts/dev-env.sh integration

# deps-update 依赖升级（scripts/deps-update.sh）：每个模块把直接依赖升到 @latest（间接依赖由 MVS 按声明选，构建列表
# 自洽），tidy 后 go build 自检，失败自动还原 go.mod / go.sum；「新版本删了旧包」的模块自动排除后重试；
# DEPS_UPDATE_MODE=all 时先试 go get -u -t ./...（间接依赖也升），不能构建再退回缺省做法。kit 排最前面，其它模块经
# replace ../kit 跟着用；结束后 go work sync。升完必须跑 make check-all（与 make integration），大版本改动逐个确认后再提交。
deps-update:
	scripts/deps-update.sh $(MODULES)

help:
	@sed -n '2,9p' Makefile
