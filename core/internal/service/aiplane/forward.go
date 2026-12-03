package service

import (
	"context"

	biz "github.com/lanyulei/reborn/backend/core/internal/biz/aiplane"
	systemservice "github.com/lanyulei/reborn/backend/core/internal/service/system"

	"google.golang.org/protobuf/proto"
)

// CallerFromContext 取当前请求的操作者（鉴权中间件注入的 claims）与来源 IP。
func CallerFromContext(ctx context.Context) (biz.Caller, error) {
	userID, err := systemservice.UserIDFromContext(ctx)
	if err != nil {
		return biz.Caller{}, err
	}
	return biz.Caller{UserID: userID, Username: systemservice.UsernameFromContext(ctx), ClientIP: systemservice.ClientIP(ctx)}, nil
}

// Forward 一元接口的转发样板：取身份 → PlaneUsecase.Forward → 解码为响应类型。助手 / 智能体的每个一元接口一行映射。
func Forward[Req, Resp proto.Message](ctx context.Context, uc *biz.PlaneUsecase, operation string, req Req) (Resp, error) {
	var zero Resp
	caller, err := CallerFromContext(ctx)
	if err != nil {
		return zero, err
	}
	return biz.Forward[Req, Resp](ctx, uc, caller, operation, req)
}
