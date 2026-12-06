// Package service 实现 api/assistant/v1 生成的服务接口（core 侧）：全部请求在 core 完成鉴权 / 授权 / 校验 / 限流后，
// 由 AI 网关域转给 AI 数据面执行（会话管理一元转发；Chat / Confirm 的 SSE 由 server 层原样中继）。
package service

import (
	"context"
	"io"

	v1 "github.com/lanyulei/reborn/backend/core/api/assistant/v1"
	biz "github.com/lanyulei/reborn/backend/core/internal/biz/aiplane"
	aiplaneservice "github.com/lanyulei/reborn/backend/core/internal/service/aiplane"

	"github.com/go-kratos/kratos/v3/errors"
)

// AssistantService 实现生成的 AssistantServiceServer（会话管理，转发）。
type AssistantService struct {
	uc *biz.PlaneUsecase
}

// NewAssistantService new an AssistantService.
func NewAssistantService(uc *biz.PlaneUsecase) *AssistantService { return &AssistantService{uc: uc} }

// ListConversations implements proto AssistantService/ListConversations.
func (s *AssistantService) ListConversations(ctx context.Context, req *v1.ListConversationsRequest) (*v1.ListConversationsResponse, error) {
	return aiplaneservice.Forward[*v1.ListConversationsRequest, *v1.ListConversationsResponse](ctx, s.uc, v1.OperationAssistantServiceListConversations, req)
}

// ListMessages implements proto AssistantService/ListMessages.
func (s *AssistantService) ListMessages(ctx context.Context, req *v1.ListMessagesRequest) (*v1.ListMessagesResponse, error) {
	return aiplaneservice.Forward[*v1.ListMessagesRequest, *v1.ListMessagesResponse](ctx, s.uc, v1.OperationAssistantServiceListMessages, req)
}

// Feedback implements proto AssistantService/Feedback.
func (s *AssistantService) Feedback(ctx context.Context, req *v1.FeedbackRequest) (*v1.FeedbackResponse, error) {
	return aiplaneservice.Forward[*v1.FeedbackRequest, *v1.FeedbackResponse](ctx, s.uc, v1.OperationAssistantServiceFeedback, req)
}

// DeleteConversation implements proto AssistantService/DeleteConversation.
func (s *AssistantService) DeleteConversation(ctx context.Context, req *v1.DeleteConversationRequest) (*v1.DeleteConversationResponse, error) {
	return aiplaneservice.Forward[*v1.DeleteConversationRequest, *v1.DeleteConversationResponse](ctx, s.uc, v1.OperationAssistantServiceDeleteConversation, req)
}

// AssistantChatService 实现生成的 AssistantChatServiceServer 并提供流式入口：生成接口的 Chat/Confirm 不会被路由到
// （HTTP 绑定由 server 层原生 SSE 路由承担），仅为满足接口返回 Unimplemented。
type AssistantChatService struct {
	uc *biz.PlaneUsecase
}

// NewAssistantChatService new an AssistantChatService.
func NewAssistantChatService(uc *biz.PlaneUsecase) *AssistantChatService {
	return &AssistantChatService{uc: uc}
}

// Chat implements proto AssistantChatService/Chat（占位：流式入口见 OpenChat）。
func (s *AssistantChatService) Chat(context.Context, *v1.ChatRequest) (*v1.ChatResponse, error) {
	return nil, errors.New(501, "NOT_IMPLEMENTED", "use the streaming endpoint")
}

// Confirm implements proto AssistantChatService/Confirm（占位：流式入口见 OpenConfirm）。
func (s *AssistantChatService) Confirm(context.Context, *v1.ConfirmRequest) (*v1.ConfirmResponse, error) {
	return nil, errors.New(501, "NOT_IMPLEMENTED", "use the streaming endpoint")
}

// OpenChat 以当前用户身份向数据面发起一轮对话，返回数据面的 SSE 响应体（server 层中继给浏览器）。
func (s *AssistantChatService) OpenChat(ctx context.Context, req *v1.ChatRequest) (io.ReadCloser, error) {
	caller, err := aiplaneservice.CallerFromContext(ctx)
	if err != nil {
		return nil, err
	}
	in := biz.StreamInput{Operation: v1.OperationAssistantChatServiceChat, Request: req, ConversationID: req.GetConversationId()}
	if c := req.GetContext(); c != nil {
		in.Context = &biz.ChatContext{Type: c.GetType(), ID: c.GetId()}
	}
	return s.uc.Stream(ctx, caller, in)
}

// OpenConfirm 对待确认操作做裁决并继续本轮对话。
func (s *AssistantChatService) OpenConfirm(ctx context.Context, req *v1.ConfirmRequest) (io.ReadCloser, error) {
	caller, err := aiplaneservice.CallerFromContext(ctx)
	if err != nil {
		return nil, err
	}
	return s.uc.Stream(ctx, caller, biz.StreamInput{Operation: v1.OperationAssistantChatServiceConfirm, Request: req, ConversationID: req.GetConversationId()})
}
