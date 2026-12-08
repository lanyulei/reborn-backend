package biz

import (
	"context"
	"log/slog"
	"time"

	"github.com/lanyulei/reborn/backend/kit/audit"
	"github.com/lanyulei/reborn/backend/kit/paging"
)

// OperationLog 操作日志（接口写操作审计）领域模型：append-only，由传输层的审计中间件写入。空串 = 未取到，
// data 层落库为 NULL（UserID / IP / ConversationID）。
type OperationLog struct {
	ID             string
	UserID         string
	Username       string
	Operation      string
	Code           string
	Title          string
	Target         string
	IP             string
	ConversationID string
	// Status 0=成功，否则为错误状态码；Reason 失败时的业务错误码。
	Status  int32
	Reason  string
	Latency time.Duration
	// Request 请求参数 JSON（已打码、已截断）；空串 = 没有（二进制请求体）。
	Request    string
	CreateTime time.Time
}

// OperationLogFilter 操作日志列表过滤条件；零值字段表示不过滤。
type OperationLogFilter struct {
	// ID 日志 ID（= 那次请求的服务端请求 ID），精确匹配。
	ID        string
	Username  string
	UserID    string
	Operation string
	Target    string
	Failed    *bool
	StartTime *time.Time
	EndTime   *time.Time
}

// OperationLogWriter 批量写入（data 实现）；由 kit/audit 的缓冲在后台调用。
type OperationLogWriter interface {
	WriteOperationLogs(ctx context.Context, logs []*OperationLog) error
}

// OperationLogReader 管理端检索（data 实现）。
type OperationLogReader interface {
	ListOperationLogs(ctx context.Context, filter OperationLogFilter, page, pageSize int64) ([]*OperationLog, int64, error)
}

// OperationLogUsecase 操作日志查询用例。
type OperationLogUsecase struct {
	reader OperationLogReader
}

// NewOperationLogUsecase new an OperationLogUsecase.
func NewOperationLogUsecase(reader OperationLogReader) *OperationLogUsecase {
	return &OperationLogUsecase{reader: reader}
}

// List 分页查询操作日志。
func (uc *OperationLogUsecase) List(ctx context.Context, filter OperationLogFilter, page, pageSize int64) ([]*OperationLog, int64, error) {
	page, pageSize = paging.Normalize(page, pageSize)
	return uc.reader.ListOperationLogs(ctx, filter, page, pageSize)
}

// OperationLogRecorder 请求路径上的记录入口：异步缓冲（kit/audit），从不阻塞请求；进程停止时把剩余的写完。
type OperationLogRecorder struct {
	buf *audit.Buffer[*OperationLog]
}

// NewOperationLogRecorder new an OperationLogRecorder.
func NewOperationLogRecorder(writer OperationLogWriter, logger *slog.Logger) *OperationLogRecorder {
	sink := audit.SinkFunc[*OperationLog](writer.WriteOperationLogs)
	return &OperationLogRecorder{buf: audit.New[*OperationLog](sink, audit.Options{Name: "operation-log", Logger: logger})}
}

// Record 入队一条日志。
func (r *OperationLogRecorder) Record(log *OperationLog) { r.buf.Record(log) }

// Close 停止接收并写完剩余的（kratos AfterStop 钩子）。
func (r *OperationLogRecorder) Close(ctx context.Context) error {
	// kratos 的 AfterStop 钩子拿到的 ctx 已经取消（Stop 先 cancel 再跑钩子）：这里只借它的值，不继承取消。
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
	defer cancel()
	return r.buf.Close(ctx)
}

// Stats 计数：已写、丢弃、写失败。
func (r *OperationLogRecorder) Stats() (written, dropped, failed int64) { return r.buf.Stats() }
