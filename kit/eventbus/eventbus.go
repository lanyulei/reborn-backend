// Package eventbus 跨服务的事件总线（NATS JetStream 骨干，PostgreSQL 仍是事实源）。
//
// 服务之间「发生了什么」此前靠「往表里写一行、对方轮询」：每多一种协作就多一张表、一条循环、一组指标。本包把它
// 收成一份：
//   - 发布方在**业务事务**里往自己的发件箱表写一行（OutboxInsertSQL），relay 循环（pgoutbox 子包，跑在 kit/workq 上）
//     再把它发到 JetStream；用户请求永远不等 NATS。
//   - 消费方以 durable consumer 订阅（natsbus 子包），处理成功 ack、失败按退避 nak、超过投递上限进死信流；
//     处理器在自己的业务事务里先过消费门闩（ConsumedGateSQL）再写业务，重复投递按成功处理。
//   - 命令类的工作队列（需要租约、围栏、按条件领取）不上总线，继续用 kit/workq + 表；总线只传事件。
//
// 本包只含与骨干无关的部分（信封、主题、SQL 片段、观测钩子），biz 层可用；natsbus（NATS 客户端）与
// pgoutbox（pgx）只在 data / worker 层使用。
package eventbus

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"strings"
	"sync"
	"time"
)

// 主题与流的命名。
const (
	// SubjectPrefix 全部事件主题的前缀：reborn.<producer>.<topic>。
	SubjectPrefix = "reborn."
	// StreamName 事件流；DLQStreamName 死信流（主题 reborn_dlq.<consumer>：不能在 reborn. 之下，两条流的主题不得重叠）。
	StreamName    = "REBORN_EVENTS"
	DLQStreamName = "REBORN_EVENTS_DLQ"
	// DLQSubjectPrefix 死信主题前缀。
	DLQSubjectPrefix = "reborn_dlq."
	// SchemaVersion 当前信封版本。
	SchemaVersion = 1
	// MaxPayloadBytes 载荷上限：事件只带标识与少量字段，大对象由消费方按 ID 回查。
	MaxPayloadBytes = 64 << 10
)

// namePattern 生产者与主题段的合法字符（小写字母、数字、点、连字符、下划线）。
var namePattern = regexp.MustCompile(`^[a-z0-9][a-z0-9._-]*$`)

// Event 事件信封。
type Event struct {
	// ID 事件 ID（uuid v7，也是 JetStream 的 Msg-Id：2 分钟内重复发布被去重）。
	ID string `json:"id"`
	// Producer 发布服务（core / monitor / job / ai …）；Topic 事件类型（如 incident.opened）。
	Producer string `json:"producer"`
	Topic    string `json:"topic"`
	// Key 业务键（如故障 ID）：消费方按它去重 / 分区；可空。
	Key string `json:"key,omitempty"`
	// Time 事件发生时间（发布方业务事务里的时刻）。
	Time time.Time `json:"time"`
	// TraceID 发布方的 OTel trace，消费方恢复到 ctx 以串联调用链；可空。
	TraceID string `json:"traceId,omitempty"`
	// Version 信封版本；Payload 载荷（各主题的结构见 events 子包，只加字段不改字段）。
	Version int             `json:"version"`
	Payload json.RawMessage `json:"payload,omitempty"`
}

// Subject 事件的 NATS 主题：reborn.<producer>.<topic>。
func (e *Event) Subject() string { return SubjectPrefix + e.Producer + "." + e.Topic }

// Subject 由生产者与主题拼出 NATS 主题（订阅过滤用）；topic 可带通配（如 "alert.>"）。
func Subject(producer, topic string) string { return SubjectPrefix + producer + "." + topic }

// Validate 发布前的自检：标识齐全、名字合法、载荷不超上限、是合法 JSON。
func (e *Event) Validate() error {
	switch {
	case e.ID == "":
		return errors.New("eventbus: event id is required")
	case !namePattern.MatchString(e.Producer):
		return fmt.Errorf("eventbus: invalid producer %q", e.Producer)
	case !namePattern.MatchString(e.Topic) || strings.Contains(e.Topic, ">") || strings.Contains(e.Topic, "*"):
		return fmt.Errorf("eventbus: invalid topic %q", e.Topic)
	case len(e.Payload) > MaxPayloadBytes:
		return fmt.Errorf("eventbus: payload of %s exceeds %d bytes", e.Topic, MaxPayloadBytes)
	case len(e.Payload) > 0 && !json.Valid(e.Payload):
		return fmt.Errorf("eventbus: payload of %s is not valid JSON", e.Topic)
	}
	return nil
}

// Encode 信封编码（Version 为 0 时补当前版本）。
func (e *Event) Encode() ([]byte, error) {
	if e.Version == 0 {
		e.Version = SchemaVersion
	}
	if err := e.Validate(); err != nil {
		return nil, err
	}
	return json.Marshal(e)
}

// Decode 解码信封；版本高于本进程认识的拒收（消费方应先升级）。
func Decode(raw []byte) (*Event, error) {
	var e Event
	if err := json.Unmarshal(raw, &e); err != nil {
		return nil, fmt.Errorf("eventbus: decode event: %w", err)
	}
	if e.Version > SchemaVersion {
		return nil, fmt.Errorf("eventbus: event %s has schema version %d, this consumer understands %d", e.ID, e.Version, SchemaVersion)
	}
	if err := e.Validate(); err != nil {
		return nil, err
	}
	return &e, nil
}

// ErrDrop 处理器返回它（或包装它）表示这条事件不可能处理成功（载荷不合法、对象已不存在且无需重试）：
// 直接进死信流，不再重投。
var ErrDrop = errors.New("eventbus: drop event")

// Handler 事件处理器。返回 nil 确认；返回错误按退避重投（到投递上限进死信）；返回 ErrDrop 直接进死信。
// 处理器须幂等：在自己的业务事务里先过 ConsumedGateSQL 的门闩再写业务，门闩没插进去（重复投递）直接返回 nil。
type Handler func(ctx context.Context, ev *Event) error

// Outcome 一条事件在消费端的处置结果（指标用）。
type Outcome string

// 处置结果取值。
const (
	OutcomeAcked   Outcome = "acked"
	OutcomeRetried Outcome = "retried"
	OutcomeDead    Outcome = "dead"
)

// Recorder 观测钩子（进程级，由各服务的指标实现）；nil 安全。
type Recorder interface {
	// Published relay 发布了一条（成功 / 失败）。
	Published(ctx context.Context, producer, topic string, err error)
	// Consumed 消费端处置了一条。
	Consumed(ctx context.Context, consumer string, outcome Outcome)
}

var (
	recorderMu sync.RWMutex
	recorder   Recorder
)

// SetRecorder 设置全进程的观测钩子（装配期调用一次；传 nil 关闭）。
func SetRecorder(r Recorder) {
	recorderMu.Lock()
	defer recorderMu.Unlock()
	recorder = r
}

// RecordPublished / RecordConsumed 供 natsbus / pgoutbox 调用。
func RecordPublished(ctx context.Context, producer, topic string, err error) {
	if r := currentRecorder(); r != nil {
		r.Published(ctx, producer, topic, err)
	}
}

func RecordConsumed(ctx context.Context, consumer string, outcome Outcome) {
	if r := currentRecorder(); r != nil {
		r.Consumed(ctx, consumer, outcome)
	}
}

func currentRecorder() Recorder {
	recorderMu.RLock()
	defer recorderMu.RUnlock()
	return recorder
}
