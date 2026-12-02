// Package natsbus 事件总线的 NATS JetStream 骨干：连接、流的创建、发布、durable 订阅与死信。
// 只在 data / worker 层使用（biz 层只见 kit/eventbus 的信封与 Handler）。
package natsbus

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"github.com/lanyulei/reborn/backend/kit/eventbus"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

// 缺省参数。
const (
	defaultAckWait    = time.Minute
	defaultMaxDeliver = 10
	defaultStreamAge  = 7 * 24 * time.Hour
	defaultDedup      = 2 * time.Minute
	defaultBatch      = 64
	defaultFetchWait  = 5 * time.Second
	publishTimeout    = 5 * time.Second
	setupTimeout      = 10 * time.Second
)

// Options 连接参数。凭据按服务分开：每个服务一个 NATS 用户，发布权限限定自己的主题前缀。
type Options struct {
	URL string
	// Name 连接名（服务名，也是 Producer）。
	Name string
	// User / Password 或 Token 二选一。
	User, Password string
	Token          string
	// Replicas 流副本数（生产 3，开发 1）；AckWait / MaxDeliver 消费者缺省值（订阅时可覆盖）。
	Replicas   int
	AckWait    time.Duration
	MaxDeliver int
	// StreamMaxAge 流保留期；缺省 7 天。
	StreamMaxAge time.Duration
}

func (o Options) withDefaults() Options {
	if o.URL == "" {
		o.URL = nats.DefaultURL
	}
	if o.Replicas <= 0 {
		o.Replicas = 1
	}
	if o.AckWait <= 0 {
		o.AckWait = defaultAckWait
	}
	if o.MaxDeliver <= 0 {
		o.MaxDeliver = defaultMaxDeliver
	}
	if o.StreamMaxAge <= 0 {
		o.StreamMaxAge = defaultStreamAge
	}
	return o
}

// Bus 一条到 JetStream 的连接与两条流（事件流、死信流）。
type Bus struct {
	nc     *nats.Conn
	js     jetstream.JetStream
	events jetstream.Stream
	dlq    jetstream.Stream
	opts   Options
	log    *slog.Logger
}

// Connect 连接并幂等创建流（CreateOrUpdate：参数变更随进程重启生效）。连不上即返回错误：是否把它当作
// 启动失败由调用方决定（接入总线的服务应当失败，见设计稿 2.5）。
func Connect(ctx context.Context, opts Options, log *slog.Logger) (*Bus, func(), error) {
	opts = opts.withDefaults()
	if log == nil {
		log = slog.New(slog.DiscardHandler)
	}
	nopts := []nats.Option{nats.Name("reborn-" + opts.Name), nats.MaxReconnects(-1), nats.ReconnectWait(2 * time.Second)}
	switch {
	case opts.User != "":
		nopts = append(nopts, nats.UserInfo(opts.User, opts.Password))
	case opts.Token != "":
		nopts = append(nopts, nats.Token(opts.Token))
	}
	nc, err := nats.Connect(opts.URL, nopts...)
	if err != nil {
		return nil, nil, fmt.Errorf("eventbus: connect %s: %w", opts.URL, err)
	}
	js, err := jetstream.New(nc)
	if err != nil {
		nc.Close()
		return nil, nil, fmt.Errorf("eventbus: init jetstream: %w", err)
	}
	b := &Bus{nc: nc, js: js, opts: opts, log: log}
	sctx, cancel := context.WithTimeout(ctx, setupTimeout)
	defer cancel()
	if b.events, err = js.CreateOrUpdateStream(sctx, jetstream.StreamConfig{
		Name: eventbus.StreamName, Subjects: []string{eventbus.SubjectPrefix + ">"},
		// Limits：多个消费者各取所需，按保留期清理；不用 WorkQueue（它会在第一个消费者 ack 后删掉消息）。
		Retention: jetstream.LimitsPolicy, Storage: jetstream.FileStorage, Replicas: opts.Replicas,
		Duplicates: defaultDedup, MaxAge: opts.StreamMaxAge, Discard: jetstream.DiscardOld,
	}); err != nil {
		nc.Close()
		return nil, nil, fmt.Errorf("eventbus: ensure stream %s: %w", eventbus.StreamName, err)
	}
	if b.dlq, err = js.CreateOrUpdateStream(sctx, jetstream.StreamConfig{
		Name: eventbus.DLQStreamName, Subjects: []string{eventbus.DLQSubjectPrefix + ">"},
		Retention: jetstream.LimitsPolicy, Storage: jetstream.FileStorage, Replicas: opts.Replicas,
		MaxAge: 4 * opts.StreamMaxAge, Discard: jetstream.DiscardOld,
	}); err != nil {
		nc.Close()
		return nil, nil, fmt.Errorf("eventbus: ensure stream %s: %w", eventbus.DLQStreamName, err)
	}
	return b, func() { _ = nc.Drain(); nc.Close() }, nil
}

// Options 生效参数。
func (b *Bus) Options() Options { return b.opts }

// Healthy 连接是否可用（/healthz 的 bus 字段）；nil 接收者（未接入总线）视为健康。
func (b *Bus) Healthy() error {
	if b == nil {
		return nil
	}
	if !b.nc.IsConnected() {
		return errors.New("nats disconnected")
	}
	return nil
}

// Publish 同步发布一条事件（等 JetStream 确认）。relay 用它；Msg-Id = 事件 ID，2 分钟内重复发布被去重。
func (b *Bus) Publish(ctx context.Context, ev *eventbus.Event) error {
	raw, err := ev.Encode()
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, publishTimeout)
	defer cancel()
	msg := &nats.Msg{Subject: ev.Subject(), Data: raw, Header: nats.Header{}}
	msg.Header.Set(jetstream.MsgIDHeader, ev.ID)
	_, err = b.js.PublishMsg(ctx, msg)
	eventbus.RecordPublished(ctx, ev.Producer, ev.Topic, err)
	if err != nil {
		return fmt.Errorf("eventbus: publish %s: %w", ev.Subject(), err)
	}
	return nil
}

// toDLQ 把一条无法处理的消息写进死信流（原主题、消费者、原因、投递次数记在头里），然后终止重投。
// 死信写不进去时不终止（让它按 AckWait 重投，等死信流恢复），返回错误。
func (b *Bus) toDLQ(ctx context.Context, consumer string, m jetstream.Msg, reason string, deliveries uint64) error {
	ctx, cancel := context.WithTimeout(ctx, publishTimeout)
	defer cancel()
	msg := &nats.Msg{Subject: eventbus.DLQSubjectPrefix + consumer, Data: m.Data(), Header: nats.Header{}}
	msg.Header.Set("Reborn-Origin-Subject", m.Subject())
	msg.Header.Set("Reborn-Consumer", consumer)
	msg.Header.Set("Reborn-Reason", truncate(reason, 512))
	msg.Header.Set("Reborn-Deliveries", fmt.Sprint(deliveries))
	if id := m.Headers().Get(jetstream.MsgIDHeader); id != "" {
		msg.Header.Set(jetstream.MsgIDHeader, "dlq-"+consumer+"-"+id)
	}
	if _, err := b.js.PublishMsg(ctx, msg); err != nil {
		return fmt.Errorf("eventbus: write dead letter for %s: %w", consumer, err)
	}
	return m.Term()
}

func truncate(s string, n int) string {
	if len(s) <= n {
		return s
	}
	cut := n
	for cut > 0 && s[cut]&0xC0 == 0x80 {
		cut--
	}
	return s[:cut]
}

// ConsumerPending 某消费者未投递的消息数（积压指标）。
func (b *Bus) ConsumerPending(ctx context.Context, consumer string) (uint64, error) {
	c, err := b.events.Consumer(ctx, consumer)
	if err != nil {
		return 0, err
	}
	info, err := c.Info(ctx)
	if err != nil {
		return 0, err
	}
	return info.NumPending, nil
}

// subjectsFilter 校验订阅过滤主题都在事件流的前缀下。
func subjectsFilter(filter []string) error {
	if len(filter) == 0 {
		return errors.New("eventbus: subscription needs at least one filter subject")
	}
	for _, s := range filter {
		if !strings.HasPrefix(s, eventbus.SubjectPrefix) {
			return fmt.Errorf("eventbus: filter subject %q must be under %s", s, eventbus.SubjectPrefix)
		}
	}
	return nil
}

// DeadLetter 死信流里的一条。
type DeadLetter struct {
	Consumer   string
	Origin     string // 原主题
	Reason     string
	Deliveries string
	Event      *Event
	Raw        []byte
}

// Event 死信里解得出的信封（解不出为 nil，只有 Raw）。
type Event = eventbus.Event

// DeadLetters 读死信流（按消费者过滤；consumer 为空读全部），至多 limit 条，不确认也不删除。运维工具用。
func (b *Bus) DeadLetters(ctx context.Context, consumer string, limit int) ([]DeadLetter, error) {
	subject := eventbus.DLQSubjectPrefix + ">"
	if consumer != "" {
		subject = eventbus.DLQSubjectPrefix + consumer
	}
	c, err := b.dlq.OrderedConsumer(ctx, jetstream.OrderedConsumerConfig{FilterSubjects: []string{subject}})
	if err != nil {
		return nil, fmt.Errorf("eventbus: open dead-letter reader: %w", err)
	}
	out := make([]DeadLetter, 0, min(limit, 1000))
	for len(out) < limit {
		batch, err := c.Fetch(min(limit-len(out), 100), jetstream.FetchMaxWait(2*time.Second))
		if err != nil {
			return out, fmt.Errorf("eventbus: read dead letters: %w", err)
		}
		n := 0
		for m := range batch.Messages() {
			n++
			d := DeadLetter{
				Consumer: m.Headers().Get("Reborn-Consumer"), Origin: m.Headers().Get("Reborn-Origin-Subject"),
				Reason: m.Headers().Get("Reborn-Reason"), Deliveries: m.Headers().Get("Reborn-Deliveries"), Raw: m.Data(),
			}
			d.Event, _ = eventbus.Decode(m.Data())
			out = append(out, d)
		}
		if n == 0 {
			break
		}
	}
	return out, nil
}

// Replay 把一条死信重新发布到它原来的主题（新的事件 ID 后缀 -replay-<n>，避免被去重窗口吞掉；原信封内容不变）。
// 只负责重发，不从死信流删除：重放记录留在死信流里直到保留期到期。
func (b *Bus) Replay(ctx context.Context, d DeadLetter) error {
	if d.Origin == "" || d.Event == nil {
		return errors.New("eventbus: dead letter has no origin subject or undecodable envelope")
	}
	ctx, cancel := context.WithTimeout(ctx, publishTimeout)
	defer cancel()
	msg := &nats.Msg{Subject: d.Origin, Data: d.Raw, Header: nats.Header{}}
	msg.Header.Set(jetstream.MsgIDHeader, d.Event.ID+"-replay-"+fmt.Sprint(time.Now().UnixNano()))
	if _, err := b.js.PublishMsg(ctx, msg); err != nil {
		return fmt.Errorf("eventbus: replay %s: %w", d.Event.ID, err)
	}
	return nil
}
