package natsbus

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"regexp"
	"sync"
	"time"

	"github.com/lanyulei/reborn/backend/kit/eventbus"

	"github.com/nats-io/nats.go/jetstream"
)

// Subscription 一个消费者。Name 是 durable 名（<service>-<handler>，多副本共享同一个 durable 即队列组）。
type Subscription struct {
	Name string
	// Filter 订阅的主题（可带通配），都须在 reborn. 之下。
	Filter []string
	// Handler 处理器（见 eventbus.Handler 的约定）。
	Handler eventbus.Handler
	// AckWait 单条处理时限（超过即重投）；MaxDeliver 投递上限（含首次），到达后进死信；0 取连接缺省。
	AckWait    time.Duration
	MaxDeliver int
	// Batch 一次拉取的条数；FetchWait 没有消息时等待多久再拉；0 取缺省。
	Batch     int
	FetchWait time.Duration
	// Concurrency 一批内并发处理的条数；≤1 顺序处理。
	Concurrency int
	// Ordered 严格按流顺序逐条处理：服务端同一时刻只投递一条（MaxAckPending=1），多副本之间也串行。
	// 给有先后关系的事件（如「不可用」与「已恢复」）用；吞吐低，只用于低频主题。
	Ordered bool
}

var durablePattern = regexp.MustCompile(`^[A-Za-z0-9_-]+$`)

// Subscriber durable 消费者的拉取循环；实现 kratos transport.Server（Start 阻塞拉取，Stop 停止拉取并等在途处理完）。
type Subscriber struct {
	bus  *Bus
	spec Subscription
	log  *slog.Logger

	mu     sync.Mutex
	cancel context.CancelFunc
	done   chan struct{}
}

// Subscribe 校验订阅参数并构造 Subscriber（消费者在 Start 时创建 / 更新）。
func (b *Bus) Subscribe(spec Subscription) (*Subscriber, error) {
	if !durablePattern.MatchString(spec.Name) {
		return nil, fmt.Errorf("eventbus: invalid consumer name %q", spec.Name)
	}
	if spec.Handler == nil {
		return nil, fmt.Errorf("eventbus: consumer %s has no handler", spec.Name)
	}
	if err := subjectsFilter(spec.Filter); err != nil {
		return nil, err
	}
	if spec.AckWait <= 0 {
		spec.AckWait = b.opts.AckWait
	}
	if spec.MaxDeliver <= 0 {
		spec.MaxDeliver = b.opts.MaxDeliver
	}
	if spec.Batch <= 0 {
		spec.Batch = defaultBatch
	}
	if spec.FetchWait <= 0 {
		spec.FetchWait = defaultFetchWait
	}
	if spec.Concurrency <= 0 {
		spec.Concurrency = 1
	}
	if spec.Ordered {
		spec.Concurrency, spec.Batch = 1, 1
	}
	return &Subscriber{bus: b, spec: spec, log: b.log.With("consumer", spec.Name)}, nil
}

// Name 消费者名。
func (s *Subscriber) Name() string { return s.spec.Name }

// Start implements transport.Server：创建 / 更新 durable 消费者，阻塞拉取直到 Stop。
func (s *Subscriber) Start(ctx context.Context) error {
	s.mu.Lock()
	ctx, s.cancel = context.WithCancel(context.WithoutCancel(ctx))
	s.done = make(chan struct{})
	done := s.done
	s.mu.Unlock()
	defer close(done)

	consumer, err := s.ensureConsumer(ctx)
	if err != nil {
		return err
	}
	s.log.Info("event consumer started", "filter", s.spec.Filter)
	backoff := time.Second
	for ctx.Err() == nil {
		batch, err := consumer.Fetch(s.spec.Batch, jetstream.FetchMaxWait(s.spec.FetchWait))
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			s.log.WarnContext(ctx, "event consumer fetch failed", "error", err)
			if !sleep(ctx, backoff) {
				return nil
			}
			backoff = min(backoff*2, 30*time.Second)
			continue
		}
		backoff = time.Second
		s.process(ctx, batch)
		if err := batch.Error(); err != nil && !errors.Is(err, context.Canceled) && !errors.Is(err, context.DeadlineExceeded) {
			s.log.WarnContext(ctx, "event consumer batch ended with error", "error", err)
		}
	}
	return nil
}

// Stop implements transport.Server：停止拉取，等在途的处理完（受 ctx 限时）。
func (s *Subscriber) Stop(ctx context.Context) error {
	s.mu.Lock()
	cancel, done := s.cancel, s.done
	s.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	if done != nil {
		select {
		case <-done:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return nil
}

func (s *Subscriber) ensureConsumer(ctx context.Context) (jetstream.Consumer, error) {
	cctx, cancel := context.WithTimeout(ctx, setupTimeout)
	defer cancel()
	maxAckPending := 4 * s.spec.Batch
	if s.spec.Ordered {
		maxAckPending = 1
	}
	c, err := s.bus.events.CreateOrUpdateConsumer(cctx, jetstream.ConsumerConfig{
		Durable: s.spec.Name, FilterSubjects: s.spec.Filter,
		AckPolicy: jetstream.AckExplicitPolicy, AckWait: s.spec.AckWait, MaxDeliver: s.spec.MaxDeliver,
		MaxAckPending: maxAckPending, DeliverPolicy: jetstream.DeliverAllPolicy,
	})
	if err != nil {
		return nil, fmt.Errorf("eventbus: ensure consumer %s: %w", s.spec.Name, err)
	}
	return c, nil
}

// process 处理一批。停机（ctx 取消）后未开始的消息不处理也不 nak：留在服务端，AckWait 到期重投。
func (s *Subscriber) process(ctx context.Context, batch jetstream.MessageBatch) {
	if s.spec.Concurrency <= 1 {
		for m := range batch.Messages() {
			if ctx.Err() != nil {
				continue
			}
			s.handle(ctx, m)
		}
		return
	}
	var wg sync.WaitGroup
	sem := make(chan struct{}, s.spec.Concurrency)
	for m := range batch.Messages() {
		if ctx.Err() != nil {
			continue
		}
		sem <- struct{}{}
		wg.Add(1)
		go func(m jetstream.Msg) {
			defer wg.Done()
			defer func() { <-sem }()
			s.handle(ctx, m)
		}(m)
	}
	wg.Wait()
}

// handle 处理一条：解码失败 → 死信；处理器 nil → ack；ErrDrop → 死信；其它错误 → 到投递上限进死信，否则按退避重投。
func (s *Subscriber) handle(ctx context.Context, m jetstream.Msg) {
	deliveries := uint64(1)
	if md, err := m.Metadata(); err == nil {
		deliveries = md.NumDelivered
	}
	ev, err := eventbus.Decode(m.Data())
	if err != nil {
		s.dead(ctx, m, "undecodable event: "+err.Error(), deliveries)
		return
	}
	// 一批消息的 AckWait 从投递时起算，而处理时限（下面的 hctx）从轮到它时起算：排在批尾的消息等前面的处理完
	// 已经耗掉一截，不重置的话还在处理中就到期重投（重复处理、NumDelivered 虚增）。开始处理前把计时器重置一次；
	// 失败无妨（照旧按原计时器）。
	_ = m.InProgress()
	hctx, cancel := context.WithTimeout(ctx, s.spec.AckWait)
	err = s.safeHandle(hctx, ev)
	cancel()
	switch {
	case err == nil:
		if err := m.Ack(); err != nil {
			s.log.WarnContext(ctx, "event ack failed, it will be redelivered", "event", ev.ID, "error", err)
			return
		}
		eventbus.RecordConsumed(ctx, s.spec.Name, eventbus.OutcomeAcked)
	case errors.Is(err, eventbus.ErrDrop):
		s.dead(ctx, m, err.Error(), deliveries)
	case ctx.Err() != nil:
		// 正在停机：不记失败，留给 AckWait 重投。
		return
	case deliveries >= uint64(s.spec.MaxDeliver): //nolint:gosec // MaxDeliver 为正的小整数。
		s.dead(ctx, m, "max deliveries reached: "+err.Error(), deliveries)
	default:
		delay := min(5*time.Second<<min(deliveries-1, 6), 5*time.Minute)
		s.log.WarnContext(ctx, "event handler failed, will redeliver", "event", ev.ID, "topic", ev.Topic, "deliveries", deliveries, "retry_in", delay, "error", err)
		if err := m.NakWithDelay(delay); err != nil {
			s.log.WarnContext(ctx, "event nak failed", "event", ev.ID, "error", err)
		}
		eventbus.RecordConsumed(ctx, s.spec.Name, eventbus.OutcomeRetried)
	}
}

func (s *Subscriber) safeHandle(ctx context.Context, ev *eventbus.Event) (err error) {
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("handler panicked: %v", r)
		}
	}()
	return s.spec.Handler(ctx, ev)
}

func (s *Subscriber) dead(ctx context.Context, m jetstream.Msg, reason string, deliveries uint64) {
	s.log.ErrorContext(ctx, "event moved to the dead-letter stream", "subject", m.Subject(), "reason", reason, "deliveries", deliveries)
	if err := s.bus.toDLQ(context.WithoutCancel(ctx), s.spec.Name, m, reason, deliveries); err != nil {
		s.log.ErrorContext(ctx, "dead-letter write failed, the event will be redelivered", "error", err)
		return
	}
	eventbus.RecordConsumed(ctx, s.spec.Name, eventbus.OutcomeDead)
}

func sleep(ctx context.Context, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-t.C:
		return true
	}
}
