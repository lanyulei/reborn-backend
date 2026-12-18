package runner

import (
	"context"
	"errors"
	"time"

	pc "github.com/lanyulei/reborn/backend/kit/provisioncontract"
)

// 租约与停止。全部计时只用本机单调时钟量间隔，不拿本机时间与引擎的时间比较。
//
// 向执行器发中断的四种情况：引擎在上报应答里要求停止；上报或状态读写得到 409（租约或围栏失效——同时停止
// 上报、不报结束）；距上次成功续租已过租约的 3/4；自运行开始已过运行时限。

// renewedAt 上次成功续租的时刻。
func (s *session) renewedAt() time.Time {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.renewed
}

// reportOnce 上报一次：续租 + 待上报的日志块与进度事件。成功后丢弃已确认的内容；more 报告是否值得立即接着报
// （还有没装下的内容，且这一次引擎确有确认——引擎不确认时不空转）。
func (s *session) reportOnce(ctx context.Context) (more bool, err error) {
	before := s.out.confirmed()
	chunks, events, more := s.out.pending()
	// 续租时刻取请求发出之前：引擎的租约从它收到请求时起算，不会早于这一刻。取应答到达的时刻的话，一次耗时
	// 接近超时才成功的上报会让节点以为租约比引擎那边新，自停点（租约的 3/4）就落在引擎的租约到期之后。
	sent := s.clk.Now()
	resp, err := s.eng.report(ctx, &pc.ReportRequest{
		RunID: s.task.RunID, LeaseToken: s.task.LeaseToken, Chunks: chunks, Events: events,
	})
	if err != nil {
		if errors.Is(err, errLeaseLost) {
			s.interrupt(causeLost, "")
		}
		return false, err
	}
	s.mu.Lock()
	s.renewed = sent
	s.mu.Unlock()
	s.out.ack(resp.AckSeq, resp.AckEventSeq)
	if resp.Stop {
		s.interrupt(causeStop, "")
	}
	return more && s.out.confirmed() > before, nil
}

// reportLoop 周期上报：每 lease/4 一次；有内容没装下时立即接着报；缓冲被写满时提前报；失败按退避重试
// （不超过 lease/4）。stop 关闭、ctx 取消或租约失效即结束。
func (s *session) reportLoop(ctx context.Context, stop <-chan struct{}) {
	interval := s.lease / 4
	// 第一次立即上报：租约从引擎把运行置为执行中起算，任务到达节点之前已经过去了签发凭据与传输的时间，
	// 再等一个周期才续租会把余量用掉。
	wait := time.Duration(0)
	failures := 0
	for {
		if wait > 0 {
			select {
			case <-stop:
				return
			case <-ctx.Done():
				return
			case <-s.clk.After(wait):
			case <-s.out.full():
			}
		}
		select {
		case <-stop:
			return
		default:
		}
		more, err := s.reportOnce(ctx)
		switch {
		case err == nil:
			if failures > 0 {
				s.log.Info("report recovered", "failures", failures)
			}
			failures = 0
			wait = interval
			if more {
				wait = 0
			}
		case errors.Is(err, errLeaseLost):
			return
		default:
			if failures++; failures == 1 {
				s.log.Error("report failed, retrying", "error", err)
			}
			wait = min(interval, s.backoff(failures))
		}
	}
}

// watchdog 看门：续租迟迟不成功或运行超时就向执行器发中断。与上报分开——上报卡在一次慢请求里时，
// 自停不能跟着被拖住。
func (s *session) watchdog(stop <-chan struct{}) {
	limit := s.lease * 3 / 4
	for {
		now := s.clk.Now()
		sinceRenew := now.Sub(s.renewedAt())
		if sinceRenew >= limit {
			s.interrupt(causeLease, "")
			return
		}
		next := limit - sinceRenew
		if s.deadline > 0 {
			elapsed := now.Sub(s.begin)
			if elapsed >= s.deadline {
				s.interrupt(causeDeadline, "")
				return
			}
			next = min(next, s.deadline-elapsed)
		}
		select {
		case <-stop:
			return
		case <-s.clk.After(next):
		}
	}
}

// flush 运行结束后把剩余的日志与事件交完：直到全部被确认、租约失效、超过时限或节点硬停止。
func (s *session) flush(ctx context.Context) {
	start := s.clk.Now()
	for failures := 0; !s.out.drained(); {
		more, err := s.reportOnce(ctx)
		switch {
		case err == nil && (more || s.out.drained()):
			failures = 0
			continue
		case errors.Is(err, errLeaseLost):
			return
		}
		// 请求失败，或引擎没有确认完：退避后再报。
		failures++
		if s.clk.Now().Sub(start) >= s.tn.flushTimeout || !s.sleep(s.backoff(failures)) {
			s.log.Error("could not deliver all logs and events before finishing", "error", err)
			return
		}
	}
}
