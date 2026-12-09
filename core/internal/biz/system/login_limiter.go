package biz

import (
	"context"
	stderrors "errors"
	"log/slog"
	"strings"
	"sync"
	"time"

	"github.com/lanyulei/reborn/backend/kit/throttle"

	"github.com/go-kratos/kratos/v3/errors"
)

// ErrLoginThrottled 登录失败次数过多被临时锁定（429）；reason 与全局限流
// 中间件（kratos ratelimit）同口径，不新增 proto ErrorReason。
var ErrLoginThrottled = errors.New(429, "RATELIMIT", "too many failed login attempts, please try again later")

// 登录失败限速参数：按（用户名, 来源 IP）对、按来源 IP、按用户名三级计数（计数在共享存储里，
// 多实例共用同一份阈值；见 loginLimiter）。主阈值挂在（用户名, IP）对上：别人
// 从其它地址输错密码不会把正主锁在门外（否则任何人都能持续锁定指定账号）。IP 阈值
// 高于它：NAT 出口后多个用户共享同一 IP。用户名全局阈值最高，只兜分布式爆破。
const (
	loginMaxFailuresPerUser       = 5
	loginMaxFailuresPerIP         = 20
	loginMaxFailuresPerUserGlobal = 50
	// loginFailureWindow 失败计数窗口：距上次失败超过该时长后计数清零。
	loginFailureWindow = 10 * time.Minute
	// loginLockout 达到阈值后的锁定时长。
	loginLockout = time.Minute
	// loginThrottleWriteTimeout 写共享计数的独立时限（不随请求取消）。
	loginThrottleWriteTimeout = 3 * time.Second
	// loginLimiterMaxEntries 计数表容量上限（防随机用户名撑爆内存）。
	loginLimiterMaxEntries = 10000
)

// 同一来源同时在校验口令的登录数有上限：口令派生并发槽位的一半（至少 1）。失败是在口令校验之后才计数
// 的——没有这道闸，一个来源一次并发发出几百个登录，全部通过「是否已锁定」的检查后排进口令派生的队列，
// 别的来源的登录要等它们逐个算完。超出上限的在自己来源的闸前等（不占全局槽位），等的也有上限，再多的
// 直接回 429。
var loginMaxInflightPerIP = max(1, cap(argon2Slots)/2)

// loginMaxQueuedPerIP 同一来源在闸前等待的登录数上限（办公网出口后的一批人同时登录属于正常情况，
// 应该排队而不是被拒）。
const loginMaxQueuedPerIP = 32

// loginAttempt 是单个键（用户名或 IP）的失败计数状态。
type loginAttempt struct {
	failures    int
	lastFailure time.Time
	lockedUntil time.Time
	// lockLogged 本轮锁定是否已经落过一条「锁定期内的尝试」审计（见 blockedOnce）。
	lockLogged bool
}

// LoginThrottleStore 登录失败计数的共享存储（各实例共用一份，实现见 data 层 system_login_throttle）。
// 键是 loginLimiterKeys 给出的（用户名, IP）对键 / 用户名键 / IP 键；时间一律取存储侧的时钟。
type LoginThrottleStore interface {
	// Locked 这些键里有没有处于锁定期的；record 报告这次被拒要不要落审计（每轮锁定只报告一次 true）。
	Locked(ctx context.Context, keys []string) (blocked, record bool, err error)
	// Fail 给每个键记一次失败（limits 与 keys 一一对应）：距上次失败超过 window 重新累计；达到阈值即锁定
	// lockout 并清零。
	Fail(ctx context.Context, keys []string, limits []int, window, lockout time.Duration) error
	// Clear 清掉一个键的计数（登录成功之后）。
	Clear(ctx context.Context, key string) error
}

// loginLimiter 登录失败限速器：阈值内的连续失败触发短时锁定，锁定期内的
// 登录在密码校验前直接拒绝（不再消耗 Argon2id）。
//
// 计数放在共享存储里（store，多实例共用一份阈值与锁定）；存储不可用时退回本进程的内存计数
// （有界 map + 惰性过期）——数据库抖动期间限速按单实例口径继续生效，不因此放开也不因此拒绝登录。
// store 为 nil（单元测试）时只用内存计数。并发闸（gate）始终是每进程的：它保护的是本进程的口令派生槽位。
type loginLimiter struct {
	store LoginThrottleStore
	log   *slog.Logger

	mu      sync.Mutex
	entries map[string]*loginAttempt
	// gate 按来源 IP 的并发闸（kit/throttle）。
	gate *throttle.Gate
	now  func() time.Time
}

func newLoginLimiter() *loginLimiter {
	return &loginLimiter{
		entries: make(map[string]*loginAttempt, 64),
		gate:    throttle.NewGate(throttle.GateOptions{MaxInflight: loginMaxInflightPerIP, MaxQueued: loginMaxQueuedPerIP}),
		now:     time.Now,
	}
}

// shared 接上共享存储与日志（store 为 nil 时保持只用内存计数）。
func (l *loginLimiter) shared(store LoginThrottleStore, log *slog.Logger) *loginLimiter {
	// 接口里装着 nil 指针也算没有（wire 之外的手工装配）。
	if store != nil {
		l.store = store
	}
	l.log = log
	return l
}

// enter 在开始口令校验前过来源的并发闸：在途的已满就等，等的也满了返回 ErrLoginThrottled；等待期间
// 请求被放弃返回 ctx 的错误。来源取不到（非 HTTP 传输）时不设限。err 为 nil 时调用方须在校验结束后
// 调用 leave。
func (l *loginLimiter) enter(ctx context.Context, ip string) (leave func(), err error) {
	leave, err = l.gate.Enter(ctx, ip)
	if stderrors.Is(err, throttle.ErrGateFull) {
		return nil, ErrLoginThrottled
	}
	return leave, err
}

// loginLimiterKeys 返回（用户名, IP）对键、用户名全局键与 IP 键（IP 取不到时无 IP 键，
// 对键退化为仅用户名）；用户名不区分大小写与首尾空白，防变体绕过计数。
func loginLimiterKeys(username, ip string) (pairKey, userKey, ipKey string) {
	name := strings.ToLower(strings.TrimSpace(username))
	pairKey, userKey = "p:"+name+"|"+ip, "u:"+name
	if ip != "" {
		ipKey = "i:" + ip
	}
	return pairKey, userKey, ipKey
}

// check 登录前的锁定检查（语义同 blockedOnce）：先问共享存储，存储不可用时用内存计数。
func (l *loginLimiter) check(ctx context.Context, username, ip string) (blocked, record bool) {
	if l.store != nil {
		pairKey, userKey, ipKey := loginLimiterKeys(username, ip)
		keys := []string{pairKey, userKey}
		if ipKey != "" {
			keys = append(keys, ipKey)
		}
		blocked, record, err := l.store.Locked(ctx, keys)
		if err == nil {
			return blocked, record
		}
		l.warn(ctx, "login throttle store unavailable, using in-process counters", err)
	}
	return l.blockedOnce(username, ip)
}

// failed 记一次凭据失败（语义同 fail）：记到共享存储，存储不可用时记到内存计数。
func (l *loginLimiter) failed(ctx context.Context, username, ip string) {
	if l.store != nil {
		pairKey, userKey, ipKey := loginLimiterKeys(username, ip)
		keys, limits := []string{pairKey, userKey}, []int{loginMaxFailuresPerUser, loginMaxFailuresPerUserGlobal}
		if ipKey != "" {
			keys, limits = append(keys, ipKey), append(limits, loginMaxFailuresPerIP)
		}
		// 请求被放弃也要把这次失败记下来：否则掐断连接就能绕过计数。
		sctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), loginThrottleWriteTimeout)
		err := l.store.Fail(sctx, keys, limits, loginFailureWindow, loginLockout)
		cancel()
		if err == nil {
			return
		}
		l.warn(ctx, "login throttle store unavailable, counting the failure in process", err)
	}
	l.fail(username, ip)
}

// passed 登录成功后清零该（用户名, IP）对的失败计数（语义同 succeed）。清不掉只是这一对的计数等窗口自然过期。
func (l *loginLimiter) passed(ctx context.Context, username, ip string) {
	l.succeed(username, ip)
	if l.store == nil {
		return
	}
	pairKey, _, _ := loginLimiterKeys(username, ip)
	sctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), loginThrottleWriteTimeout)
	defer cancel()
	if err := l.store.Clear(sctx, pairKey); err != nil {
		l.warn(ctx, "clear login throttle failed", err)
	}
}

func (l *loginLimiter) warn(ctx context.Context, msg string, err error) {
	if l.log != nil {
		l.log.WarnContext(ctx, msg, "error", err)
	}
}

// blocked 报告（用户名, IP）对、用户名全局或 IP 是否处于锁定期。
func (l *loginLimiter) blocked(username, ip string) bool {
	pairKey, userKey, ipKey := loginLimiterKeys(username, ip)
	now := l.now()
	l.mu.Lock()
	defer l.mu.Unlock()
	for _, key := range []string{pairKey, userKey, ipKey} {
		if e, ok := l.entries[key]; ok && now.Before(e.lockedUntil) {
			return true
		}
	}
	return false
}

// blockedOnce 同 blocked，另报告这次被拒要不要落审计：每轮锁定只报告一次 true（命中的锁定里有
// 还没落过审计的），之后同一轮锁定里的尝试都是 false。锁定期内的请求不做口令校验、几乎没有成本，
// 逐条落库等于让人随意刷登录日志表；每轮锁定一条则不超过触发锁定的失败次数。
func (l *loginLimiter) blockedOnce(username, ip string) (blocked, record bool) {
	pairKey, userKey, ipKey := loginLimiterKeys(username, ip)
	now := l.now()
	l.mu.Lock()
	defer l.mu.Unlock()
	for _, key := range []string{pairKey, userKey, ipKey} {
		if e, ok := l.entries[key]; ok && now.Before(e.lockedUntil) {
			blocked = true
			if !e.lockLogged {
				e.lockLogged, record = true, true
			}
		}
	}
	return blocked, record
}

// fail 记一次失败；达到阈值即锁定并清零计数（锁定结束后重新累计）。
func (l *loginLimiter) fail(username, ip string) {
	pairKey, userKey, ipKey := loginLimiterKeys(username, ip)
	now := l.now()
	l.mu.Lock()
	defer l.mu.Unlock()
	l.bump(pairKey, loginMaxFailuresPerUser, now)
	l.bump(userKey, loginMaxFailuresPerUserGlobal, now)
	if ipKey != "" {
		l.bump(ipKey, loginMaxFailuresPerIP, now)
	}
}

// succeed 登录成功后清零该（用户名, IP）对的失败计数。IP 计数不清（同一来源对其它
// 账号的失败仍应累计）；用户名全局计数也不清（分布式爆破期间正主登录不应替攻击者
// 重置额度），靠窗口自然过期。
func (l *loginLimiter) succeed(username, ip string) {
	pairKey, _, _ := loginLimiterKeys(username, ip)
	l.mu.Lock()
	defer l.mu.Unlock()
	delete(l.entries, pairKey)
}

func (l *loginLimiter) bump(key string, limit int, now time.Time) {
	e, ok := l.entries[key]
	if !ok {
		if len(l.entries) >= loginLimiterMaxEntries {
			l.evict(now)
		}
		e = &loginAttempt{}
		l.entries[key] = e
	} else if now.Sub(e.lastFailure) > loginFailureWindow {
		e.failures = 0
	}
	e.failures++
	e.lastFailure = now
	if e.failures >= limit {
		e.failures = 0
		e.lockedUntil = now.Add(loginLockout)
		e.lockLogged = false
	}
}

// evict 容量触顶时清理已过期条目；仍无空位则任意淘汰一条（保持有界优先
// 于计数精确）。
func (l *loginLimiter) evict(now time.Time) {
	for key, e := range l.entries {
		if now.Sub(e.lastFailure) > loginFailureWindow && !now.Before(e.lockedUntil) {
			delete(l.entries, key)
		}
	}
	if len(l.entries) < loginLimiterMaxEntries {
		return
	}
	for key := range l.entries {
		delete(l.entries, key)
		return
	}
}
