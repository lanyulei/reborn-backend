package runner

import (
	"context"
	"crypto/rand"
	"crypto/subtle"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"sync"
	"time"

	pc "github.com/lanyulei/reborn/backend/kit/provisioncontract"
)

// 执行器的 HTTP 状态后端用的自定义方法。
const (
	methodLock   = "LOCK"
	methodUnlock = "UNLOCK"
)

// proxyOptions 状态转发口的构造参数。
type proxyOptions struct {
	eng *client
	id  lease
	// secret 地址路径开头的随机数（newProxySecret）。由会话生成：它同时是掩码目标——执行器报错时会回显地址。
	secret string
	// writable 这次运行是否允许写状态。
	writable bool
	// listen 监听的本机地址（端口随机）；advertise 执行器访问转发口用的主机。
	listen, advertise string
	// attempts / wait 写入转发给引擎的尝试次数与间隔（执行器自己另有重试）。
	attempts int
	wait     time.Duration
	// onLost 引擎答复租约或围栏失效（409）时调用。
	onLost func()
	log    *slog.Logger
}

// stateProxy 一次运行的本机状态转发口：执行器的状态后端指向它，它带着接入令牌、领取令牌与围栏令牌把请求
// 转给引擎。执行器的配置里因此只有一个本机地址。地址的路径以 128 位随机数开头，同机的其它进程用不了它。
//
// 三条规矩：
//   - 读不到绝不当作空：只有引擎明确答复「从未写过状态」（204）才告诉执行器没有状态（404）；
//     其余任何失败一律 500——执行器把 404 理解为全新的栈，会计划把全部资源再建一遍。
//   - 不允许写状态的运行类型（计划、核对），写入在本机直接拒绝。
//   - 写不进引擎的状态记下来（只留最新一份），运行结束后作为未采纳状态上传。
type stateProxy struct {
	proxyOptions

	path string // "/<随机数>/state"
	url  string
	srv  *http.Server
	done chan struct{} // Serve 返回后关闭
	// ctx 转发请求用的上下文：与会话同寿，不随「向执行器发中断」取消——执行器收到中断后还要写状态。
	ctx context.Context

	// mu 保护 unsaved：最近一次没能写进引擎的状态；之后有一次写入成功即清空（那一份更新）。
	mu      sync.Mutex
	unsaved []byte
}

// proxySecretBytes 地址路径里随机数的字节数（128 位）。
const proxySecretBytes = 16

// newProxySecret 生成转发口地址路径里的随机数（十六进制）。
func newProxySecret() (string, error) {
	b := make([]byte, proxySecretBytes)
	if _, err := rand.Read(b); err != nil {
		return "", fmt.Errorf("state proxy: %w", err)
	}
	return hex.EncodeToString(b), nil
}

// newStateProxy 起一个转发口。ctx 与会话同寿。
func newStateProxy(ctx context.Context, o proxyOptions) (*stateProxy, error) {
	if len(o.secret) != 2*proxySecretBytes {
		return nil, errors.New("state proxy: secret is missing")
	}
	var lc net.ListenConfig
	ln, err := lc.Listen(ctx, "tcp", net.JoinHostPort(o.listen, "0"))
	if err != nil {
		return nil, fmt.Errorf("state proxy: listen: %w", err)
	}
	_, port, err := net.SplitHostPort(ln.Addr().String())
	if err != nil {
		_ = ln.Close()
		return nil, fmt.Errorf("state proxy: %w", err)
	}
	o.attempts = max(o.attempts, 1)
	p := &stateProxy{
		proxyOptions: o,
		path:         "/" + o.secret + "/state",
		done:         make(chan struct{}), ctx: ctx,
	}
	p.url = "http://" + net.JoinHostPort(o.advertise, port) + p.path
	p.srv = &http.Server{
		Handler:           p,
		ReadHeaderTimeout: 10 * time.Second,
		// 不设读写总时限：一次状态写入要等引擎落库，时限由转发请求自己的超时决定。
	}
	// 服务 goroutine：close 关闭监听后结束。
	go func() {
		defer close(p.done)
		_ = p.srv.Serve(ln)
	}()
	return p, nil
}

// address 执行器的状态后端地址（读、写、加锁、解锁都是它）。
func (p *stateProxy) address() string { return p.url }

// close 关闭转发口并等服务 goroutine 结束。在途请求被直接断开。
func (p *stateProxy) close() {
	_ = p.srv.Close()
	<-p.done
}

// unsavedState 最近一次没能写进引擎的状态；没有则为 nil。返回值是内部缓冲，调用方只读。
func (p *stateProxy) unsavedState() []byte {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.unsaved
}

func (p *stateProxy) setUnsaved(body []byte) {
	p.mu.Lock()
	p.unsaved = body
	p.mu.Unlock()
}

// ServeHTTP implements http.Handler。
func (p *stateProxy) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	// 路径不对一律 403，不用 404：404 在这个协议里的意思是「没有状态」。
	if subtle.ConstantTimeCompare([]byte(r.URL.Path), []byte(p.path)) != 1 {
		http.Error(w, "forbidden", http.StatusForbidden)
		return
	}
	switch r.Method {
	case http.MethodGet:
		p.read(w)
	case http.MethodPost:
		p.write(w, r)
	case methodLock, methodUnlock:
		// 互斥靠引擎的栈锁与围栏令牌，不靠执行器的锁：本机直接答应。
		_, _ = io.Copy(io.Discard, io.LimitReader(r.Body, 64<<10))
		w.WriteHeader(http.StatusOK)
	default:
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
	}
}

// read 读状态。
func (p *stateProxy) read(w http.ResponseWriter) {
	body, empty, err := p.eng.getState(p.ctx, p.id)
	switch {
	case err == nil && empty:
		// 唯一允许告诉执行器「没有状态」的情形。
		http.Error(w, "no state", http.StatusNotFound)
	case err == nil:
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(body)
	default:
		if errors.Is(err, errLeaseLost) {
			p.onLost()
		}
		p.log.Error("state read failed", "error", err)
		http.Error(w, "state read failed", http.StatusInternalServerError)
	}
}

// write 写状态。
func (p *stateProxy) write(w http.ResponseWriter, r *http.Request) {
	if !p.writable {
		p.log.Error("executor tried to write state in a read-only run")
		http.Error(w, "this run must not write state", http.StatusForbidden)
		return
	}
	body, err := io.ReadAll(io.LimitReader(r.Body, pc.MaxStateBytes+1))
	if err != nil {
		http.Error(w, "read body failed", http.StatusInternalServerError)
		return
	}
	if len(body) > pc.MaxStateBytes {
		// 超限的状态不留在内存里：执行器写不进去会把最终状态留在工作目录，运行结束后从那里取。
		p.log.Error("state exceeds the size limit", "limit", pc.MaxStateBytes)
		http.Error(w, "state too large", http.StatusInternalServerError)
		return
	}
	if err := p.forward(body); err != nil {
		p.setUnsaved(body)
		if errors.Is(err, errLeaseLost) {
			p.onLost()
		}
		p.log.Error("state write failed, kept as unsaved state", "error", err, "bytes", len(body))
		http.Error(w, "state write failed", http.StatusInternalServerError)
		return
	}
	p.setUnsaved(nil)
	w.WriteHeader(http.StatusOK)
}

// forward 把状态写给引擎：租约失效（409）、内容被拒（422）等不会因重试好转的错误立即返回，其余至多试 attempts 次。
func (p *stateProxy) forward(body []byte) error {
	var err error
	for i := range p.attempts {
		if i > 0 {
			select {
			case <-p.ctx.Done():
				return err
			case <-time.After(p.wait):
			}
		}
		if err = p.eng.putState(p.ctx, p.id, body); err == nil || errors.Is(err, errLeaseLost) || permanent(err) {
			return err
		}
	}
	return err
}
