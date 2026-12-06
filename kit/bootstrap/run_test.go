package bootstrap

import (
	"context"
	"log/slog"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	"github.com/lanyulei/reborn/backend/kit/kitconf"

	"github.com/go-kratos/kratos/v3/transport"
	"google.golang.org/protobuf/types/known/structpb"
)

type recordingServer struct {
	started chan struct{}
	stopped chan struct{}
}

func (s *recordingServer) Start(context.Context) error {
	close(s.started)
	return nil
}

func (s *recordingServer) Stop(context.Context) error {
	close(s.stopped)
	return nil
}

// probeConf 测试用的配置类型：Run 要求它实现 kitconf.SharedKeySource。
type probeConf struct{ structpb.Struct }

func (c *probeConf) SharedKeys() []kitconf.SharedKey { return nil }

// Run 走完整个流程：加载配置（服务目录 + 环境变量）→ plan 拿到配置 → Servers 装配 → App 运行 → 收到信号停机
// → cleanup。
func TestRun(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "config.yaml"), []byte("server:\n  http:\n    addr: 127.0.0.1:1\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("REBORN_DATA_DATABASE_SOURCE", "")
	t.Setenv("REBORN_NOTIFY_MASTER_KEY", "")
	os.Args = []string{"test", "-conf", dir}
	srv := &recordingServer{started: make(chan struct{}), stopped: make(chan struct{})}
	cleaned := make(chan struct{})
	done := make(chan struct{})
	go func() {
		defer close(done)
		Run(Options{Name: "probe", Version: "v0", StopTimeout: time.Second}, func(bc *probeConf) (Plan, error) {
			addr := bc.GetFields()["server"].GetStructValue().GetFields()["http"].GetStructValue().GetFields()["addr"]
			if addr.GetStringValue() != "127.0.0.1:1" {
				t.Errorf("plan must see the loaded config, got %q", addr.GetStringValue())
			}
			return Plan{Servers: func(logger *slog.Logger) ([]transport.Server, func(), error) {
				if logger == nil {
					t.Error("Servers must receive the logger")
				}
				return []transport.Server{srv}, func() { close(cleaned) }, nil
			}}, nil
		})
	}()
	select {
	case <-srv.started:
	case <-time.After(5 * time.Second):
		t.Fatal("server was not started")
	}
	// kratos 在 Start 返回之后才 signal.Notify：信号赶在它之前到达会直接杀掉测试进程。本进程先自己接管 SIGTERM
	//（有接收者的信号不再是致命的），然后反复发信号直到服务停下来。
	own := make(chan os.Signal, 8)
	signal.Notify(own, syscall.SIGTERM)
	defer signal.Stop(own)
	deadline := time.After(5 * time.Second)
	for stopped := false; !stopped; {
		if err := syscall.Kill(os.Getpid(), syscall.SIGTERM); err != nil {
			t.Fatal(err)
		}
		select {
		case <-srv.stopped:
			stopped = true
		case <-deadline:
			t.Fatal("Run did not react to SIGTERM")
		case <-time.After(20 * time.Millisecond):
		}
	}
	for _, ch := range []chan struct{}{srv.stopped, done, cleaned} {
		select {
		case <-ch:
		case <-time.After(5 * time.Second):
			t.Fatal("Run did not shut down after SIGTERM")
		}
	}
}

// 停机总时限：Plan 按配置算出的优先（执行节点的 drain_timeout + cancel_grace 不能被 30s 缺省砍掉），其次 Options，
// 都没给用缺省。
func TestStopTimeoutPrecedence(t *testing.T) {
	t.Parallel()
	if got := stopTimeout(Options{}, Plan{}); got != DefaultStopTimeout {
		t.Fatalf("default = %v, want %v", got, DefaultStopTimeout)
	}
	if got := stopTimeout(Options{StopTimeout: time.Minute}, Plan{}); got != time.Minute {
		t.Fatalf("options = %v, want 1m", got)
	}
	if got := stopTimeout(Options{StopTimeout: time.Minute}, Plan{StopTimeout: 11 * time.Minute}); got != 11*time.Minute {
		t.Fatalf("plan must win over options: %v", got)
	}
}
