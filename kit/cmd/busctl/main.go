// busctl 事件总线的运维工具：看死信、重放死信、看消费者积压。
//
//	busctl -url nats://127.0.0.1:4222 [-user u -password p | -token t] dlq [-consumer name] [-limit 50]
//	busctl ... replay -consumer name [-limit 50]
//	busctl ... pending -consumer name
//
// 凭据只从参数 / 环境变量（BUS_URL / BUS_USER / BUS_PASSWORD / BUS_TOKEN）来；重放只重发到原主题，不删除死信。
package main

import (
	"context"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"os"
	"time"

	"github.com/lanyulei/reborn/backend/kit/eventbus/natsbus"
)

func main() {
	if err := run(os.Args[1:], os.Stdout); err != nil {
		fmt.Fprintln(os.Stderr, "busctl:", err)
		os.Exit(1)
	}
}

func run(args []string, out io.Writer) error {
	fs := flag.NewFlagSet("busctl", flag.ContinueOnError)
	fs.SetOutput(out)
	url := fs.String("url", os.Getenv("BUS_URL"), "NATS 地址")
	user := fs.String("user", os.Getenv("BUS_USER"), "NATS 用户")
	password := fs.String("password", os.Getenv("BUS_PASSWORD"), "NATS 口令")
	token := fs.String("token", os.Getenv("BUS_TOKEN"), "NATS 令牌")
	if err := fs.Parse(args); err != nil {
		return err
	}
	rest := fs.Args()
	if len(rest) == 0 {
		return fmt.Errorf("usage: busctl [conn flags] dlq|replay|pending [flags]")
	}
	sub := flag.NewFlagSet(rest[0], flag.ContinueOnError)
	sub.SetOutput(out)
	consumer := sub.String("consumer", "", "消费者名（dlq 可省略 = 全部）")
	limit := sub.Int("limit", 50, "至多处理多少条")
	if err := sub.Parse(rest[1:]); err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	bus, cleanup, err := natsbus.Connect(ctx, natsbus.Options{URL: *url, Name: "busctl", User: *user, Password: *password, Token: *token}, slog.New(slog.DiscardHandler))
	if err != nil {
		return err
	}
	defer cleanup()
	switch rest[0] {
	case "dlq":
		letters, err := bus.DeadLetters(ctx, *consumer, *limit)
		if err != nil {
			return err
		}
		for _, d := range letters {
			id, topic := "?", "?"
			if d.Event != nil {
				id, topic = d.Event.ID, d.Event.Topic
			}
			_, _ = fmt.Fprintf(out, "%s\t%s\t%s\tdeliveries=%s\t%s\n", d.Consumer, topic, id, d.Deliveries, d.Reason)
		}
		_, _ = fmt.Fprintf(out, "%d dead letter(s)\n", len(letters))
		return nil
	case "replay":
		if *consumer == "" {
			return fmt.Errorf("replay needs -consumer")
		}
		letters, err := bus.DeadLetters(ctx, *consumer, *limit)
		if err != nil {
			return err
		}
		replayed := 0
		for _, d := range letters {
			if err := bus.Replay(ctx, d); err != nil {
				return fmt.Errorf("after %d replayed: %w", replayed, err)
			}
			replayed++
		}
		_, _ = fmt.Fprintf(out, "%d event(s) replayed to their origin subjects\n", replayed)
		return nil
	case "pending":
		if *consumer == "" {
			return fmt.Errorf("pending needs -consumer")
		}
		n, err := bus.ConsumerPending(ctx, *consumer)
		if err != nil {
			return err
		}
		_, _ = fmt.Fprintf(out, "%s: %d pending\n", *consumer, n)
		return nil
	default:
		return fmt.Errorf("unknown subcommand %q (dlq|replay|pending)", rest[0])
	}
}
