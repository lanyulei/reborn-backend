package data

import (
	"context"
	"testing"
	"time"

	"github.com/lanyulei/reborn/backend/core/internal/conf"

	"google.golang.org/protobuf/types/known/durationpb"
)

func TestNewAuditRetention(t *testing.T) {
	t.Parallel()
	day := 24 * time.Hour
	// 整段不配置：与这一项出现之前的行为一致。
	for _, c := range []*conf.Data{nil, {}, {AuditRetention: &conf.Data_AuditRetention{}}} {
		got, err := NewAuditRetention(c)
		if err != nil || got.OperationLog != 180*day || got.LoginLog != 180*day || got.ConfigChange != 365*day {
			t.Fatalf("defaults = %+v err = %v", got, err)
		}
	}
	// 显式取值：0 = 永久保留；只配一项时其余取缺省。
	got, err := NewAuditRetention(&conf.Data{AuditRetention: &conf.Data_AuditRetention{
		OperationLog: durationpb.New(0), ConfigChange: durationpb.New(0),
	}})
	if err != nil || got.OperationLog != 0 || got.LoginLog != 180*day || got.ConfigChange != 0 {
		t.Fatalf("explicit = %+v err = %v", got, err)
	}
	// 小于一天的非 0 值、负值：配置错误（写错单位不能把审计清空）。
	for name, r := range map[string]*conf.Data_AuditRetention{
		"operation_log too small": {OperationLog: durationpb.New(180 * time.Second)},
		"login_log negative":      {LoginLog: durationpb.New(-time.Hour)},
		"config_change too small": {ConfigChange: durationpb.New(time.Hour)},
	} {
		if _, err := NewAuditRetention(&conf.Data{AuditRetention: r}); err == nil {
			t.Errorf("%s: must be rejected", name)
		}
	}
	// 恰好一天：允许。
	if _, err := NewAuditRetention(&conf.Data{AuditRetention: &conf.Data_AuditRetention{LoginLog: durationpb.New(day)}}); err != nil {
		t.Fatalf("one day must be accepted: %v", err)
	}
}

// 保留期为 0（缺省）时不碰数据库：连接池是 nil 也不会被用到。
func TestPurgeConfigChanges_DisabledTouchesNothing(t *testing.T) {
	t.Parallel()
	for _, retention := range []time.Duration{0, -time.Hour} {
		if err := purgeConfigChanges(context.Background(), nil, retention, time.Now()); err != nil {
			t.Fatalf("retention %s: %v", retention, err)
		}
	}
}
