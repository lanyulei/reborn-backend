package server

import (
	"testing"

	"github.com/lanyulei/reborn/backend/core/internal/pkg/opcode"
	service "github.com/lanyulei/reborn/backend/core/internal/service/system"
)

// TestAuthExemptWithinAuthzExempt 守护：免认证（anonymous）的方法必须同时免授权，且两个非 proto 入口都免认证。
// 两份口径现在同源于 opcode（proto 方法选项），这里只锁住不变式，防止有人在 server 层另开白名单。
func TestAuthExemptWithinAuthzExempt(t *testing.T) {
	for _, e := range opcode.All() {
		if authExempt(e.Name) && !service.IsAuthzExempt(e.Name) {
			t.Errorf("operation %q 免认证但未免授权", e.Name)
		}
	}
	for _, op := range []string{service.OperationK8sExecConnect, service.OperationJobOpenFire, service.OperationCicdWebhook, service.OperationCicdOpenRun, service.OperationCicdBadge, service.OperationCicdDebugConnect, "/system.v1.AuthService/Login"} {
		if !authExempt(op) {
			t.Errorf("operation %q must be anonymous", op)
		}
	}
	if authExempt("/system.v1.UserService/ListUsers") || authExempt("/system.v1.AuthService/Logout") {
		t.Error("protected / self-service operations must require authentication")
	}
}
