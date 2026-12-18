package biz

import (
	"context"
	"testing"

	pc "github.com/lanyulei/reborn/backend/kit/provisioncontract"
)

// fVerifier 记下被问到的云账号，返回预设的应答。
type fVerifier struct {
	asked []string
	err   error
}

func (f *fVerifier) VerifyAccount(_ context.Context, accountID string) (*pc.AccountVerifyResponse, error) {
	f.asked = append(f.asked, accountID)
	if f.err != nil {
		return nil, f.err
	}
	return &pc.AccountVerifyResponse{
		Read:  pc.CredentialCheck{Status: pc.VerifyOK, AccountID: "1234567890123456"},
		Write: pc.CredentialCheck{Status: pc.VerifyFailed, Message: "HTTP 404 InvalidAccessKeyId.NotFound"},
	}, nil
}

// 连通性检查：账号存在、引擎可用时原样带回每组凭据的结论；账号不存在不去问引擎；引擎没配置或报错按引擎不可用返回。
func TestVerifyAccount(t *testing.T) {
	ctx := context.Background()
	t.Run("returns the engine's verdict per credential", func(t *testing.T) {
		w, k, _ := planeWorld(t)
		w.accounts["acct"] = &Account{ID: "acct", Name: "acct", Provider: "alicloud"}
		v := &fVerifier{}
		k.Verifier = v
		res, err := NewPlaneUsecase(k, nil).VerifyAccount(ctx, "root", "acct")
		if err != nil || res.Read.Status != pc.VerifyOK || res.Write.Status != pc.VerifyFailed {
			t.Fatalf("res=%+v err=%v", res, err)
		}
		if len(v.asked) != 1 || v.asked[0] != "acct" {
			t.Fatalf("asked = %v", v.asked)
		}
	})
	t.Run("unknown account is not sent to the engine", func(t *testing.T) {
		_, k, _ := planeWorld(t)
		v := &fVerifier{}
		k.Verifier = v
		if _, err := NewPlaneUsecase(k, nil).VerifyAccount(ctx, "root", "missing"); !kerrIs(err, ErrNotFound) {
			t.Fatalf("got %v", err)
		}
		if len(v.asked) != 0 {
			t.Fatalf("the engine must not be called: %v", v.asked)
		}
	})
	t.Run("engine not configured", func(t *testing.T) {
		w := newWorld(t)
		w.accounts["acct"] = &Account{ID: "acct", Name: "acct", Provider: "alicloud"}
		k := w.kernel()
		k.Verifier = &fVerifier{}
		if _, err := NewPlaneUsecase(k, nil).VerifyAccount(ctx, "root", "acct"); !kerrIs(err, ErrPlaneUnavailable) {
			t.Fatalf("no plane: %v", err)
		}
		w, k, _ = planeWorld(t)
		w.accounts["acct"] = &Account{ID: "acct", Name: "acct", Provider: "alicloud"}
		if _, err := NewPlaneUsecase(k, nil).VerifyAccount(ctx, "root", "acct"); !kerrIs(err, ErrPlaneUnavailable) {
			t.Fatalf("no verifier: %v", err)
		}
	})
	t.Run("engine failure is passed through", func(t *testing.T) {
		w, k, _ := planeWorld(t)
		w.accounts["acct"] = &Account{ID: "acct", Name: "acct", Provider: "alicloud"}
		k.Verifier = &fVerifier{err: ErrPlaneUnavailable}
		if _, err := NewPlaneUsecase(k, nil).VerifyAccount(ctx, "root", "acct"); !kerrIs(err, ErrPlaneUnavailable) {
			t.Fatalf("got %v", err)
		}
	})
}
