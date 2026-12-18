package biz

import (
	"context"
	"errors"
	"slices"
	"testing"

	"github.com/lanyulei/reborn/backend/kit/txrun"
)

// fakeAccountStore 只实现编辑云账号用到的两个方法；before 是库里的账号。
type fakeAccountStore struct {
	AccountRepo
	before  *Account
	updated int
}

func (f *fakeAccountStore) Get(context.Context, string) (*Account, error) {
	a := *f.before
	return &a, nil
}

func (f *fakeAccountStore) Update(_ context.Context, _ txrun.Tx, a *Account, _ AccountSecrets, _ int32, _ string) error {
	f.updated++
	f.before.CmdbSourceID = a.CmdbSourceID
	return nil
}

// 账号关联上云采集源之后，提交后旁路往原来的兜底采集源写一份空的权威全量快照；别的编辑不写；写失败不影响保存。
func TestAccountUpdateRetiresFallbackInventory(t *testing.T) {
	const cloud = "0195e5a0-0000-7000-8000-000000000001"
	ctx := context.Background()
	run := func(before Account, cmdbSource string, exists bool, pushErr error) (*fakeManaged, *fakeAccountStore, error) {
		t.Helper()
		before.ID, before.Name, before.Provider = "a1", "acct", "alicloud"
		store, m := &fakeAccountStore{before: &before}, &fakeManaged{pushErr: pushErr}
		uc := NewAccountUsecase(&Kernel{Deps: Deps{
			Accounts: store, Txs: fakeTxs{}, Managed: m, Inventory: fakeInventory{exists: exists}, Log: quietLog(),
		}})
		_, err := uc.Update(ctx, "u1", "a1", AccountInput{Name: "acct", Provider: "alicloud", CmdbSourceID: cmdbSource}, 1)
		return m, store, err
	}

	t.Run("linking a cloud source pushes an empty authoritative snapshot to the fallback source", func(t *testing.T) {
		m, store, err := run(Account{ManagedSourceID: "src-0"}, cloud, true, nil)
		if err != nil || store.updated != 1 {
			t.Fatalf("Update() error = %v, updated = %d", err, store.updated)
		}
		if !slices.Equal(m.pushes, []int{0}) || !m.full[0] || m.sources[0] != "src-0" || !slices.Equal(m.authoritative[0], inventoryModelList()) {
			t.Fatalf("pushes = %v, full = %v, sources = %v, authoritative = %v", m.pushes, m.full, m.sources, m.authoritative)
		}
		if m.ensured != 0 {
			t.Fatal("no source may be created for this")
		}
	})

	t.Run("a push failure does not fail the save", func(t *testing.T) {
		m, store, err := run(Account{ManagedSourceID: "src-0"}, cloud, true, errors.New("boom"))
		if err != nil || store.updated != 1 || len(m.pushes) != 1 {
			t.Fatalf("Update() error = %v, updated = %d, pushes = %v", err, store.updated, m.pushes)
		}
	})

	for name, c := range map[string]struct {
		before     Account
		cmdbSource string
		exists     bool
	}{
		"no fallback source yet":           {Account{}, cloud, true},
		"already linked, another edit":     {Account{ManagedSourceID: "src-0", CmdbSourceID: cloud}, cloud, true},
		"still not linked":                 {Account{ManagedSourceID: "src-0"}, "", true},
		"unlinking":                        {Account{ManagedSourceID: "src-0", CmdbSourceID: cloud}, "", true},
		"fallback source no longer exists": {Account{ManagedSourceID: "src-0"}, cloud, false},
	} {
		t.Run(name, func(t *testing.T) {
			// 采集源不存在时关联本身就会被拒绝（checkCmdbSource）：那也不该有任何写入。
			m, _, err := run(c.before, c.cmdbSource, c.exists, nil)
			if len(m.pushes) != 0 || m.ensured != 0 {
				t.Fatalf("pushes = %v, ensured = %d (err = %v), want nothing written", m.pushes, m.ensured, err)
			}
		})
	}
}
