package biz

import (
	"context"
	"testing"
)

type fakeEnvRepo struct {
	envs map[string]*Env
}

func (f fakeEnvRepo) List(context.Context) ([]*Env, error) {
	out := make([]*Env, 0, len(f.envs))
	for _, e := range f.envs {
		out = append(out, e)
	}
	return out, nil
}

func (f fakeEnvRepo) Get(_ context.Context, code string) (*Env, error) {
	e, ok := f.envs[code]
	if !ok {
		return nil, ErrEnvNotFound
	}
	return e, nil
}
func (f fakeEnvRepo) Create(context.Context, *Env) error              { return nil }
func (f fakeEnvRepo) Update(context.Context, string, EnvUpdate) error { return nil }
func (f fakeEnvRepo) Delete(context.Context, string) error            { return nil }

func TestEnvUsecase_CheckEnv(t *testing.T) {
	repo := fakeEnvRepo{envs: map[string]*Env{
		"prod": {Code: "prod", Enabled: true},
		"old":  {Code: "old", Enabled: false},
	}}
	ctx := context.Background()

	loose := NewEnvUsecase(repo, nil, nil, EnvPolicy{})
	for _, env := range []string{"", "prod", "old", "unknown"} {
		if err := loose.CheckEnv(ctx, env); err != nil {
			t.Fatalf("loose mode must accept %q: %v", env, err)
		}
	}

	strict := NewEnvUsecase(repo, nil, nil, EnvPolicy{Strict: true})
	if err := strict.CheckEnv(ctx, ""); err != nil {
		t.Fatalf("empty env must pass in strict mode: %v", err)
	}
	if err := strict.CheckEnv(ctx, "prod"); err != nil {
		t.Fatalf("enabled env must pass: %v", err)
	}
	for _, env := range []string{"old", "unknown"} {
		if err := strict.CheckEnv(ctx, env); !ErrEnvUnknown.Is(err) {
			t.Fatalf("strict mode must reject %q with ErrEnvUnknown, got %v", env, err)
		}
	}

	// 删除：有使用计数的环境拒绝。
	used := fakeEnvRepo{envs: map[string]*Env{"prod": {Code: "prod", Enabled: true, CICount: 2}}}
	if err := NewEnvUsecase(used, nil, nil, EnvPolicy{}).Delete(ctx, "prod"); !ErrEnvInUse.Is(err) {
		t.Fatalf("delete of used env must fail with ErrEnvInUse, got %v", err)
	}
}
