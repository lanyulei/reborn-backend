package biz

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"strconv"
	"strings"

	"github.com/lanyulei/reborn/backend/kit/provisioncontract"
)

// 恢复失败的原因（落库到 provision_state_restore.fail_reason，页面直接展示）。
const (
	restoreFailMissing    = "要恢复到的状态版本已经不存在"
	restoreFailChanged    = "要恢复到的状态版本与申请时不是同一份内容"
	restoreFailNotOlder   = "要恢复到的状态版本不早于栈当前的状态版本"
	restoreFailUnreadable = adoptFailUnreadable
	restoreFailUnparsable = adoptFailUnparsable
	restoreFailLineage    = adoptFailLineage
	restoreFailCurrent    = adoptFailCurrentMissing
	restoreFailTooLarge   = "改写序号后的状态文件超过大小上限"
)

// Restoration 一份已批准的状态版本恢复申请与其栈的现状（栈行与申请行都已被行锁锁住，栈此刻没有锁也没有在途运行）。
type Restoration struct {
	ID      string
	StackID string
	// Serial 要恢复到的状态版本的平台序号；SHA256 申请时那个版本的摘要。
	Serial int64
	SHA256 string
	// Source 那个状态版本的内容；已不存在为 nil。
	Source *Blob
	// StateSerial / Lineage 栈的当前状态序号与谱系；Current 当前状态版本的元数据（读不到为 nil）。
	StateSerial int64
	Lineage     string
	Current     *VersionMeta
}

// RestoreDecision 恢复判定的结论：Version 非 nil = 写入为新的状态版本并标为已恢复；否则按 Fail 标为恢复失败，
// Fail 也为空 = 内容与当前版本相同，只标为已恢复。
type RestoreDecision struct {
	Version *NewVersion
	Fail    string
}

// RestoreRepo 状态版本恢复申请的领取与落库。
type RestoreRepo interface {
	// RestoreNext 在一个事务里取一份已批准、且所属栈此刻没有锁也没有在途运行的恢复申请：先锁栈行、再锁申请行
	// （与 core 的审批、取消同一加锁顺序）并复核仍是已批准 → decide → 写入新的状态版本并落定申请。
	// 多实例并发安全：两个实例选到同一份时在栈行锁上排队，后到的看到申请已落定，按「本轮没处理」返回。
	// found 为假 = 没有可处理的；选中之后出错时 id 原样带回，供调用方本轮跳过。
	RestoreNext(ctx context.Context, skip []string, decide func(r Restoration) (RestoreDecision, error)) (id string, found bool, err error)
}

// RestoreUsecase 把人已批准的状态版本恢复申请写成新的状态版本。
type RestoreUsecase struct {
	restores RestoreRepo
	cipher   Cipher
	obs      Observer
	log      *slog.Logger
}

// NewRestoreUsecase new a RestoreUsecase.
func NewRestoreUsecase(restores RestoreRepo, cipher Cipher, obs Observer, logger *slog.Logger) *RestoreUsecase {
	return &RestoreUsecase{restores: restores, cipher: cipher, obs: obs, log: logger}
}

// RestoreApproved 处理已批准的恢复申请，返回处理的份数。每份一个事务（RestoreRepo.RestoreNext）；栈此刻有锁或
// 有在途运行的留待下轮。与采纳未采纳状态同一口径：一份必然落不了库的申请只在本轮跳过，不堵住别的栈。
// 状态版本只增不改：恢复是把旧版本的内容写成序号最大的新版本，中间的版本都还在。
func (uc *RestoreUsecase) RestoreApproved(ctx context.Context) (int, error) {
	var skip []string
	n, failures := 0, 0
	for range adoptBatch {
		var decided *RestoreDecision
		id, found, err := uc.restores.RestoreNext(ctx, skip, func(r Restoration) (RestoreDecision, error) {
			d, err := uc.decideRestore(r)
			if err == nil {
				decided = &d
			}
			return d, err
		})
		if err != nil {
			if failures++; id == "" || failures >= adoptMaxFailures {
				return n, fmt.Errorf("restore state version: %w", err)
			}
			uc.log.ErrorContext(ctx, "restoring a state version failed, skipping it this round", "restore_id", id, "error", err)
			skip = append(skip, id)
			continue
		}
		if !found {
			break
		}
		skip = append(skip, id)
		if decided == nil {
			continue
		}
		n++
		if decided.Fail != "" {
			uc.obs.AddRuns(ctx, EventRestoreFailed, 1)
			uc.log.WarnContext(ctx, "state version restore failed", "restore_id", id, "reason", decided.Fail)
			continue
		}
		uc.obs.AddRuns(ctx, EventRestoreDone, 1)
		uc.log.WarnContext(ctx, "state version restored", "restore_id", id, "new_version", decided.Version != nil)
	}
	return n, nil
}

// decideRestore 恢复判定（纯计算）：源版本还在、与申请时是同一份、解得开、能解析、谱系与栈一致、确实比当前
// 版本旧。文件内执行器自己的序号改写为「当前版本的序号 + 1」：序号只增这条不变式对恢复出来的版本同样成立，
// 恢复之前生成的计划文件也不会因为序号回到过去而重新对得上。
func (uc *RestoreUsecase) decideRestore(r Restoration) (RestoreDecision, error) {
	switch {
	case r.Source == nil:
		return RestoreDecision{Fail: restoreFailMissing}, nil
	case strings.TrimSpace(r.Source.SHA256) != strings.TrimSpace(r.SHA256):
		return RestoreDecision{Fail: restoreFailChanged}, nil
	case r.StateSerial == 0 || r.Serial >= r.StateSerial:
		return RestoreDecision{Fail: restoreFailNotOlder}, nil
	case r.Current == nil:
		return RestoreDecision{Fail: restoreFailCurrent}, nil
	}
	raw, err := openBlob(uc.cipher, r.Source.Content, r.Source.SHA256, provisioncontract.MaxStateBytes)
	if err != nil {
		return RestoreDecision{Fail: restoreFailUnreadable}, nil
	}
	st, sum, err := parseState(raw)
	switch {
	case err != nil:
		return RestoreDecision{Fail: restoreFailUnparsable}, nil
	case r.Lineage != "" && st.Lineage != r.Lineage:
		return RestoreDecision{Fail: restoreFailLineage}, nil
	case strings.TrimSpace(r.Current.SHA256) == sum:
		return RestoreDecision{}, nil // 内容与当前版本相同：没有可恢复的
	}
	if st.Serial <= r.Current.ExecutorSerial {
		if raw, err = withStateSerial(raw, r.Current.ExecutorSerial+1); err != nil {
			return RestoreDecision{Fail: restoreFailUnparsable}, nil
		}
		if st, sum, err = parseState(raw); err != nil {
			return RestoreDecision{Fail: restoreFailTooLarge}, nil
		}
	}
	v, err := newVersion(uc.cipher, st, raw, sum)
	if err != nil {
		return RestoreDecision{}, err
	}
	v.Origin = VersionOriginRestore
	return RestoreDecision{Version: v}, nil
}

// withStateSerial 把状态文件顶层的 serial 改成给定值，其余内容逐字节保留（各键的取值不重新编码）。
func withStateSerial(raw []byte, serial int64) ([]byte, error) {
	var doc map[string]json.RawMessage
	if err := json.Unmarshal(raw, &doc); err != nil {
		return nil, err
	}
	doc["serial"] = json.RawMessage(strconv.FormatInt(serial, 10))
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(doc); err != nil {
		return nil, err
	}
	return bytes.TrimRight(buf.Bytes(), "\n"), nil
}
