package biz

import (
	"slices"
	"strings"
	"time"

	"github.com/lanyulei/reborn/backend/kit/cmdbcontract"
)

// 到期与闲置条目的类型（与 api/cost/v1、表 cost_finding.kind 一致，发布后不改）。
const (
	FindingExpiring       int32 = 1
	FindingUnattachedDisk int32 = 2
	FindingUnboundEIP     int32 = 3
	FindingStoppedHost    int32 = 4
	// FindingLowUtilHost 低利用率的云主机：运行中、但监控里近几天 CPU 平均使用率低于阈值（见 advisor_util.go）。
	FindingLowUtilHost int32 = 5
)

// 条目状态。
const (
	FindingOpen     int32 = 1
	FindingIgnored  int32 = 2
	FindingResolved int32 = 3
)

// 条目类别（接口里的两个页签）。
const (
	CategoryExpiring int32 = 1
	CategoryIdle     int32 = 2
)

// AllFindingKinds 全部类型；IdleFindingKinds 闲置类。
var (
	AllFindingKinds  = []int32{FindingExpiring, FindingUnattachedDisk, FindingUnboundEIP, FindingStoppedHost, FindingLowUtilHost}
	IdleFindingKinds = []int32{FindingUnattachedDisk, FindingUnboundEIP, FindingStoppedHost, FindingLowUtilHost}
)

// AdvisorModels 参与识别的 CMDB 模型：有到期时间或能判断闲置的云上资源。
var AdvisorModels = []string{
	cmdbcontract.ModelCloudHost, cmdbcontract.ModelCloudDatabase, cmdbcontract.ModelCloudDisk, cmdbcontract.ModelCloudEIP,
}

// advisorHostModel 云主机模型（低利用率只看它）。
const advisorHostModel = cmdbcontract.ModelCloudHost

// scanExpireWindow 扫描时记录多少天内到期的资源：取设置允许的最大提前天数，这样改设置立即生效、不必等下一轮扫描。
const scanExpireWindow = 90 * 24 * time.Hour

// CloudAsset 一个云上资源里与到期、闲置判断有关的几项（cmdb 域经端口给出）。
type CloudAsset struct {
	CIID       string
	Model      string
	Name       string
	ExternalID string
	Env        string
	Owner      string
	Provider   string
	Region     string
	// State 云厂商返回的状态原文。
	State      string
	ChargeType string
	// ExpireAt 到期时间；零值 = 没有。
	ExpireAt time.Time
	// Synced 状态是否由采集得来且够新（人工录入、失联、久未同步的资源不判断闲置）。
	Synced bool
	// IPs 云主机的内网与公网 IP（低利用率识别时用来对上监控里的序列）。
	IPs []string
}

// 各家云厂商表示「闲置」的状态原文（比较时不分大小写）。只收含义明确的写法：宁可漏报，不误报——
// 没列在这里的状态一律不算闲置。
var (
	// 云主机已停机：阿里云 / 百度 Stopped、腾讯云 / 火山 STOPPED、AWS / 金山 stopped、华为云 / 天翼云 SHUTOFF。
	stoppedHostStates = []string{"stopped", "shutoff"}
	// 云硬盘未挂载：阿里云 / 百度 Available、AWS / 华为云 / 火山 / 金山 available、腾讯云 UNATTACHED、天翼云 detached。
	unattachedDiskStates = []string{"available", "unattached", "detached"}
	// 弹性公网 IP 未绑定：阿里云 / 火山 Available、百度 available、腾讯云 UNBIND、华为云 / 天翼云 DOWN、
	// 金山 disassociate、AWS unassociated（采集器按有没有关联对象给出）、移动云 UNBOUND。
	unboundEIPStates = []string{"available", "unbind", "unbound", "unbinded", "down", "disassociate", "disassociated", "unassociated"}
	// 云主机运行中：阿里云 / 百度 / AWS / 金山 Running、腾讯云 / 火山 RUNNING、华为云 / 天翼云 ACTIVE。
	// 只有运行中的主机才谈得上利用率；启动中、停机中的不判断。
	runningHostStates = []string{"running", "active"}
)

// hostRunning 云主机是否处于运行状态（状态原文不分大小写）。
func hostRunning(state string) bool {
	return slices.Contains(runningHostStates, strings.ToLower(strings.TrimSpace(state)))
}

// idleKind 按模型与状态原文判断闲置类型；0 = 不算闲置。
func idleKind(model, state string) int32 {
	state = strings.ToLower(strings.TrimSpace(state))
	if state == "" {
		return 0
	}
	switch model {
	case cmdbcontract.ModelCloudHost:
		if slices.Contains(stoppedHostStates, state) {
			return FindingStoppedHost
		}
	case cmdbcontract.ModelCloudDisk:
		if slices.Contains(unattachedDiskStates, state) {
			return FindingUnattachedDisk
		}
	case cmdbcontract.ModelCloudEIP:
		if slices.Contains(unboundEIPStates, state) {
			return FindingUnboundEIP
		}
	}
	return 0
}

// detect 一个资源在 now 这一刻命中的条目类型（可能同时命中到期与闲置）。
//
// 到期：有到期时间、不是按量或竞价（它们没有到期一说，个别厂商会给一个占位的远期日期），并且在扫描窗口内到期
// 或已经过期。到期时间是人填的也算——它不会自己变。
// 闲置：只看采集得来且够新的状态，见 idleKind。
func detect(a CloudAsset, now time.Time) []int32 {
	var kinds []int32
	if !a.ExpireAt.IsZero() && a.ChargeType != "postpaid" && a.ChargeType != "spot" && !a.ExpireAt.After(now.Add(scanExpireWindow)) {
		kinds = append(kinds, FindingExpiring)
	}
	if a.Synced {
		if k := idleKind(a.Model, a.State); k != 0 {
			kinds = append(kinds, k)
		}
	}
	return kinds
}
