package biz

import (
	"context"

	"github.com/lanyulei/reborn/backend/kit/cmdbcontract"
)

// ExternalCI 按外部标识查到的资源（只带关联方用得上的几项）。
type ExternalCI struct {
	ID         string
	ModelCode  string
	Env        string
	Owner      string
	Tags       []string
	ExternalID string
}

// ExternalIndex 按外部标识（云厂商侧的资源 ID 等）批量查找资源，不分模型、不做数据范围过滤——只给平台自己的
// 后台处理用（成本域把账单里的资源对到 CMDB 资源）。同一标识对上多个资源时都返回。
type ExternalIndex interface {
	ByExternalIDs(ctx context.Context, ids []string) ([]ExternalCI, error)
}

// CloudAsset 一个云上资源里与到期、闲置判断有关的几项（成本域的到期与闲置识别用）。
type CloudAsset struct {
	ID         string
	ModelCode  string
	Name       string
	ExternalID string
	Env        string
	Owner      string
	// Provider / Region 云厂商与地域（资源属性 provider / region，没填为空）。
	Provider string
	Region   string
	// State 云厂商返回的状态原文：云主机取 power_state，其余取 run_state。
	State string
	// ChargeType 付费方式（prepaid / postpaid / spot / other，没填为空）；ExpireAt 到期时间原文（RFC3339，没填为空）。
	ChargeType string
	ExpireAt   string
	// Synced 属性是否由采集得来且够新：非人工录入、没有被标成失联、最近几天同步过。人工录入的资源状态
	// 没人维护，不能据此判断闲置。
	Synced bool
	// PrivateIP / PublicIP 云主机的内网 / 公网 IP 原文（属性 private_ip / public_ip，没填为空；可能是逗号分隔的多个）。
	PrivateIP string
	PublicIP  string
}

// CloudAssetIndex 按主键游标遍历指定模型的在用资源（未删除、未退役），不做数据范围过滤——只给平台自己的
// 后台处理用。afterID 为空从头开始；返回按 ID 升序的至多 limit 条。
type CloudAssetIndex interface {
	ListCloudAssets(ctx context.Context, models []string, afterID string, limit int) ([]CloudAsset, error)
}

// TaggedCI 一个带资源编排栈标签的同步资源。
type TaggedCI struct {
	ID, ModelCode, Name, ExternalID string
	// StackID 栈标签的取值（资源编排给它管理的资源打的标签，值为栈 ID；取自云上，不可信，使用方自行核对）。
	StackID string
}

// StackTagIndex 按采集源遍历「云上标签（cloud_tags）里带资源编排栈标签」的在用同步资源（未删除、未退役），
// 主键游标，不做数据范围过滤——只给平台自己的后台处理用（资源编排据此找带着栈标签却不在状态里的资源）。
type StackTagIndex interface {
	// ListStackTagged source 为 cmdb_ci.source 的取值（sync:<采集源 ID>）；afterID 为空从头开始；按 ID 升序至多 limit 条。
	ListStackTagged(ctx context.Context, source, afterID string, limit int) ([]TaggedCI, error)
}

// MergeSnapshotStore 增量快照的写入（cmdb_sync_push，mode = merge）：只更新 / 新建列出的资源，不作废别的快照。
type MergeSnapshotStore interface {
	StoreMergeSnapshot(ctx context.Context, sourceID string, resources []cmdbcontract.PluginResource) error
}
