package biz

import "context"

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
