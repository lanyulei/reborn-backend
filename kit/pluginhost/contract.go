// Package pluginhost 把 kit/plugin/host 接到共享的登记表上：core 维护「期望状态」（plugin_bundle /
// plugin_item，迁移 0096），各宿主服务用 Host 定期比对并把本实例的「实际状态」写回 plugin_instance。
//
// 数据契约（分组、jsonb 结构、清单、命名正则、状态取值）在子包 contract，不依赖驱动，biz 层只 import 它；
// 本文件只是同名转发，让既有调用方不用一次改完。host.go / store.go / conf.go 依赖 kit/plugin/host 与 pgx，
// 仅 data 层与 cmd 可用。
package pluginhost

import "github.com/lanyulei/reborn/backend/kit/pluginhost/contract"

// 分组、状态与清单文件约定：见 contract 包。
const (
	GroupNotify = contract.GroupNotify
	GroupCMDB   = contract.GroupCMDB

	StateRunning     = contract.StateRunning
	StateStopped     = contract.StateStopped
	StateBackoff     = contract.StateBackoff
	StateQuarantined = contract.StateQuarantined
	StateDisabled    = contract.StateDisabled
	StateFailed      = contract.StateFailed

	ManifestSuffix     = contract.ManifestSuffix
	SignatureSuffix    = contract.SignatureSuffix
	ManifestMaxBytes   = contract.ManifestMaxBytes
	ManifestMaxPlugins = contract.ManifestMaxPlugins
	ManifestMaxModels  = contract.ManifestMaxModels
)

// 命名正则与哨兵错误：见 contract 包。
var (
	NamePattern     = contract.NamePattern
	FileNamePattern = contract.FileNamePattern
	SHA256Pattern   = contract.SHA256Pattern

	ErrLimitsInvalid   = contract.ErrLimitsInvalid
	ErrManifestInvalid = contract.ErrManifestInvalid
)

// jsonb 结构与清单：见 contract 包。
type (
	Limits         = contract.Limits
	ItemMeta       = contract.ItemMeta
	Manifest       = contract.Manifest
	ManifestPlugin = contract.ManifestPlugin
)

// Groups 全部分组（顺序即展示顺序）。
func Groups() []string { return contract.Groups() }

// ValidGroup 报告 group 是否是已知分组。
func ValidGroup(group string) bool { return contract.ValidGroup(group) }

// DecodeManifest 解码并校验清单。
func DecodeManifest(raw []byte) (*Manifest, error) { return contract.DecodeManifest(raw) }
