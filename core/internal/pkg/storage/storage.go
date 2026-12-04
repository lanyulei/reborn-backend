// Package storage 是 kit/storage 的转发层：对象存储抽象已上提到 kit（与 kit/sigv4 同侧，数据面也可用），
// 这里只保留同名类型别名让既有调用方不用一次改完。
//
// Deprecated: 新代码直接 import github.com/lanyulei/reborn/backend/kit/storage。
package storage

import "github.com/lanyulei/reborn/backend/kit/storage"

// ErrObjectNotFound 对象不存在。
//
// Deprecated: 用 kit/storage.ErrObjectNotFound。
var ErrObjectNotFound = storage.ErrObjectNotFound

// ObjectStore 是对象存储驱动接口（见 kit/storage.ObjectStore）。
//
// Deprecated: 用 kit/storage.ObjectStore。
type ObjectStore = storage.ObjectStore
