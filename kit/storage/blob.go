package storage

import (
	"context"
	"io"
)

// BlobStore 大对象的流式存取（依赖缓存、制品）：与 ObjectStore 的区别是内容不经内存整体缓冲。
// 键的约束与 ObjectStore 相同（调用方生成的受控相对路径，实现须拒绝越出根目录的键）。
type BlobStore interface {
	// PutStream 写入 size 字节；实现须在写满 size 字节后才让对象可见（临时对象 + 重命名，或服务端原子 PUT），
	// r 提前结束或超过 size 返回错误且不留下可见对象。
	PutStream(ctx context.Context, key string, size int64, r io.Reader) error
	// GetStream 打开对象读取；返回内容长度；不存在返回 ErrObjectNotFound。调用方负责 Close。
	GetStream(ctx context.Context, key string) (io.ReadCloser, int64, error)
	// Delete 删除对象；不存在视为成功。
	Delete(ctx context.Context, key string) error
}
