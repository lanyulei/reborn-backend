// Package blobstore 提供 storage.BlobStore 的两个驱动：本地磁盘与 S3 兼容对象存储。
//
// 与 core 的 ObjectStore 驱动（core/internal/data/file）的区别：
//   - 流式：内容不经内存整体缓冲，写入按 Content-Length 流到临时文件 / 服务端，读取直接返回打开的流，
//     适合依赖缓存、制品这类数十 MiB 到数 GiB 的对象；
//   - 通用键字符集：键是「若干段以 / 分隔、每段为字母 / 数字 / 点 / 下划线 / 中划线、不以点开头」的受控相对路径
//     （调用方拼接，不含用户输入），而不是 core 的 yyyy/mm/dd/<uuid> 固定形态；
//   - S3 上传不签请求体（UNSIGNED-PAYLOAD）：内容完整性由调用方端到端保证（引擎落库的 sha256、节点取回后校验）。
package blobstore

import (
	"errors"
	"fmt"
	"io"
	"regexp"
	"strings"
)

// keyPattern 对象键：以 / 分隔的若干段，每段为字母 / 数字 / 点 / 下划线 / 中划线，不以点开头（排除 . 与 ..）。
var keyPattern = regexp.MustCompile(`^[A-Za-z0-9_-][A-Za-z0-9._-]*(/[A-Za-z0-9_-][A-Za-z0-9._-]*)*$`)

// validKey 校验对象键：形态白名单，再显式排除 .. 段作为纵深防御。
func validKey(key string) error {
	if !keyPattern.MatchString(key) {
		return fmt.Errorf("blob store: invalid object key %q", key)
	}
	for _, seg := range strings.Split(key, "/") {
		if seg == ".." {
			return fmt.Errorf("blob store: invalid object key %q", key)
		}
	}
	return nil
}

// errBodyTooLong 读者在 size 字节之后仍有数据。
var errBodyTooLong = errors.New("blob store: body longer than declared size")

// exactReader 只让 size 字节通过：底层提前结束返回 io.ErrUnexpectedEOF；在交出最后一块之前先探一个字节，
// 底层仍有数据则整块作废并返回 errBodyTooLong——这样下游（临时文件、S3 连接）收不满 size 字节，
// 对象不会落成可见。
type exactReader struct {
	r         io.Reader
	remaining int64
	done      bool
}

func newExactReader(r io.Reader, size int64) *exactReader {
	return &exactReader{r: r, remaining: size}
}

func (e *exactReader) Read(p []byte) (int, error) {
	if e.done {
		return 0, io.EOF
	}
	if e.remaining == 0 {
		e.done = true
		return 0, io.EOF
	}
	if int64(len(p)) > e.remaining {
		p = p[:e.remaining]
	}
	n, err := e.r.Read(p)
	e.remaining -= int64(n)
	if err != nil && errors.Is(err, io.EOF) {
		if e.remaining > 0 {
			return n, io.ErrUnexpectedEOF
		}
		err = nil
	}
	if err != nil {
		return n, err
	}
	if e.remaining == 0 {
		var one [1]byte
		if m, perr := io.ReadFull(e.r, one[:]); m > 0 {
			return 0, errBodyTooLong
		} else if perr != nil && !errors.Is(perr, io.EOF) && !errors.Is(perr, io.ErrUnexpectedEOF) {
			return 0, perr
		}
		e.done = true
	}
	return n, nil
}
