package blobstore

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"

	"github.com/lanyulei/reborn/backend/kit/storage"
)

var _ storage.BlobStore = (*Local)(nil)

// Local 本地磁盘：<root>/<key>，写入经同目录临时文件 + rename 原子可见。多实例部署时 root 须为各实例共享的卷。
type Local struct {
	root string
}

// NewLocal new a Local；root 为根目录（不在此处创建，首次写入时按需建目录）。
func NewLocal(root string) *Local {
	return &Local{root: root}
}

// path 校验键并解析为磁盘路径。
func (s *Local) path(key string) (string, error) {
	if err := validKey(key); err != nil {
		return "", err
	}
	return filepath.Join(s.root, filepath.FromSlash(key)), nil
}

// PutStream implements storage.BlobStore：写满 size 字节并落盘后才 rename 到目标；读者提前结束或超过 size
// 都失败且不留下可见对象。
func (s *Local) PutStream(_ context.Context, key string, size int64, r io.Reader) (err error) {
	target, err := s.path(key)
	if err != nil {
		return err
	}
	if size < 0 {
		return errors.New("local blob store: negative size")
	}
	dir := filepath.Dir(target)
	if err := os.MkdirAll(dir, 0o750); err != nil {
		return fmt.Errorf("local blob store: create object dir: %w", err)
	}
	tmp, err := os.CreateTemp(dir, "."+filepath.Base(target)+".*.tmp")
	if err != nil {
		return fmt.Errorf("local blob store: create temp file: %w", err)
	}
	defer func() {
		if err != nil {
			_ = tmp.Close()
			_ = os.Remove(tmp.Name())
		}
	}()
	if _, err = io.Copy(tmp, newExactReader(r, size)); err != nil {
		return fmt.Errorf("local blob store: write object: %w", err)
	}
	if err = tmp.Sync(); err != nil {
		return fmt.Errorf("local blob store: sync object: %w", err)
	}
	if err = tmp.Close(); err != nil {
		return fmt.Errorf("local blob store: close object: %w", err)
	}
	if err = os.Rename(tmp.Name(), target); err != nil {
		return fmt.Errorf("local blob store: publish object: %w", err)
	}
	return nil
}

// GetStream implements storage.BlobStore：不存在返回 ErrObjectNotFound；长度取自 Stat。
func (s *Local) GetStream(_ context.Context, key string) (io.ReadCloser, int64, error) {
	target, err := s.path(key)
	if err != nil {
		return nil, 0, err
	}
	// #nosec G304 -- 路径由受控根目录与白名单校验过的对象键拼接
	f, err := os.Open(target)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return nil, 0, storage.ErrObjectNotFound
		}
		return nil, 0, fmt.Errorf("local blob store: open object: %w", err)
	}
	st, err := f.Stat()
	if err != nil {
		_ = f.Close()
		return nil, 0, fmt.Errorf("local blob store: stat object: %w", err)
	}
	if !st.Mode().IsRegular() {
		_ = f.Close()
		return nil, 0, storage.ErrObjectNotFound
	}
	return f, st.Size(), nil
}

// Delete implements storage.BlobStore：不存在视为成功。
func (s *Local) Delete(_ context.Context, key string) error {
	target, err := s.path(key)
	if err != nil {
		return err
	}
	if err := os.Remove(target); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return fmt.Errorf("local blob store: remove object: %w", err)
	}
	return nil
}
