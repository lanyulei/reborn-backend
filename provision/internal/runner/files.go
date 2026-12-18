package runner

import (
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"syscall"
)

// 读、挪「执行器在会话目录里留下的文件」的办法。会话目录挂进了容器、容器里的代码（模块、provider）可以写它：
// 把最终状态、计划文件、依赖锁文件换成指向宿主文件的符号链接，或把模块目录整个换成符号链接，节点照着读就会把
// 宿主上的文件读出来上传（或挪进隔离目录）。所以这些文件一律经这里处理，不直接 os.ReadFile / os.Rename。

var (
	// errNotRegular 该是普通文件的位置上不是普通文件（符号链接、目录、管道、设备）。
	errNotRegular = errors.New("not a regular file")
	// errFileTooLarge 文件超过读取上限。
	errFileTooLarge = errors.New("file exceeds the size limit")
)

// readRegular 读 dir 之下相对路径 rel 的整个文件，至多 limit 字节。经 os.Root 打开：路径上任何一级是指向 dir
// 之外的符号链接都打不开；最后一级先 Lstat 确认是普通文件，再以 O_NOFOLLOW 打开（两步之间被换成符号链接也
// 不跟随；O_NONBLOCK 防止被换成管道后卡在 open 上），打开后对句柄再确认一次是普通文件且大小在上限内，然后才读。
// 文件不存在返回的错误满足 errors.Is(err, os.ErrNotExist)；不是普通文件是 errNotRegular；超限是 errFileTooLarge。
func readRegular(dir, rel string, limit int64) ([]byte, error) {
	root, err := os.OpenRoot(dir)
	if err != nil {
		return nil, err
	}
	defer func() { _ = root.Close() }()
	fi, err := root.Lstat(rel)
	if err != nil {
		return nil, err
	}
	if !fi.Mode().IsRegular() {
		return nil, fmt.Errorf("%s: %w", filepath.Base(rel), errNotRegular)
	}
	f, err := root.OpenFile(rel, os.O_RDONLY|syscall.O_NOFOLLOW|syscall.O_NONBLOCK, 0)
	if err != nil {
		if errors.Is(err, syscall.ELOOP) {
			return nil, fmt.Errorf("%s: %w", filepath.Base(rel), errNotRegular)
		}
		return nil, err
	}
	defer func() { _ = f.Close() }()
	if fi, err = f.Stat(); err != nil {
		return nil, err
	}
	if !fi.Mode().IsRegular() {
		return nil, fmt.Errorf("%s: %w", filepath.Base(rel), errNotRegular)
	}
	if fi.Size() > limit {
		return nil, fmt.Errorf("%s: %w (%d bytes)", filepath.Base(rel), errFileTooLarge, limit)
	}
	// 大小是打开那一刻的：文件还在被追加时仍按上限截住。
	data, err := io.ReadAll(io.LimitReader(f, limit+1))
	if err != nil {
		return nil, err
	}
	if int64(len(data)) > limit {
		return nil, fmt.Errorf("%s: %w (%d bytes)", filepath.Base(rel), errFileTooLarge, limit)
	}
	return data, nil
}

// quarantineName 隔离目录里第 n 个候选文件名（相对工作目录）。
func quarantineName(runID string, n int) string {
	if n == 0 {
		return filepath.Join(quarantineDirName, runID+".tfstate")
	}
	return filepath.Join(quarantineDirName, runID+"."+strconv.Itoa(n)+".tfstate")
}

// quarantineCreate 在隔离目录里为运行 runID 新建一个 0600 的空文件并返回它。同一运行已有隔离文件时加序号，
// 不覆盖已有的。调用方负责关闭。
func quarantineCreate(workDir, runID string) (*os.File, error) {
	if err := os.MkdirAll(filepath.Join(workDir, quarantineDirName), 0o700); err != nil {
		return nil, err
	}
	for n := range 100 {
		//nolint:gosec // 路径由平台构造（运行 ID 已校验为 UUID）
		f, err := os.OpenFile(filepath.Join(workDir, quarantineName(runID, n)), os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
		if errors.Is(err, os.ErrExist) {
			continue
		}
		return f, err
	}
	return nil, errors.New("too many quarantined states for this run")
}

// quarantineWrite 把 body 写进隔离目录，返回文件名。
func quarantineWrite(workDir, runID string, body []byte) (string, error) {
	f, err := quarantineCreate(workDir, runID)
	if err != nil {
		return "", err
	}
	if _, err := f.Write(body); err != nil {
		_ = f.Close()
		return "", err
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		return "", err
	}
	return f.Name(), f.Close()
}

// quarantineMove 把工作目录之下的文件 src 挪进隔离目录（同一文件系统内改名），返回新文件名。
// src 必须是普通文件，且它的路径不得经符号链接走出工作目录（整个操作在 os.Root 里做）：不是就拒绝，返回
// errNotRegular——调用方保留原目录并记 ERROR，由人处理。
func quarantineMove(workDir, runID, src string) (string, error) {
	rel, err := filepath.Rel(workDir, src)
	if err != nil {
		return "", err
	}
	root, err := os.OpenRoot(workDir)
	if err != nil {
		return "", err
	}
	defer func() { _ = root.Close() }()
	fi, err := root.Lstat(rel)
	if err != nil {
		return "", err
	}
	if !fi.Mode().IsRegular() {
		return "", fmt.Errorf("%s: %w", filepath.Base(rel), errNotRegular)
	}
	f, err := quarantineCreate(workDir, runID)
	if err != nil {
		return "", err
	}
	name := f.Name()
	_ = f.Close()
	dst, err := filepath.Rel(workDir, name)
	if err != nil {
		_ = os.Remove(name)
		return "", err
	}
	if err := root.Rename(rel, dst); err != nil {
		_ = os.Remove(name) // 占位的空文件
		return "", err
	}
	// 改名不跟随符号链接；挪过来之后再确认一次，万一检查与改名之间被换掉，不把一个链接留在隔离目录里冒充状态。
	if fi, err = root.Lstat(dst); err != nil || !fi.Mode().IsRegular() {
		_ = root.Remove(dst)
		return "", fmt.Errorf("%s: %w", filepath.Base(rel), errNotRegular)
	}
	if err := root.Chmod(dst, 0o600); err != nil {
		return "", err
	}
	return name, nil
}
