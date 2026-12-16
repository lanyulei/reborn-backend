package provisioncontract

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"slices"
)

// filesDigest 见 FilesDigest。长度前缀避免「路径与内容的拼接」出现歧义。
func filesDigest(files map[string]string) string {
	paths := make([]string, 0, len(files))
	for p := range files {
		paths = append(paths, p)
	}
	slices.Sort(paths)
	h := sha256.New()
	var n [8]byte
	write := func(s string) {
		binary.BigEndian.PutUint64(n[:], uint64(len(s)))
		h.Write(n[:])
		h.Write([]byte(s))
	}
	for _, p := range paths {
		write(p)
		write(files[p])
	}
	return hex.EncodeToString(h.Sum(nil))
}
