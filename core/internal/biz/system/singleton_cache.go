package biz

import (
	"sync"
	"time"
)

// singletonCache 头像 / logo 这类匿名可读、几乎不变、又被页面反复请求的小文件的进程内短缓存：此前每次
// 请求都读一次库再读一次对象存储。条目有数量上限与过期时间；本进程的上传立即失效，别的实例最长过
// singletonTTL 之后看到新图（浏览器侧本来就按 URL 里的版本号缓存一年）。
const (
	singletonTTL        = time.Minute
	singletonMaxEntries = 1024
	// singletonMaxBytes 单个条目的大小上限：超过的不缓存（头像与 logo 都远小于它）。
	singletonMaxBytes = 2 << 20
	// singletonMaxTotalBytes 一个缓存的总字节上限：只按条数封顶的话，千人组织都传接近上限的头像时每个副本
	// 最坏常驻约 1 GiB 堆。超出的不缓存（照常读库 / 对象存储）。
	singletonMaxTotalBytes = 64 << 20
)

type singletonEntry struct {
	data    []byte
	mime    string
	expires time.Time
}

type singletonCache struct {
	mu      sync.Mutex
	entries map[string]singletonEntry
	// bytes entries 里全部 data 的总长度。
	bytes int
	now   func() time.Time
}

func newSingletonCache() *singletonCache {
	return &singletonCache{entries: map[string]singletonEntry{}, now: time.Now}
}

// get 命中返回缓存的内容（调用方不得修改）。
func (c *singletonCache) get(key string) ([]byte, string, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	e, ok := c.entries[key]
	if !ok || c.now().After(e.expires) {
		return nil, "", false
	}
	return e.data, e.mime, true
}

// put 写入；条数或总字节满了先清过期的，仍满就不缓存这一条（拿随机标识刷不出无限的表）。
func (c *singletonCache) put(key string, data []byte, mime string) {
	if len(data) > singletonMaxBytes {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	now := c.now()
	c.remove(key) // 覆盖旧值：先把它的字节数退掉
	if len(c.entries) >= singletonMaxEntries || c.bytes+len(data) > singletonMaxTotalBytes {
		for k, e := range c.entries {
			if now.After(e.expires) {
				c.remove(k)
			}
		}
		if len(c.entries) >= singletonMaxEntries || c.bytes+len(data) > singletonMaxTotalBytes {
			return
		}
	}
	c.entries[key] = singletonEntry{data: data, mime: mime, expires: now.Add(singletonTTL)}
	c.bytes += len(data)
}

// drop 使一个键失效（本进程的上传 / 删除之后）。
func (c *singletonCache) drop(key string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.remove(key)
}

// remove 删除一个键并退掉它的字节数；调用方持锁。
func (c *singletonCache) remove(key string) {
	if e, ok := c.entries[key]; ok {
		c.bytes -= len(e.data)
		delete(c.entries, key)
	}
}
