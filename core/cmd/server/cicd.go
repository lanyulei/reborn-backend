package main

import (
	bizfile "github.com/lanyulei/reborn/backend/core/internal/biz/file"
	datacicd "github.com/lanyulei/reborn/backend/core/internal/data/cicd"
)

// newCicdArchiveDriver 持续交付的日志归档用 file 域的缺省对象存储驱动（与附件同一存储）。
func newCicdArchiveDriver(stores bizfile.Stores) datacicd.ArchiveDriver {
	return datacicd.ArchiveDriver(stores.Drivers[stores.Default])
}
