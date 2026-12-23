// Package lakestore embeds the project's own source, so that the inspector can
// show the code that is actually running.
package lakestore

import "embed"

//go:embed client/client.go raft/raft.go raft/storage.go
//go:embed server/debug.go server/fsm.go server/server.go server/transport.go server/web.go
//go:embed storage-engine/src/cache storage-engine/src/db storage-engine/src/memtable
//go:embed storage-engine/src/sstable storage-engine/src/wal
var Source embed.FS
