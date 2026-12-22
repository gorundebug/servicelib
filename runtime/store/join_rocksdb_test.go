//go:build rocksdb && cgo

package store

import (
	"testing"

	"github.com/gorundebug/servicelib/api"
)

func TestRocksDBJoinIntegration(t *testing.T) { exerciseNativeJoin(t, api.JoinStorageTypeRocksDB) }
func BenchmarkRocksDBJoin(b *testing.B)       { benchmarkJoinStorage(b, api.JoinStorageTypeRocksDB) }
