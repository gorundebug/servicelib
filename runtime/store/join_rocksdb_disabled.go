//go:build !rocksdb || !cgo

package store

import "fmt"

func newRocksDBJoinPayload(_, _, _ string) (joinPayload, error) {
	return nil, fmt.Errorf("RocksDB Join requires a CGO-enabled SDK build with the rocksdb build tag")
}
