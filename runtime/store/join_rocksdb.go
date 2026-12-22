//go:build rocksdb && cgo

package store

/*
#cgo pkg-config: rocksdb
#include <rocksdb/c.h>
#include <stdlib.h>
*/
import "C"

import (
	"context"
	"crypto/sha256"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"time"
	"unsafe"
)

type rocksDBJoinPayload struct {
	path  string
	mu    sync.RWMutex
	db    *C.rocksdb_t
	read  *C.rocksdb_readoptions_t
	write *C.rocksdb_writeoptions_t
}

func newRocksDBJoinPayload(root, service, stream string) (joinPayload, error) {
	if root == "" {
		return nil, fmt.Errorf("RocksDB path must not be empty")
	}
	id := sha256.Sum256([]byte(service + "\x00" + stream))
	return &rocksDBJoinPayload{path: filepath.Join(root, fmt.Sprintf("join-%x", id[:16]))}, nil
}

func rocksDBError(message *C.char) error {
	if message == nil {
		return nil
	}
	defer C.rocksdb_free(unsafe.Pointer(message))
	return fmt.Errorf("RocksDB: %s", C.GoString(message))
}

func (s *rocksDBJoinPayload) Start(_ context.Context) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := os.MkdirAll(filepath.Dir(s.path), 0700); err != nil {
		return err
	}
	options := C.rocksdb_options_create()
	defer C.rocksdb_options_destroy(options)
	C.rocksdb_options_set_create_if_missing(options, 1)
	path := C.CString(s.path)
	defer C.free(unsafe.Pointer(path))
	var message *C.char
	// Destroy only this join's dedicated database. The native lock prevents
	// opening or destroying a database in use by another process.
	if _, err := os.Stat(s.path); err == nil {
		C.rocksdb_destroy_db(options, path, &message)
		if err := rocksDBError(message); err != nil {
			return err
		}
	} else if !os.IsNotExist(err) {
		return err
	}
	s.db = C.rocksdb_open(options, path, &message)
	if err := rocksDBError(message); err != nil {
		return err
	}
	s.read = C.rocksdb_readoptions_create()
	s.write = C.rocksdb_writeoptions_create()
	C.rocksdb_writeoptions_disable_WAL(s.write, 1)
	return nil
}

func (s *rocksDBJoinPayload) Stop(_ context.Context) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.db == nil {
		return
	}
	C.rocksdb_close(s.db)
	s.db = nil
	C.rocksdb_readoptions_destroy(s.read)
	C.rocksdb_writeoptions_destroy(s.write)
	options := C.rocksdb_options_create()
	defer C.rocksdb_options_destroy(options)
	path := C.CString(s.path)
	defer C.free(unsafe.Pointer(path))
	var message *C.char
	C.rocksdb_destroy_db(options, path, &message)
	_ = rocksDBError(message)
}

func (s *rocksDBJoinPayload) Get(ctx context.Context, id string) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.db == nil {
		return nil, ErrStoreStopped
	}
	key := C.CString(id)
	defer C.free(unsafe.Pointer(key))
	var message *C.char
	var size C.size_t
	value := C.rocksdb_get(s.db, s.read, key, C.size_t(len(id)), &size, &message)
	if err := rocksDBError(message); err != nil {
		return nil, err
	}
	if value == nil {
		return nil, fmt.Errorf("join payload not found")
	}
	defer C.rocksdb_free(unsafe.Pointer(value))
	return append([]byte(nil), unsafe.Slice((*byte)(unsafe.Pointer(value)), int(size))...), nil
}

func (s *rocksDBJoinPayload) Put(ctx context.Context, id string, value []byte, _ time.Duration) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.db == nil {
		return ErrStoreStopped
	}
	key := C.CString(id)
	defer C.free(unsafe.Pointer(key))
	var message *C.char
	// The C API copies the value during this synchronous call.
	C.rocksdb_put(s.db, s.write, key, C.size_t(len(id)), (*C.char)(unsafe.Pointer(unsafe.SliceData(value))), C.size_t(len(value)), &message)
	return rocksDBError(message)
}

func (s *rocksDBJoinPayload) Delete(_ context.Context, id string) error {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.db == nil {
		return ErrStoreStopped
	}
	key := C.CString(id)
	defer C.free(unsafe.Pointer(key))
	var message *C.char
	C.rocksdb_delete(s.db, s.write, key, C.size_t(len(id)), &message)
	return rocksDBError(message)
}
