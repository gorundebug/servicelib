/*
 * Copyright (c) 2024 Sergey Alexeev
 * Email: sergeyalexeev@yahoo.com
 *
 *  Licensed under the MIT License. See the [LICENSE](https://opensource.org/licenses/MIT) file for details.
 */

package store

import (
	"context"
	"fmt"
	"time"

	"github.com/gorundebug/servicelib/runtime/config"
	"github.com/gorundebug/servicelib/runtime/environment"
	"github.com/gorundebug/servicelib/runtime/serde"
)

// On storage failure values are nil and the result is ignored.
type JoinValueFunc func(values [][]interface{}, err error) bool

type JoinStorage[K comparable] interface {
	Storage
	JoinValue(ctx context.Context, key K, index int, value interface{}, f JoinValueFunc)
}

type JoinStorageConfig interface {
	GetTTL() time.Duration
	GetRenewTTL() bool
	GetName() string
}

func MakeJoinStorage[K comparable](storageGroup *config.JoinStorageGroup,
	env environment.ServiceEnvironment,
	cfg JoinStorageConfig, serializer func(int) serde.Serializer) (JoinStorage[K], error) {
	if err := storageGroup.Validate(); err != nil {
		return nil, err
	}
	switch storage := storageGroup.Get().(type) {
	case *config.HashMapJoinStorageConfig:
		return MakeHashMapJoinStorage[K](env, cfg)
	case *config.RocksDBJoinStorageConfig, *config.AerospikeJoinStorageConfig:
		return makeExternalJoinStorage[K](storage, env, cfg, serializer)
	default:
		return nil, fmt.Errorf("join storage type %T is not supported", storage)
	}
}
