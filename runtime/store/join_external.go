package store

import (
	"fmt"
	"time"

	"github.com/gorundebug/servicelib/runtime/config"
	"github.com/gorundebug/servicelib/runtime/environment"
	"github.com/gorundebug/servicelib/runtime/serde"
)

func makeExternalJoinStorage[K comparable](storageConfig config.JoinStorageConfig, env environment.ServiceEnvironment, cfg JoinStorageConfig, serializer func(int) serde.Serializer) (JoinStorage[K], error) {
	if serializer == nil {
		return nil, fmt.Errorf("join %q requires input serializers", cfg.GetName())
	}
	var payload joinPayload
	var name string
	var err error
	switch storage := storageConfig.(type) {
	case *config.RocksDBJoinStorageConfig:
		name = "rocksdb"
		payload, err = newRocksDBJoinPayload(storage.Path, env.ServiceName(), cfg.GetName())
	case *config.AerospikeJoinStorageConfig:
		name = "aerospike"
		payload, err = newAerospikeJoinPayload(aerospikeJoinSettings{
			hosts: storage.Hosts, namespace: storage.Namespace, set: storage.Set,
			user: storage.Username, password: storage.Password, timeout: time.Duration(storage.TimeoutMs) * time.Millisecond,
		})
	default:
		return nil, fmt.Errorf("unsupported external join storage %T", storageConfig)
	}
	if err != nil {
		return nil, err
	}
	return makeJoinStorageWithPayload[K](env, cfg, name, payload, serializer)
}
