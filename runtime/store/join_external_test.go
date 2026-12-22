package store

import (
	"context"
	"os"
	"reflect"
	"testing"
	"time"

	"github.com/gorundebug/servicelib/api"
	"github.com/gorundebug/servicelib/runtime/config"
	"github.com/gorundebug/servicelib/runtime/serde"
	"github.com/stretchr/testify/require"
)

func makeAcceptanceJoin(t testing.TB, kind api.JoinStorageType, path string) JoinStorage[string] {
	t.Helper()
	const name = "external-join"
	group := &config.JoinStorageGroup{}
	switch kind {
	case api.JoinStorageTypeHashMap:
		group.HashMap = &config.HashMapJoinStorageConfig{}
	case api.JoinStorageTypeRocksDB:
		group.RocksDB = &config.RocksDBJoinStorageConfig{Path: path}
	case api.JoinStorageTypeAerospike:
		hosts := os.Getenv("JOIN_TEST_AEROSPIKE")
		if hosts == "" {
			t.Skip("JOIN_TEST_AEROSPIKE is required for the native integration test")
		}
		group.Aerospike = &config.AerospikeJoinStorageConfig{Hosts: hosts, Namespace: "test", Set: "service_architect_join", TimeoutMs: 2000}
	}
	codec, err := serde.MakeDefaultSerde(reflect.TypeFor[string]())
	require.NoError(t, err)
	storage, err := MakeJoinStorage[string](group, newMockEnv("join-acceptance", newMockMetrics()), &mockJoinStorageConfig{name: name, ttl: 30 * time.Second}, func(int) serde.Serializer { return codec })
	require.NoError(t, err)
	require.NoError(t, storage.Start(context.Background()))
	t.Cleanup(func() { storage.Stop(context.Background()) })
	return storage
}

func exerciseNativeJoin(t *testing.T, kind api.JoinStorageType) {
	path := t.TempDir()
	storage := makeAcceptanceJoin(t, kind, path)
	ctx := context.Background()
	storage.JoinValue(ctx, "ordered", 0, "order", func(values [][]interface{}, err error) bool {
		require.NoError(t, err)
		require.Equal(t, []interface{}{"order"}, values[0])
		return false
	})
	storage.JoinValue(ctx, "ordered", 2, "shipment", func(values [][]interface{}, err error) bool {
		require.NoError(t, err)
		require.Equal(t, []interface{}{"order"}, values[0])
		require.Empty(t, values[1])
		require.Equal(t, []interface{}{"shipment"}, values[2])
		return false
	})
	storage.JoinValue(ctx, "ordered", 1, "payment", func(values [][]interface{}, err error) bool {
		require.NoError(t, err)
		require.Equal(t, [][]interface{}{{"order"}, {"payment"}, {"shipment"}}, values)
		return true
	})
	storage.JoinValue(ctx, "missing-payload", 0, "order", func(_ [][]interface{}, err error) bool {
		require.NoError(t, err)
		return false
	})
	native := storage.(*keyedJoinStorage[string])
	native.lock.RLock()
	item := native.storage1["missing-payload"]
	native.lock.RUnlock()
	require.NotNil(t, item)
	require.NoError(t, native.payload.Delete(ctx, item.payloadID))
	storage.JoinValue(ctx, "missing-payload", 1, "payment", func(values [][]interface{}, err error) bool {
		require.Error(t, err)
		require.Empty(t, values)
		return false
	})
	storage.JoinValue(ctx, "missing-payload", 0, "new", func(values [][]interface{}, err error) bool {
		require.NoError(t, err)
		require.Equal(t, [][]interface{}{{"new"}}, values)
		return true
	})
	expired := make(chan [][]interface{}, 1)
	request, cancel := context.WithTimeout(ctx, 200*time.Millisecond)
	defer cancel()
	calls := 0
	storage.JoinValue(request, "expires", 0, "partial", func(values [][]interface{}, err error) bool {
		require.NoError(t, err)
		calls++
		if calls == 2 {
			expired <- values
		}
		return false
	})
	select {
	case values := <-expired:
		require.Equal(t, [][]interface{}{{"partial"}}, values)
	case <-time.After(5 * time.Second):
		t.Fatal("missing context expiry callback")
	}
	storage.JoinValue(ctx, "restart", 0, "old", func(_ [][]interface{}, err error) bool { require.NoError(t, err); return false })
	storage.Stop(ctx)
	restarted := makeAcceptanceJoin(t, kind, path)
	restarted.JoinValue(ctx, "restart", 1, "new", func(values [][]interface{}, err error) bool {
		require.NoError(t, err)
		require.Empty(t, values[0])
		require.Equal(t, []interface{}{"new"}, values[1])
		return true
	})
}

func TestAerospikeJoinIntegration(t *testing.T) { exerciseNativeJoin(t, api.JoinStorageTypeAerospike) }

func benchmarkJoinStorage(b *testing.B, kind api.JoinStorageType) {
	storage := makeAcceptanceJoin(b, kind, b.TempDir())
	ctx := context.Background()
	keep := func(_ [][]interface{}, err error) bool {
		if err != nil {
			b.Fatal(err)
		}
		return false
	}
	complete := func(_ [][]interface{}, err error) bool {
		if err != nil {
			b.Fatal(err)
		}
		return true
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		storage.JoinValue(ctx, "key", 0, "order", keep)
		storage.JoinValue(ctx, "key", 1, "payment", complete)
	}
}

func BenchmarkHashMapJoin(b *testing.B)   { benchmarkJoinStorage(b, api.JoinStorageTypeHashMap) }
func BenchmarkAerospikeJoin(b *testing.B) { benchmarkJoinStorage(b, api.JoinStorageTypeAerospike) }
