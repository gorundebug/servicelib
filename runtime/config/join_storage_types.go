package config

import (
	"fmt"
	"strings"

	"github.com/gorundebug/servicelib/api"
)

type JoinStorageConfig interface {
	GetType() api.JoinStorageType
}

type HashMapJoinStorageConfig struct{}

func (*HashMapJoinStorageConfig) GetType() api.JoinStorageType {
	return api.JoinStorageTypeHashMap
}

type RocksDBJoinStorageConfig struct {
	Path string `yaml:"path" mapstructure:"path" json:"path"`
}

func (*RocksDBJoinStorageConfig) GetType() api.JoinStorageType {
	return api.JoinStorageTypeRocksDB
}

type AerospikeJoinStorageConfig struct {
	Hosts     string `yaml:"hosts" mapstructure:"hosts" json:"hosts"`
	Namespace string `yaml:"namespace" mapstructure:"namespace" json:"namespace"`
	Set       string `yaml:"set" mapstructure:"set" json:"set"`
	Username  string `yaml:"username" mapstructure:"username" json:"username"`
	Password  string `yaml:"password" mapstructure:"password" json:"password"`
	TimeoutMs int    `yaml:"timeoutMs" mapstructure:"timeoutMs" json:"timeoutMs"`
}

func (*AerospikeJoinStorageConfig) GetType() api.JoinStorageType {
	return api.JoinStorageTypeAerospike
}

// JoinStorageGroup has exactly one selected storage configuration.
type JoinStorageGroup struct {
	HashMap   *HashMapJoinStorageConfig   `yaml:"hashMap,omitempty" mapstructure:"hashMap" json:"hashMap,omitempty"`
	RocksDB   *RocksDBJoinStorageConfig   `yaml:"rocksdb,omitempty" mapstructure:"rocksdb" json:"rocksdb,omitempty"`
	Aerospike *AerospikeJoinStorageConfig `yaml:"aerospike,omitempty" mapstructure:"aerospike" json:"aerospike,omitempty"`
}

func (g *JoinStorageGroup) Get() JoinStorageConfig {
	if g == nil {
		return nil
	}
	switch {
	case g.HashMap != nil:
		return g.HashMap
	case g.RocksDB != nil:
		return g.RocksDB
	case g.Aerospike != nil:
		return g.Aerospike
	}
	return nil
}

func (g *JoinStorageGroup) Validate() error {
	if g == nil {
		return fmt.Errorf("join storage configuration is required")
	}
	count := 0
	if g.HashMap != nil {
		count++
	}
	if g.RocksDB != nil {
		count++
	}
	if g.Aerospike != nil {
		count++
	}
	if count != 1 {
		return fmt.Errorf("exactly one join storage must be specified, got %d", count)
	}
	if g.RocksDB != nil && strings.TrimSpace(g.RocksDB.Path) == "" {
		return fmt.Errorf("RocksDB path is required")
	}
	if c := g.Aerospike; c != nil && (strings.TrimSpace(c.Hosts) == "" || strings.TrimSpace(c.Namespace) == "" || strings.TrimSpace(c.Set) == "" || c.TimeoutMs <= 0) {
		return fmt.Errorf("Aerospike hosts, namespace, set and positive timeoutMs are required")
	}
	return nil
}
