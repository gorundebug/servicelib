/*
 * Copyright (c) 2024 Sergey Alexeev
 * Email: sergeyalexeev@yahoo.com
 *
 *  Licensed under the MIT License. See the [LICENSE](https://opensource.org/licenses/MIT) file for details.
 */

package config

import "github.com/gorundebug/servicelib/api"

// DataConnectorConfig is the interface for all data connector types.
type DataConnectorConfig interface {
	GetID() int
	GetName() string
	GetType() api.DataConnectorType
	GetImplementation() api.DataConnectorImplementation
	Properties() Properties
}

// HttpDataConnectorConfig is the configuration for an HTTP data connector.
type HttpDataConnectorConfig struct {
	ID                   int                             `yaml:"id" mapstructure:"id" json:"id"`
	Name                 string                          `yaml:"name" mapstructure:"name" json:"name"`
	Implementation       api.DataConnectorImplementation `yaml:"implementation" mapstructure:"implementation" json:"implementation"`
	Module               string                          `yaml:"module,omitempty" mapstructure:"module" json:"module"`
	Host                 string                          `yaml:"host,omitempty" mapstructure:"host" json:"host"`
	Port                 int                             `yaml:"port,omitempty" mapstructure:"port" json:"port"`
	UseDedicatedListener bool                            `yaml:"useDedicatedListener,omitempty" mapstructure:"useDedicatedListener" json:"useDedicatedListener"`
	PropertyHolder       `yaml:"-" mapstructure:"-" json:"-"`
}

func (d *HttpDataConnectorConfig) GetID() int                     { return d.ID }
func (d *HttpDataConnectorConfig) GetName() string                { return d.Name }
func (d *HttpDataConnectorConfig) GetType() api.DataConnectorType { return api.DataConnectorTypeHTTP }
func (d *HttpDataConnectorConfig) GetImplementation() api.DataConnectorImplementation {
	return d.Implementation
}

// GrpcDataConnectorConfig is the configuration for a gRPC data connector.
type GrpcDataConnectorConfig struct {
	ID                  int                             `yaml:"id" mapstructure:"id" json:"id"`
	Name                string                          `yaml:"name" mapstructure:"name" json:"name"`
	Implementation      api.DataConnectorImplementation `yaml:"implementation" mapstructure:"implementation" json:"implementation"`
	ProgrammingLanguage api.ProgrammingLanguage         `yaml:"programmingLanguage,omitempty" mapstructure:"programmingLanguage" json:"programmingLanguage"`
	Module              string                          `yaml:"module,omitempty" mapstructure:"module" json:"module"`
	Address             string                          `yaml:"address,omitempty" mapstructure:"address" json:"address"`
	ConnectionsCount    int                             `yaml:"connectionsCount,omitempty" mapstructure:"connectionsCount" json:"connectionsCount"`
	PropertyHolder      `yaml:"-" mapstructure:"-" json:"-"`
}

func (d *GrpcDataConnectorConfig) GetID() int                     { return d.ID }
func (d *GrpcDataConnectorConfig) GetName() string                { return d.Name }
func (d *GrpcDataConnectorConfig) GetType() api.DataConnectorType { return api.DataConnectorTypeGRPC }
func (d *GrpcDataConnectorConfig) GetImplementation() api.DataConnectorImplementation {
	return d.Implementation
}

// KafkaDataConnectorConfig is the configuration for a Kafka data connector.
type KafkaDataConnectorConfig struct {
	ID                  int                             `yaml:"id" mapstructure:"id" json:"id"`
	Name                string                          `yaml:"name" mapstructure:"name" json:"name"`
	Implementation      api.DataConnectorImplementation `yaml:"implementation" mapstructure:"implementation" json:"implementation"`
	ProgrammingLanguage api.ProgrammingLanguage         `yaml:"programmingLanguage,omitempty" mapstructure:"programmingLanguage" json:"programmingLanguage"`
	Brokers             string                          `yaml:"brokers,omitempty" mapstructure:"brokers" json:"brokers"`
	Version             string                          `yaml:"version,omitempty" mapstructure:"version" json:"version"`
	DialTimeout         float32                         `yaml:"dialTimeout,omitempty" mapstructure:"dialTimeout" json:"dialTimeout"`
	UsePartitioner      bool                            `yaml:"usePartitioner,omitempty" mapstructure:"usePartitioner" json:"usePartitioner"`
	Async               bool                            `yaml:"async,omitempty" mapstructure:"async" json:"async"`
	SecurityProtocol    api.KafkaSecurityProtocol       `yaml:"securityProtocol,omitempty" mapstructure:"securityProtocol" json:"securityProtocol"`
	SaslMechanism       api.KafkaSaslMechanism          `yaml:"saslMechanism,omitempty" mapstructure:"saslMechanism" json:"saslMechanism"`
	Username            string                          `yaml:"username,omitempty" mapstructure:"username" json:"username"`
	Password            string                          `yaml:"password,omitempty" mapstructure:"password" json:"password"`
	PropertyHolder      `yaml:"-" mapstructure:"-" json:"-"`
}

func (d *KafkaDataConnectorConfig) GetID() int                     { return d.ID }
func (d *KafkaDataConnectorConfig) GetName() string                { return d.Name }
func (d *KafkaDataConnectorConfig) GetType() api.DataConnectorType { return api.DataConnectorTypeKafka }
func (d *KafkaDataConnectorConfig) GetImplementation() api.DataConnectorImplementation {
	return d.Implementation
}

// CronDataConnectorConfig configures a process-local cron scheduler.
type CronDataConnectorConfig struct {
	ID             int                             `yaml:"id" mapstructure:"id" json:"id"`
	Name           string                          `yaml:"name" mapstructure:"name" json:"name"`
	Implementation api.DataConnectorImplementation `yaml:"implementation" mapstructure:"implementation" json:"implementation"`
	PropertyHolder `yaml:"-" mapstructure:"-" json:"-"`
}

func (d *CronDataConnectorConfig) GetID() int                     { return d.ID }
func (d *CronDataConnectorConfig) GetName() string                { return d.Name }
func (d *CronDataConnectorConfig) GetType() api.DataConnectorType { return api.DataConnectorTypeCron }
func (d *CronDataConnectorConfig) GetImplementation() api.DataConnectorImplementation {
	return d.Implementation
}

// TemporalDataConnectorConfig configures one Temporal client and its Workers.
// Connection fields are reloadable runtime policy; graph objects retain only
// this connector's immutable ID. Worker capacity is configured per endpoint.
type TemporalDataConnectorConfig struct {
	ID                int                             `yaml:"id" mapstructure:"id" json:"id"`
	Name              string                          `yaml:"name" mapstructure:"name" json:"name"`
	Implementation    api.DataConnectorImplementation `yaml:"implementation" mapstructure:"implementation" json:"implementation"`
	Address           string                          `yaml:"address" mapstructure:"address" json:"address"`
	Namespace         string                          `yaml:"namespace" mapstructure:"namespace" json:"namespace"`
	Identity          string                          `yaml:"identity,omitempty" mapstructure:"identity" json:"identity"`
	APIKey            string                          `yaml:"apiKey,omitempty" mapstructure:"apiKey" json:"apiKey"`
	TLSEnabled        bool                            `yaml:"tlsEnabled,omitempty" mapstructure:"tlsEnabled" json:"tlsEnabled"`
	TLSServerName     string                          `yaml:"tlsServerName,omitempty" mapstructure:"tlsServerName" json:"tlsServerName"`
	TLSCAFile         string                          `yaml:"tlsCaFile,omitempty" mapstructure:"tlsCaFile" json:"tlsCaFile"`
	TLSCertFile       string                          `yaml:"tlsCertFile,omitempty" mapstructure:"tlsCertFile" json:"tlsCertFile"`
	TLSKeyFile        string                          `yaml:"tlsKeyFile,omitempty" mapstructure:"tlsKeyFile" json:"tlsKeyFile"`
	WorkerStopTimeout int                             `yaml:"workerStopTimeout,omitempty" mapstructure:"workerStopTimeout" json:"workerStopTimeout"`
	PropertyHolder    `yaml:"-" mapstructure:"-" json:"-"`
}

func (d *TemporalDataConnectorConfig) GetID() int      { return d.ID }
func (d *TemporalDataConnectorConfig) GetName() string { return d.Name }
func (d *TemporalDataConnectorConfig) GetType() api.DataConnectorType {
	return api.DataConnectorTypeTemporal
}
func (d *TemporalDataConnectorConfig) GetImplementation() api.DataConnectorImplementation {
	return d.Implementation
}

// CustomDataConnectorConfig is the configuration for a custom data connector.
type CustomDataConnectorConfig struct {
	ID             int                             `yaml:"id" mapstructure:"id" json:"id"`
	Name           string                          `yaml:"name" mapstructure:"name" json:"name"`
	Implementation api.DataConnectorImplementation `yaml:"implementation" mapstructure:"implementation" json:"implementation"`
	PropertyHolder `yaml:"-" mapstructure:"-" json:"-"`
}

func (d *CustomDataConnectorConfig) GetID() int      { return d.ID }
func (d *CustomDataConnectorConfig) GetName() string { return d.Name }
func (d *CustomDataConnectorConfig) GetType() api.DataConnectorType {
	return api.DataConnectorTypeCustom
}
func (d *CustomDataConnectorConfig) GetImplementation() api.DataConnectorImplementation {
	return d.Implementation
}
