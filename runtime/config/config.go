/*
 * Copyright (c) 2024 Sergey Alexeev
 * Email: sergeyalexeev@yahoo.com
 *
 *  Licensed under the MIT License. See the [LICENSE](https://opensource.org/licenses/MIT) file for details.
 */

package config

import (
	"fmt"
	"sync/atomic"

	"github.com/gorundebug/servicelib/api"
)

type Config interface {
	GetServices() []*ServiceConfig
	GetStreams() []StreamConfig
	GetDataConnectors() []DataConnectorConfig
	GetEndpoints() []EndpointConfig
	GetPools() []*PoolConfig
	GetLinks() []*LinkConfig
	GetModules() []*ModuleConfig
	GetTypes() []*TypeConfig
	Properties() Properties
	ApplyEnvironment() error
}

type PoolConfig struct {
	ExecutorsCount int    `yaml:"executorsCount" mapstructure:"executorsCount" json:"executorsCount"`
	QueueCapacity  int    `yaml:"queueCapacity" mapstructure:"queueCapacity" json:"queueCapacity"`
	Name           string `yaml:"name" mapstructure:"name" json:"name"`
	PropertyHolder `yaml:"-" mapstructure:"-" json:"-"`
}

type ModuleConfig struct {
	Name           string `yaml:"name" mapstructure:"name" json:"name"`
	Path           string `yaml:"path" mapstructure:"path" json:"path"`
	PropertyHolder `yaml:"-" mapstructure:"-" json:"-"`
}

var transformationNameMap = map[api.TransformationType]string{
	api.TransformationTypeCycleLink:       "cycleLink",
	api.TransformationTypeSink:            "sink",
	api.TransformationTypeQuery:           "query",
	api.TransformationTypeFilter:          "filter",
	api.TransformationTypeFlatMap:         "flatMap",
	api.TransformationTypeFlatMapIterable: "flatMapIterable",
	api.TransformationTypeProcess:         "process",
	api.TransformationTypeInput:           "input",
	api.TransformationTypeJoin:            "join",
	api.TransformationTypeKeyBy:           "keyBy",
	api.TransformationTypeMap:             "map",
	api.TransformationTypeConvert:         "convert",
	api.TransformationTypeMerge:           "merge",
	api.TransformationTypeMultiJoin:       "multiJoin",
	api.TransformationTypeSplit:           "split",
	api.TransformationTypeDelay:           "delay",
	api.TransformationTypeError:           "error",
	api.TransformationTypeCase:            "case",
	api.TransformationTypeWhen:            "when",
	api.TransformationTypeSubStream:       "substream",
}

func GetTransformationName(t api.TransformationType) string {
	return transformationNameMap[t]
}

type ServiceConfig struct {
	Color                  string                     `yaml:"color" mapstructure:"color" json:"color"`
	DefaultCallSemantics   *CallSemanticsGroup        `yaml:"defaultCallSemantics,omitempty" mapstructure:"defaultCallSemantics" json:"defaultCallSemantics"`
	DefaultGrpcTimeout     int                        `yaml:"defaultGrpcTimeout,omitempty" mapstructure:"defaultGrpcTimeout" json:"defaultGrpcTimeout"`
	Environment            api.Environment            `yaml:"environment" mapstructure:"environment" json:"environment"`
	GolangVersion          string                     `yaml:"golangVersion,omitempty" mapstructure:"golangVersion" json:"golangVersion"`
	GrpcHost               string                     `yaml:"grpcHost" mapstructure:"grpcHost" json:"grpcHost"`
	GrpcPort               int                        `yaml:"grpcPort" mapstructure:"grpcPort" json:"grpcPort"`
	HttpHost               string                     `yaml:"httpHost" mapstructure:"httpHost" json:"httpHost"`
	HttpPort               int                        `yaml:"httpPort" mapstructure:"httpPort" json:"httpPort"`
	ID                     int                        `yaml:"id" mapstructure:"id" json:"id"`
	LogLevel               api.LogLevel               `yaml:"logLevel,omitempty" mapstructure:"logLevel" json:"logLevel"`
	MetricsHandler         string                     `yaml:"metricsHandler" mapstructure:"metricsHandler" json:"metricsHandler"`
	StartupHandler         string                     `yaml:"startupHandler" mapstructure:"startupHandler" json:"startupHandler"`
	ReadinessHandler       string                     `yaml:"readinessHandler" mapstructure:"readinessHandler" json:"readinessHandler"`
	LivenessHandler        string                     `yaml:"livenessHandler" mapstructure:"livenessHandler" json:"livenessHandler"`
	KubernetesWorkloadType api.KubernetesWorkloadType `yaml:"kubernetesWorkloadType" mapstructure:"kubernetesWorkloadType" json:"kubernetesWorkloadType"`
	ModulePath             string                     `yaml:"modulePath,omitempty" mapstructure:"modulePath" json:"modulePath"`
	Name                   string                     `yaml:"name" mapstructure:"name" json:"name"`
	ShutdownTimeout        int                        `yaml:"shutdownTimeout" mapstructure:"shutdownTimeout" json:"shutdownTimeout"`
	StatusHandler          string                     `yaml:"statusHandler" mapstructure:"statusHandler" json:"statusHandler"`
	PropertyHolder         `yaml:"-" mapstructure:"-" json:"-"`
}

type LinkID struct {
	From int
	To   int
}

var runtimeConfigGeneration atomic.Uint64

type RuntimeConfig struct {
	generation           uint64
	streamsByName        map[string]StreamConfig
	servicesByName       map[string]*ServiceConfig
	linksByID            map[LinkID]*LinkConfig
	dataConnectorsByName map[string]DataConnectorConfig
	endpointsByName      map[string]EndpointConfig
	streamsByID          map[int]StreamConfig
	servicesByID         map[int]*ServiceConfig
	dataConnectorsByID   map[int]DataConnectorConfig
	endpointsByID        map[int]EndpointConfig
	poolByName           map[string]*PoolConfig
	typesByName          map[string]*TypeConfig
	config               Config
}

func NewRuntimeConfig(config Config) (*RuntimeConfig, error) {
	runtimeCfg := &RuntimeConfig{
		config:               config,
		streamsByName:        make(map[string]StreamConfig),
		streamsByID:          make(map[int]StreamConfig),
		servicesByName:       make(map[string]*ServiceConfig),
		servicesByID:         make(map[int]*ServiceConfig),
		endpointsByID:        make(map[int]EndpointConfig),
		dataConnectorsByID:   make(map[int]DataConnectorConfig),
		endpointsByName:      make(map[string]EndpointConfig),
		dataConnectorsByName: make(map[string]DataConnectorConfig),
		linksByID:            make(map[LinkID]*LinkConfig),
		poolByName:           make(map[string]*PoolConfig),
		typesByName:          make(map[string]*TypeConfig),
	}

	for _, v := range config.GetStreams() {
		switch join := v.(type) {
		case *JoinStreamConfig:
			if join.Ttl <= 0 {
				return nil, fmt.Errorf("join %q requires a positive TTL", join.Name)
			}
			if err := join.JoinStorage.Validate(); err != nil {
				return nil, fmt.Errorf("join %q: %w", join.Name, err)
			}
		case *MultiJoinStreamConfig:
			if join.Ttl <= 0 {
				return nil, fmt.Errorf("multi-join %q requires a positive TTL", join.Name)
			}
			if err := join.JoinStorage.Validate(); err != nil {
				return nil, fmt.Errorf("multi-join %q: %w", join.Name, err)
			}
		}
		if _, exists := runtimeCfg.streamsByName[v.GetName()]; exists {
			return nil, fmt.Errorf("duplicate stream name: %s", v.GetName())
		}
		if _, exists := runtimeCfg.streamsByID[v.GetID()]; exists {
			return nil, fmt.Errorf("duplicate stream id: %d", v.GetID())
		}
		runtimeCfg.streamsByName[v.GetName()] = v
		runtimeCfg.streamsByID[v.GetID()] = v
	}
	for _, v := range config.GetServices() {
		if _, exists := runtimeCfg.servicesByName[v.Name]; exists {
			return nil, fmt.Errorf("duplicate service name: %s", v.Name)
		}
		if _, exists := runtimeCfg.servicesByID[v.ID]; exists {
			return nil, fmt.Errorf("duplicate service id: %d", v.ID)
		}
		runtimeCfg.servicesByName[v.Name] = v
		runtimeCfg.servicesByID[v.ID] = v
	}
	for _, v := range config.GetEndpoints() {
		if _, exists := runtimeCfg.endpointsByName[v.GetName()]; exists {
			return nil, fmt.Errorf("duplicate endpoint name: %s", v.GetName())
		}
		if _, exists := runtimeCfg.endpointsByID[v.GetID()]; exists {
			return nil, fmt.Errorf("duplicate endpoint id: %d", v.GetID())
		}
		runtimeCfg.endpointsByName[v.GetName()] = v
		runtimeCfg.endpointsByID[v.GetID()] = v
	}
	for _, v := range config.GetDataConnectors() {
		if _, exists := runtimeCfg.dataConnectorsByName[v.GetName()]; exists {
			return nil, fmt.Errorf("duplicate data connector name: %s", v.GetName())
		}
		if _, exists := runtimeCfg.dataConnectorsByID[v.GetID()]; exists {
			return nil, fmt.Errorf("duplicate data connector id: %d", v.GetID())
		}
		runtimeCfg.dataConnectorsByID[v.GetID()] = v
		runtimeCfg.dataConnectorsByName[v.GetName()] = v
		if temporalConnector, ok := v.(*TemporalDataConnectorConfig); ok {
			if temporalConnector.Address == "" || temporalConnector.Namespace == "" {
				return nil, fmt.Errorf("Temporal data connector %q requires address and namespace", temporalConnector.Name)
			}
			if temporalConnector.WorkerStopTimeout < 0 {
				return nil, fmt.Errorf("Temporal data connector %q workerStopTimeout must not be negative", temporalConnector.Name)
			}
			if (temporalConnector.TLSCertFile == "") != (temporalConnector.TLSKeyFile == "") {
				return nil, fmt.Errorf("Temporal data connector %q requires both tlsCertFile and tlsKeyFile", temporalConnector.Name)
			}
			if (temporalConnector.TLSCAFile != "" || temporalConnector.TLSCertFile != "" || temporalConnector.TLSServerName != "") && !temporalConnector.TLSEnabled {
				return nil, fmt.Errorf("Temporal data connector %q requires tlsEnabled when TLS files or server name are configured", temporalConnector.Name)
			}
			switch temporalConnector.Implementation {
			case api.DataConnectorImplementationTemporalGo,
				api.DataConnectorImplementationTemporalPython,
				api.DataConnectorImplementationTemporalTypeScript:
			default:
				return nil, fmt.Errorf("Temporal data connector %q has unsupported implementation %q", temporalConnector.Name, temporalConnector.Implementation)
			}
		}
	}
	type temporalQueuePolicy struct {
		activities    int
		workflowTasks int
	}
	temporalQueuePolicies := make(map[struct {
		connectorID int
		taskQueue   string
	}]temporalQueuePolicy)
	for _, endpoint := range config.GetEndpoints() {
		if query, ok := endpoint.(*QueryEndpointConfig); ok {
			if err := ValidateQueryEndpoint(query, runtimeCfg.dataConnectorsByID[query.IdDataConnector]); err != nil {
				return nil, err
			}
		}
		if cronEndpoint, ok := endpoint.(*CronEndpointConfig); ok {
			connector := runtimeCfg.dataConnectorsByID[cronEndpoint.IdDataConnector]
			if connector == nil || connector.GetType() != api.DataConnectorTypeCron {
				return nil, fmt.Errorf("Cron endpoint %q requires a Cron data connector id=%d", cronEndpoint.Name, cronEndpoint.IdDataConnector)
			}
			if cronEndpoint.Timezone != "UTC" {
				return nil, fmt.Errorf("Cron endpoint %q requires timezone UTC", cronEndpoint.Name)
			}
		}
		temporalEndpoint, ok := endpoint.(*TemporalEndpointConfig)
		if !ok {
			continue
		}
		connector := runtimeCfg.dataConnectorsByID[temporalEndpoint.IdDataConnector]
		if connector == nil || connector.GetType() != api.DataConnectorTypeTemporal {
			return nil, fmt.Errorf("Temporal endpoint %q requires a Temporal data connector id=%d", temporalEndpoint.Name, temporalEndpoint.IdDataConnector)
		}
		if temporalEndpoint.TaskQueue == "" {
			return nil, fmt.Errorf("Temporal endpoint %q requires taskQueue", temporalEndpoint.Name)
		}
		if temporalEndpoint.TemporalExecutionType != api.Activity && temporalEndpoint.TemporalExecutionType != api.Workflow {
			return nil, fmt.Errorf("Temporal endpoint %q requires temporalExecutionType Activity or Workflow", temporalEndpoint.Name)
		}
		if temporalEndpoint.TemporalExecutionType == api.Activity && temporalEndpoint.ActivityStartToCloseTimeout < 1 {
			return nil, fmt.Errorf("Temporal endpoint %q requires activityStartToCloseTimeout", temporalEndpoint.Name)
		}
		policyKey := struct {
			connectorID int
			taskQueue   string
		}{temporalEndpoint.IdDataConnector, temporalEndpoint.TaskQueue}
		policy := temporalQueuePolicies[policyKey]
		switch temporalEndpoint.TemporalExecutionType {
		case api.Activity:
			if temporalEndpoint.MaxConcurrentActivities < 1 {
				return nil, fmt.Errorf("Temporal Activity endpoint %q requires maxConcurrentActivities", temporalEndpoint.Name)
			}
			if policy.activities != 0 && policy.activities != temporalEndpoint.MaxConcurrentActivities {
				return nil, fmt.Errorf("Temporal Task Queue %q has conflicting maxConcurrentActivities", temporalEndpoint.TaskQueue)
			}
			policy.activities = temporalEndpoint.MaxConcurrentActivities
		case api.Workflow:
			if temporalEndpoint.MaxConcurrentWorkflowTasks < 1 {
				return nil, fmt.Errorf("Temporal Workflow endpoint %q requires maxConcurrentWorkflowTasks", temporalEndpoint.Name)
			}
			if policy.workflowTasks != 0 && policy.workflowTasks != temporalEndpoint.MaxConcurrentWorkflowTasks {
				return nil, fmt.Errorf("Temporal Task Queue %q has conflicting maxConcurrentWorkflowTasks", temporalEndpoint.TaskQueue)
			}
			policy.workflowTasks = temporalEndpoint.MaxConcurrentWorkflowTasks
		}
		temporalQueuePolicies[policyKey] = policy
		if temporalEndpoint.MaximumAttempts < 1 {
			return nil, fmt.Errorf("Temporal endpoint %q requires maximumAttempts", temporalEndpoint.Name)
		}
		if temporalEndpoint.Schedule != "" {
			if temporalEndpoint.ScheduleID == "" || temporalEndpoint.Timezone == "" {
				return nil, fmt.Errorf("scheduled Temporal endpoint %q requires scheduleId and timezone", temporalEndpoint.Name)
			}
			if temporalEndpoint.Timezone != "UTC" {
				return nil, fmt.Errorf("scheduled Temporal endpoint %q requires timezone UTC", temporalEndpoint.Name)
			}
			if temporalEndpoint.OverlapPolicy == "" || temporalEndpoint.MissedRunPolicy == "" {
				return nil, fmt.Errorf("scheduled Temporal endpoint %q requires overlapPolicy and missedRunPolicy", temporalEndpoint.Name)
			}
		} else if temporalEndpoint.ScheduleID != "" ||
			(temporalEndpoint.Timezone != "" && temporalEndpoint.Timezone != "UTC") {
			return nil, fmt.Errorf("on-demand Temporal endpoint %q cannot configure scheduleId or timezone without schedule", temporalEndpoint.Name)
		}
	}
	for _, v := range config.GetPools() {
		if _, exists := runtimeCfg.poolByName[v.Name]; exists {
			return nil, fmt.Errorf("duplicate pool name: %s", v.Name)
		}
		runtimeCfg.poolByName[v.Name] = v
	}
	for _, v := range config.GetTypes() {
		if _, exists := runtimeCfg.typesByName[v.Name]; exists {
			return nil, fmt.Errorf("duplicate type name: %s", v.Name)
		}
		runtimeCfg.typesByName[v.Name] = v
	}
	orderedLinks := make(map[LinkID]struct{})
	for _, v := range config.GetLinks() {
		if err := v.Validate(); err != nil {
			return nil, fmt.Errorf("validate link error: %w", err)
		}
		if v.Order > 0 {
			if _, ok := runtimeCfg.streamsByID[v.From].(*SplitStreamConfig); !ok {
				return nil, fmt.Errorf("order is only supported on outgoing Split links: from=%d to=%d", v.From, v.To)
			}
			key := LinkID{From: v.From, To: v.Order}
			if _, exists := orderedLinks[key]; exists {
				return nil, fmt.Errorf("duplicate Split link order %d for stream %d", v.Order, v.From)
			}
			orderedLinks[key] = struct{}{}
		}
		id := LinkID{From: v.From, To: v.To}
		if _, exists := runtimeCfg.linksByID[id]; exists {
			return nil, fmt.Errorf("duplicate link from=%d to=%d", v.From, v.To)
		}
		runtimeCfg.linksByID[id] = v
	}
	runtimeCfg.generation = runtimeConfigGeneration.Add(1)
	return runtimeCfg, nil
}

func (cfg *RuntimeConfig) GetConfig() Config {
	return cfg.config
}

func (cfg *RuntimeConfig) GetStreamConfigByName(name string) StreamConfig {
	return cfg.streamsByName[name]
}

func (cfg *RuntimeConfig) GetDataConnectorByID(id int) DataConnectorConfig {
	return cfg.dataConnectorsByID[id]
}

func (cfg *RuntimeConfig) GetEndpointConfigByID(id int) EndpointConfig {
	return cfg.endpointsByID[id]
}

func (cfg *RuntimeConfig) GetEndpointConfigByName(name string) EndpointConfig {
	return cfg.endpointsByName[name]
}

func (cfg *RuntimeConfig) GetServiceConfigByName(name string) *ServiceConfig {
	return cfg.servicesByName[name]
}

func (cfg *RuntimeConfig) GetServiceConfigByID(id int) *ServiceConfig {
	return cfg.servicesByID[id]
}

func (cfg *RuntimeConfig) GetStreamConfigByID(id int) StreamConfig {
	return cfg.streamsByID[id]
}

func (cfg *RuntimeConfig) GetPoolByName(name string) *PoolConfig {
	return cfg.poolByName[name]
}

func (cfg *RuntimeConfig) GetTypeByName(name string) *TypeConfig {
	return cfg.typesByName[name]
}

func (cfg *RuntimeConfig) GetLink(from int, to int) *LinkConfig {
	return cfg.linksByID[LinkID{From: from, To: to}]
}

// Generation identifies this immutable snapshot within the current process.
func (cfg *RuntimeConfig) Generation() uint64 { return cfg.generation }
