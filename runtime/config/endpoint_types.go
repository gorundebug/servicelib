/*
 * Copyright (c) 2024 Sergey Alexeev
 * Email: sergeyalexeev@yahoo.com
 *
 *  Licensed under the MIT License. See the [LICENSE](https://opensource.org/licenses/MIT) file for details.
 */

package config

import "github.com/gorundebug/servicelib/api"

// EndpointConfig is the interface for all endpoint types.
type EndpointConfig interface {
	GetID() int
	GetName() string
	GetIdDataConnector() int
	GetTracingEnabled() bool
	Properties() Properties
}

// HttpEndpointConfig is the configuration for an HTTP endpoint.
type HttpEndpointConfig struct {
	ID                       int                `yaml:"id" mapstructure:"id" json:"id"`
	Name                     string             `yaml:"name" mapstructure:"name" json:"name"`
	IdDataConnector          int                `yaml:"idDataConnector" mapstructure:"idDataConnector" json:"idDataConnector"`
	TracingEnabled           bool               `yaml:"tracingEnabled,omitempty" mapstructure:"tracingEnabled" json:"tracingEnabled"`
	HttpMethodType           api.HTTPMethodType `yaml:"httpMethodType,omitempty" mapstructure:"httpMethodType" json:"httpMethodType"`
	Path                     string             `yaml:"path,omitempty" mapstructure:"path" json:"path"`
	FunctionName             string             `yaml:"functionName,omitempty" mapstructure:"functionName" json:"functionName"`
	FunctionPackage          string             `yaml:"functionPackage,omitempty" mapstructure:"functionPackage" json:"functionPackage"`
	PublicFunction           bool               `yaml:"publicFunction,omitempty" mapstructure:"publicFunction" json:"publicFunction"`
	FunctionDescription      string             `yaml:"functionDescription,omitempty" mapstructure:"functionDescription" json:"functionDescription"`
	FunctionInitializerGroup string             `yaml:"functionInitializerGroup,omitempty" mapstructure:"functionInitializerGroup" json:"functionInitializerGroup"`
	FunctionModule           string             `yaml:"functionModule,omitempty" mapstructure:"functionModule" json:"functionModule"`
	PropertyHolder           `yaml:"-" mapstructure:"-" json:"-"`
}

func (e *HttpEndpointConfig) GetID() int              { return e.ID }
func (e *HttpEndpointConfig) GetName() string         { return e.Name }
func (e *HttpEndpointConfig) GetIdDataConnector() int { return e.IdDataConnector }
func (e *HttpEndpointConfig) GetTracingEnabled() bool { return e.TracingEnabled }

// GrpcEndpointConfig is the configuration for a gRPC endpoint.
type GrpcEndpointConfig struct {
	ID                       int                `yaml:"id" mapstructure:"id" json:"id"`
	Name                     string             `yaml:"name" mapstructure:"name" json:"name"`
	GrpcMethodType           api.GrpcMethodType `yaml:"grpcMethodType,omitempty" mapstructure:"grpcMethodType" json:"grpcMethodType"`
	MethodName               string             `yaml:"methodName,omitempty" mapstructure:"methodName" json:"methodName"`
	FunctionName             string             `yaml:"functionName,omitempty" mapstructure:"functionName" json:"functionName"`
	FunctionPackage          string             `yaml:"functionPackage,omitempty" mapstructure:"functionPackage" json:"functionPackage"`
	PublicFunction           bool               `yaml:"publicFunction,omitempty" mapstructure:"publicFunction" json:"publicFunction"`
	FunctionDescription      string             `yaml:"functionDescription,omitempty" mapstructure:"functionDescription" json:"functionDescription"`
	FunctionInitializerGroup string             `yaml:"functionInitializerGroup,omitempty" mapstructure:"functionInitializerGroup" json:"functionInitializerGroup"`
	FunctionModule           string             `yaml:"functionModule,omitempty" mapstructure:"functionModule" json:"functionModule"`
	IdDataConnector          int                `yaml:"idDataConnector" mapstructure:"idDataConnector" json:"idDataConnector"`
	TracingEnabled           bool               `yaml:"tracingEnabled,omitempty" mapstructure:"tracingEnabled" json:"tracingEnabled"`
	PropertyHolder           `yaml:"-" mapstructure:"-" json:"-"`
}

func (e *GrpcEndpointConfig) GetID() int              { return e.ID }
func (e *GrpcEndpointConfig) GetName() string         { return e.Name }
func (e *GrpcEndpointConfig) GetIdDataConnector() int { return e.IdDataConnector }
func (e *GrpcEndpointConfig) GetTracingEnabled() bool { return e.TracingEnabled }

// KafkaEndpointConfig is the configuration for a Kafka endpoint.
type KafkaEndpointConfig struct {
	ID                       int    `yaml:"id" mapstructure:"id" json:"id"`
	Name                     string `yaml:"name" mapstructure:"name" json:"name"`
	IdDataConnector          int    `yaml:"idDataConnector" mapstructure:"idDataConnector" json:"idDataConnector"`
	Enabled                  bool   `yaml:"enabled" mapstructure:"enabled" json:"enabled"`
	TracingEnabled           bool   `yaml:"tracingEnabled,omitempty" mapstructure:"tracingEnabled" json:"tracingEnabled"`
	CreateTopic              bool   `yaml:"createTopic,omitempty" mapstructure:"createTopic" json:"createTopic"`
	Topic                    string `yaml:"topic,omitempty" mapstructure:"topic" json:"topic"`
	Partitions               int    `yaml:"partitions,omitempty" mapstructure:"partitions" json:"partitions"`
	ConsumerGroup            string `yaml:"consumerGroup,omitempty" mapstructure:"consumerGroup" json:"consumerGroup"`
	ReplicationFactor        int    `yaml:"replicationFactor,omitempty" mapstructure:"replicationFactor" json:"replicationFactor"`
	FunctionName             string `yaml:"functionName,omitempty" mapstructure:"functionName" json:"functionName"`
	FunctionPackage          string `yaml:"functionPackage,omitempty" mapstructure:"functionPackage" json:"functionPackage"`
	PublicFunction           bool   `yaml:"publicFunction,omitempty" mapstructure:"publicFunction" json:"publicFunction"`
	FunctionDescription      string `yaml:"functionDescription,omitempty" mapstructure:"functionDescription" json:"functionDescription"`
	FunctionInitializerGroup string `yaml:"functionInitializerGroup,omitempty" mapstructure:"functionInitializerGroup" json:"functionInitializerGroup"`
	FunctionModule           string `yaml:"functionModule,omitempty" mapstructure:"functionModule" json:"functionModule"`
	PropertyHolder           `yaml:"-" mapstructure:"-" json:"-"`
}

func (e *KafkaEndpointConfig) GetID() int              { return e.ID }
func (e *KafkaEndpointConfig) GetName() string         { return e.Name }
func (e *KafkaEndpointConfig) GetIdDataConnector() int { return e.IdDataConnector }
func (e *KafkaEndpointConfig) GetTracingEnabled() bool { return e.TracingEnabled }

// CronEndpointConfig is one concrete local cron item.
type CronEndpointConfig struct {
	ID                       int                         `yaml:"id" mapstructure:"id" json:"id"`
	Name                     string                      `yaml:"name" mapstructure:"name" json:"name"`
	IdDataConnector          int                         `yaml:"idDataConnector" mapstructure:"idDataConnector" json:"idDataConnector"`
	Enabled                  bool                        `yaml:"enabled" mapstructure:"enabled" json:"enabled"`
	TracingEnabled           bool                        `yaml:"tracingEnabled,omitempty" mapstructure:"tracingEnabled" json:"tracingEnabled"`
	Schedule                 string                      `yaml:"schedule" mapstructure:"schedule" json:"schedule"`
	Timezone                 string                      `yaml:"timezone" mapstructure:"timezone" json:"timezone"`
	OverlapPolicy            api.ScheduleOverlapPolicy   `yaml:"overlapPolicy" mapstructure:"overlapPolicy" json:"overlapPolicy"`
	MissedRunPolicy          api.ScheduleMissedRunPolicy `yaml:"missedRunPolicy" mapstructure:"missedRunPolicy" json:"missedRunPolicy"`
	FunctionName             string                      `yaml:"functionName,omitempty" mapstructure:"functionName" json:"functionName"`
	FunctionPackage          string                      `yaml:"functionPackage,omitempty" mapstructure:"functionPackage" json:"functionPackage"`
	PublicFunction           bool                        `yaml:"publicFunction,omitempty" mapstructure:"publicFunction" json:"publicFunction"`
	FunctionDescription      string                      `yaml:"functionDescription,omitempty" mapstructure:"functionDescription" json:"functionDescription"`
	FunctionInitializerGroup string                      `yaml:"functionInitializerGroup,omitempty" mapstructure:"functionInitializerGroup" json:"functionInitializerGroup"`
	FunctionModule           string                      `yaml:"functionModule,omitempty" mapstructure:"functionModule" json:"functionModule"`
	PropertyHolder           `yaml:"-" mapstructure:"-" json:"-"`
}

func (e *CronEndpointConfig) GetID() int              { return e.ID }
func (e *CronEndpointConfig) GetName() string         { return e.Name }
func (e *CronEndpointConfig) GetIdDataConnector() int { return e.IdDataConnector }
func (e *CronEndpointConfig) GetTracingEnabled() bool { return e.TracingEnabled }

// TemporalEndpointConfig is one typed durable job contract and optionally one
// Temporal Schedule. It does not own the connector or cache its mutable config.
type TemporalEndpointConfig struct {
	ID                          int                         `yaml:"id" mapstructure:"id" json:"id"`
	Name                        string                      `yaml:"name" mapstructure:"name" json:"name"`
	IdDataConnector             int                         `yaml:"idDataConnector" mapstructure:"idDataConnector" json:"idDataConnector"`
	Enabled                     bool                        `yaml:"enabled" mapstructure:"enabled" json:"enabled"`
	TracingEnabled              bool                        `yaml:"tracingEnabled,omitempty" mapstructure:"tracingEnabled" json:"tracingEnabled"`
	TaskQueue                   string                      `yaml:"taskQueue" mapstructure:"taskQueue" json:"taskQueue"`
	TemporalExecutionType       api.TemporalExecutionType   `yaml:"temporalExecutionType" mapstructure:"temporalExecutionType" json:"temporalExecutionType"`
	MaxConcurrentActivities     int                         `yaml:"maxConcurrentActivities,omitempty" mapstructure:"maxConcurrentActivities" json:"maxConcurrentActivities"`
	MaxConcurrentWorkflowTasks  int                         `yaml:"maxConcurrentWorkflowTasks,omitempty" mapstructure:"maxConcurrentWorkflowTasks" json:"maxConcurrentWorkflowTasks"`
	Schedule                    string                      `yaml:"schedule,omitempty" mapstructure:"schedule" json:"schedule"`
	ScheduleID                  string                      `yaml:"scheduleId,omitempty" mapstructure:"scheduleId" json:"scheduleId"`
	Timezone                    string                      `yaml:"timezone,omitempty" mapstructure:"timezone" json:"timezone"`
	OverlapPolicy               api.ScheduleOverlapPolicy   `yaml:"overlapPolicy,omitempty" mapstructure:"overlapPolicy" json:"overlapPolicy"`
	MissedRunPolicy             api.ScheduleMissedRunPolicy `yaml:"missedRunPolicy,omitempty" mapstructure:"missedRunPolicy" json:"missedRunPolicy"`
	WorkflowExecutionTimeout    int                         `yaml:"workflowExecutionTimeout,omitempty" mapstructure:"workflowExecutionTimeout" json:"workflowExecutionTimeout"`
	ActivityStartToCloseTimeout int                         `yaml:"activityStartToCloseTimeout" mapstructure:"activityStartToCloseTimeout" json:"activityStartToCloseTimeout"`
	ActivityHeartbeatTimeout    int                         `yaml:"activityHeartbeatTimeout,omitempty" mapstructure:"activityHeartbeatTimeout" json:"activityHeartbeatTimeout"`
	MaximumAttempts             int                         `yaml:"maximumAttempts" mapstructure:"maximumAttempts" json:"maximumAttempts"`
	FunctionName                string                      `yaml:"functionName,omitempty" mapstructure:"functionName" json:"functionName"`
	FunctionPackage             string                      `yaml:"functionPackage,omitempty" mapstructure:"functionPackage" json:"functionPackage"`
	PublicFunction              bool                        `yaml:"publicFunction,omitempty" mapstructure:"publicFunction" json:"publicFunction"`
	FunctionDescription         string                      `yaml:"functionDescription,omitempty" mapstructure:"functionDescription" json:"functionDescription"`
	FunctionInitializerGroup    string                      `yaml:"functionInitializerGroup,omitempty" mapstructure:"functionInitializerGroup" json:"functionInitializerGroup"`
	FunctionModule              string                      `yaml:"functionModule,omitempty" mapstructure:"functionModule" json:"functionModule"`
	PropertyHolder              `yaml:"-" mapstructure:"-" json:"-"`
}

func (e *TemporalEndpointConfig) GetID() int              { return e.ID }
func (e *TemporalEndpointConfig) GetName() string         { return e.Name }
func (e *TemporalEndpointConfig) GetIdDataConnector() int { return e.IdDataConnector }

// Activities only inherit the caller's tracing decision. This shared config
// field belongs to Workflow entrypoints, never to an Activity sampling policy.
func (e *TemporalEndpointConfig) GetTracingEnabled() bool {
	return e.TemporalExecutionType == api.Workflow && e.TracingEnabled
}

// CustomEndpointConfig is the configuration for a custom endpoint.
type CustomEndpointConfig struct {
	Enabled                  bool   `yaml:"enabled" mapstructure:"enabled" json:"enabled"`
	ID                       int    `yaml:"id" mapstructure:"id" json:"id"`
	Name                     string `yaml:"name" mapstructure:"name" json:"name"`
	IdDataConnector          int    `yaml:"idDataConnector" mapstructure:"idDataConnector" json:"idDataConnector"`
	TracingEnabled           bool   `yaml:"tracingEnabled,omitempty" mapstructure:"tracingEnabled" json:"tracingEnabled"`
	FunctionName             string `yaml:"functionName,omitempty" mapstructure:"functionName" json:"functionName"`
	FunctionPackage          string `yaml:"functionPackage,omitempty" mapstructure:"functionPackage" json:"functionPackage"`
	PublicFunction           bool   `yaml:"publicFunction,omitempty" mapstructure:"publicFunction" json:"publicFunction"`
	FunctionDescription      string `yaml:"functionDescription,omitempty" mapstructure:"functionDescription" json:"functionDescription"`
	FunctionInitializerGroup string `yaml:"functionInitializerGroup,omitempty" mapstructure:"functionInitializerGroup" json:"functionInitializerGroup"`
	FunctionModule           string `yaml:"functionModule,omitempty" mapstructure:"functionModule" json:"functionModule"`
	PropertyHolder           `yaml:"-" mapstructure:"-" json:"-"`
}

func (e *CustomEndpointConfig) GetID() int              { return e.ID }
func (e *CustomEndpointConfig) GetName() string         { return e.Name }
func (e *CustomEndpointConfig) GetIdDataConnector() int { return e.IdDataConnector }
func (e *CustomEndpointConfig) GetTracingEnabled() bool { return e.TracingEnabled }
