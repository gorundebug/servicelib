package config

import (
	"fmt"
	"github.com/gorundebug/servicelib/api"
)

// PostgreSQLBunDataConnectorConfig selects Bun, not an interchangeable library.
// ConnectionString is runtime configuration and may be supplied through env.
type PostgreSQLBunDataConnectorConfig struct {
	ID                 int    `yaml:"id" mapstructure:"id" json:"id"`
	Name               string `yaml:"name" mapstructure:"name" json:"name"`
	ConnectionString   string `yaml:"connectionString" mapstructure:"connectionString" json:"connectionString"`
	ConnectionsCount   int    `yaml:"connectionsCount" mapstructure:"connectionsCount" json:"connectionsCount"`
	ConnectTimeoutMs   int    `yaml:"connectTimeoutMs" mapstructure:"connectTimeoutMs" json:"connectTimeoutMs"`
	OperationTimeoutMs int    `yaml:"operationTimeoutMs" mapstructure:"operationTimeoutMs" json:"operationTimeoutMs"`
	PropertyHolder     `yaml:"-" mapstructure:"-" json:"-"`
}

func (c *PostgreSQLBunDataConnectorConfig) GetID() int      { return c.ID }
func (c *PostgreSQLBunDataConnectorConfig) GetName() string { return c.Name }
func (c *PostgreSQLBunDataConnectorConfig) GetType() api.DataConnectorType {
	return api.DataConnectorTypePostgreSQLBun
}
func (c *PostgreSQLBunDataConnectorConfig) GetImplementation() api.DataConnectorImplementation {
	return "go/bun"
}

// QueryEndpointConfig carries a storage operation, not a source/sink direction.
type QueryEndpointConfig struct {
	ID                       int                        `yaml:"id" mapstructure:"id" json:"id"`
	Name                     string                     `yaml:"name" mapstructure:"name" json:"name"`
	IdDataConnector          int                        `yaml:"idDataConnector" mapstructure:"idDataConnector" json:"idDataConnector"`
	Enabled                  bool                       `yaml:"enabled" mapstructure:"enabled" json:"enabled"`
	TracingEnabled           bool                       `yaml:"tracingEnabled" mapstructure:"tracingEnabled" json:"tracingEnabled"`
	QueryOperation           api.EndpointQueryOperation `yaml:"queryOperation" mapstructure:"queryOperation" json:"queryOperation"`
	SQLFile                  string                     `yaml:"sqlFile,omitempty" mapstructure:"sqlFile" json:"sqlFile"`
	FetchSize                int                        `yaml:"fetchSize" mapstructure:"fetchSize" json:"fetchSize"`
	Bucket                   string                     `yaml:"bucket,omitempty" mapstructure:"bucket" json:"bucket"`
	FunctionName             string                     `yaml:"functionName" mapstructure:"functionName" json:"functionName"`
	FunctionPackage          string                     `yaml:"functionPackage,omitempty" mapstructure:"functionPackage" json:"functionPackage"`
	FunctionModule           string                     `yaml:"functionModule,omitempty" mapstructure:"functionModule" json:"functionModule"`
	FunctionDescription      string                     `yaml:"functionDescription,omitempty" mapstructure:"functionDescription" json:"functionDescription"`
	FunctionInitializerGroup string                     `yaml:"functionInitializerGroup,omitempty" mapstructure:"functionInitializerGroup" json:"functionInitializerGroup"`
	PublicFunction           bool                       `yaml:"publicFunction,omitempty" mapstructure:"publicFunction" json:"publicFunction"`
	PropertyHolder           `yaml:"-" mapstructure:"-" json:"-"`
}

func (c *QueryEndpointConfig) GetID() int              { return c.ID }
func (c *QueryEndpointConfig) GetName() string         { return c.Name }
func (c *QueryEndpointConfig) GetIdDataConnector() int { return c.IdDataConnector }
func (c *QueryEndpointConfig) GetTracingEnabled() bool { return c.TracingEnabled }

// S3AWSDataConnectorConfig contains non-secret transport settings only.
// AWS credentials are resolved by the official runtime provider chain.
type S3AWSDataConnectorConfig struct {
	ID             int    `yaml:"id" mapstructure:"id" json:"id"`
	Name           string `yaml:"name" mapstructure:"name" json:"name"`
	Region         string `yaml:"region" mapstructure:"region" json:"region"`
	Address        string `yaml:"address" mapstructure:"address" json:"address"`
	ForcePathStyle bool   `yaml:"forcePathStyle" mapstructure:"forcePathStyle" json:"forcePathStyle"`
	PropertyHolder `yaml:"-" mapstructure:"-" json:"-"`
}

func (c *S3AWSDataConnectorConfig) GetID() int                     { return c.ID }
func (c *S3AWSDataConnectorConfig) GetName() string                { return c.Name }
func (c *S3AWSDataConnectorConfig) GetType() api.DataConnectorType { return api.DataConnectorTypeS3AWS }
func (c *S3AWSDataConnectorConfig) GetImplementation() api.DataConnectorImplementation {
	return "go/aws"
}

// ValidateQueryEndpoint binds operation semantics to the selected native connector.
func ValidateQueryEndpoint(endpoint *QueryEndpointConfig, connector DataConnectorConfig) error {
	if connector == nil {
		return fmt.Errorf("Query endpoint %q references a missing connector", endpoint.Name)
	}
	valid := false
	switch connector.GetType() {
	case api.DataConnectorTypePostgreSQLBun:
		valid = endpoint.QueryOperation == "Rows" || endpoint.QueryOperation == "Execute"
	case api.DataConnectorTypeS3AWS:
		switch endpoint.QueryOperation {
		case "GetObject", "HeadObject", "ListObjects", "PutObject", "DeleteObject":
			valid = true
		}
	}
	if !valid {
		return fmt.Errorf("Query endpoint %q operation %q is not supported by connector %q", endpoint.Name, endpoint.QueryOperation, connector.GetName())
	}
	return nil
}
