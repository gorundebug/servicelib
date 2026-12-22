// YAML wire wrappers retain inline semantics without exposing raw properties.
package config

func (c *PostgreSQLBunDataConnectorConfig) UnmarshalYAML(unmarshal func(any) error) error {
	type fields PostgreSQLBunDataConnectorConfig
	wire := struct {
		*fields `yaml:",inline"`
		Extra   map[string]any `yaml:",inline"`
	}{fields: (*fields)(c)}
	if err := unmarshal(&wire); err != nil {
		return err
	}
	c.setPropertyValues(wire.Extra)
	return nil
}
func (c PostgreSQLBunDataConnectorConfig) MarshalYAML() (any, error) {
	type fields PostgreSQLBunDataConnectorConfig
	return EncodeConfigurationYAML(fields(c), c.Properties())
}

func (c *QueryEndpointConfig) UnmarshalYAML(unmarshal func(any) error) error {
	type fields QueryEndpointConfig
	wire := struct {
		*fields `yaml:",inline"`
		Extra   map[string]any `yaml:",inline"`
	}{fields: (*fields)(c)}
	if err := unmarshal(&wire); err != nil {
		return err
	}
	c.setPropertyValues(wire.Extra)
	return nil
}
func (c QueryEndpointConfig) MarshalYAML() (any, error) {
	type fields QueryEndpointConfig
	return EncodeConfigurationYAML(fields(c), c.Properties())
}

func (c *S3AWSDataConnectorConfig) UnmarshalYAML(unmarshal func(any) error) error {
	type fields S3AWSDataConnectorConfig
	wire := struct {
		*fields `yaml:",inline"`
		Extra   map[string]any `yaml:",inline"`
	}{fields: (*fields)(c)}
	if err := unmarshal(&wire); err != nil {
		return err
	}
	c.setPropertyValues(wire.Extra)
	return nil
}
func (c S3AWSDataConnectorConfig) MarshalYAML() (any, error) {
	type fields S3AWSDataConnectorConfig
	return EncodeConfigurationYAML(fields(c), c.Properties())
}

func (c *PoolConfig) UnmarshalYAML(unmarshal func(any) error) error {
	type fields PoolConfig
	wire := struct {
		*fields `yaml:",inline"`
		Extra   map[string]any `yaml:",inline"`
	}{fields: (*fields)(c)}
	if err := unmarshal(&wire); err != nil {
		return err
	}
	c.setPropertyValues(wire.Extra)
	return nil
}
func (c PoolConfig) MarshalYAML() (any, error) {
	type fields PoolConfig
	return EncodeConfigurationYAML(fields(c), c.Properties())
}

func (c *ModuleConfig) UnmarshalYAML(unmarshal func(any) error) error {
	type fields ModuleConfig
	wire := struct {
		*fields `yaml:",inline"`
		Extra   map[string]any `yaml:",inline"`
	}{fields: (*fields)(c)}
	if err := unmarshal(&wire); err != nil {
		return err
	}
	c.setPropertyValues(wire.Extra)
	return nil
}
func (c ModuleConfig) MarshalYAML() (any, error) {
	type fields ModuleConfig
	return EncodeConfigurationYAML(fields(c), c.Properties())
}

func (c *ServiceConfig) UnmarshalYAML(unmarshal func(any) error) error {
	type fields ServiceConfig
	wire := struct {
		*fields `yaml:",inline"`
		Extra   map[string]any `yaml:",inline"`
	}{fields: (*fields)(c)}
	if err := unmarshal(&wire); err != nil {
		return err
	}
	c.setPropertyValues(wire.Extra)
	return nil
}
func (c ServiceConfig) MarshalYAML() (any, error) {
	type fields ServiceConfig
	return EncodeConfigurationYAML(fields(c), c.Properties())
}

func (c *HttpEndpointConfig) UnmarshalYAML(unmarshal func(any) error) error {
	type fields HttpEndpointConfig
	wire := struct {
		*fields `yaml:",inline"`
		Extra   map[string]any `yaml:",inline"`
	}{fields: (*fields)(c)}
	if err := unmarshal(&wire); err != nil {
		return err
	}
	c.setPropertyValues(wire.Extra)
	return nil
}
func (c HttpEndpointConfig) MarshalYAML() (any, error) {
	type fields HttpEndpointConfig
	return EncodeConfigurationYAML(fields(c), c.Properties())
}

func (c *GrpcEndpointConfig) UnmarshalYAML(unmarshal func(any) error) error {
	type fields GrpcEndpointConfig
	wire := struct {
		*fields `yaml:",inline"`
		Extra   map[string]any `yaml:",inline"`
	}{fields: (*fields)(c)}
	if err := unmarshal(&wire); err != nil {
		return err
	}
	c.setPropertyValues(wire.Extra)
	return nil
}
func (c GrpcEndpointConfig) MarshalYAML() (any, error) {
	type fields GrpcEndpointConfig
	return EncodeConfigurationYAML(fields(c), c.Properties())
}

func (c *KafkaEndpointConfig) UnmarshalYAML(unmarshal func(any) error) error {
	type fields KafkaEndpointConfig
	wire := struct {
		*fields `yaml:",inline"`
		Extra   map[string]any `yaml:",inline"`
	}{fields: (*fields)(c)}
	if err := unmarshal(&wire); err != nil {
		return err
	}
	c.setPropertyValues(wire.Extra)
	return nil
}
func (c KafkaEndpointConfig) MarshalYAML() (any, error) {
	type fields KafkaEndpointConfig
	return EncodeConfigurationYAML(fields(c), c.Properties())
}

func (c *CronEndpointConfig) UnmarshalYAML(unmarshal func(any) error) error {
	type fields CronEndpointConfig
	wire := struct {
		*fields `yaml:",inline"`
		Extra   map[string]any `yaml:",inline"`
	}{fields: (*fields)(c)}
	if err := unmarshal(&wire); err != nil {
		return err
	}
	c.setPropertyValues(wire.Extra)
	return nil
}
func (c CronEndpointConfig) MarshalYAML() (any, error) {
	type fields CronEndpointConfig
	return EncodeConfigurationYAML(fields(c), c.Properties())
}

func (c *TemporalEndpointConfig) UnmarshalYAML(unmarshal func(any) error) error {
	type fields TemporalEndpointConfig
	wire := struct {
		*fields `yaml:",inline"`
		Extra   map[string]any `yaml:",inline"`
	}{fields: (*fields)(c)}
	if err := unmarshal(&wire); err != nil {
		return err
	}
	c.setPropertyValues(wire.Extra)
	return nil
}
func (c TemporalEndpointConfig) MarshalYAML() (any, error) {
	type fields TemporalEndpointConfig
	return EncodeConfigurationYAML(fields(c), c.Properties())
}

func (c *CustomEndpointConfig) UnmarshalYAML(unmarshal func(any) error) error {
	type fields CustomEndpointConfig
	wire := struct {
		*fields `yaml:",inline"`
		Extra   map[string]any `yaml:",inline"`
	}{fields: (*fields)(c)}
	if err := unmarshal(&wire); err != nil {
		return err
	}
	c.setPropertyValues(wire.Extra)
	return nil
}
func (c CustomEndpointConfig) MarshalYAML() (any, error) {
	type fields CustomEndpointConfig
	return EncodeConfigurationYAML(fields(c), c.Properties())
}

func (c *LinkConfig) UnmarshalYAML(unmarshal func(any) error) error {
	type fields LinkConfig
	wire := struct {
		*fields `yaml:",inline"`
		Extra   map[string]any `yaml:",inline"`
	}{fields: (*fields)(c)}
	if err := unmarshal(&wire); err != nil {
		return err
	}
	c.setPropertyValues(wire.Extra)
	return nil
}
func (c LinkConfig) MarshalYAML() (any, error) {
	type fields LinkConfig
	return EncodeConfigurationYAML(fields(c), c.Properties())
}

func (c *NATSDataConnectorConfig) UnmarshalYAML(unmarshal func(any) error) error {
	type fields NATSDataConnectorConfig
	wire := struct {
		*fields `yaml:",inline"`
		Extra   map[string]any `yaml:",inline"`
	}{fields: (*fields)(c)}
	if err := unmarshal(&wire); err != nil {
		return err
	}
	c.setPropertyValues(wire.Extra)
	return nil
}
func (c NATSDataConnectorConfig) MarshalYAML() (any, error) {
	type fields NATSDataConnectorConfig
	return EncodeConfigurationYAML(fields(c), c.Properties())
}

func (c *NATSEndpointConfig) UnmarshalYAML(unmarshal func(any) error) error {
	type fields NATSEndpointConfig
	wire := struct {
		*fields `yaml:",inline"`
		Extra   map[string]any `yaml:",inline"`
	}{fields: (*fields)(c)}
	if err := unmarshal(&wire); err != nil {
		return err
	}
	c.setPropertyValues(wire.Extra)
	return nil
}
func (c NATSEndpointConfig) MarshalYAML() (any, error) {
	type fields NATSEndpointConfig
	return EncodeConfigurationYAML(fields(c), c.Properties())
}

func (c *InputStreamConfig) UnmarshalYAML(unmarshal func(any) error) error {
	type fields InputStreamConfig
	wire := struct {
		*fields `yaml:",inline"`
		Extra   map[string]any `yaml:",inline"`
	}{fields: (*fields)(c)}
	if err := unmarshal(&wire); err != nil {
		return err
	}
	c.setPropertyValues(wire.Extra)
	return nil
}
func (c InputStreamConfig) MarshalYAML() (any, error) {
	type fields InputStreamConfig
	return EncodeConfigurationYAML(fields(c), c.Properties())
}

func (c *MapStreamConfig) UnmarshalYAML(unmarshal func(any) error) error {
	type fields MapStreamConfig
	wire := struct {
		*fields `yaml:",inline"`
		Extra   map[string]any `yaml:",inline"`
	}{fields: (*fields)(c)}
	if err := unmarshal(&wire); err != nil {
		return err
	}
	c.setPropertyValues(wire.Extra)
	return nil
}
func (c MapStreamConfig) MarshalYAML() (any, error) {
	type fields MapStreamConfig
	return EncodeConfigurationYAML(fields(c), c.Properties())
}

func (c *FilterStreamConfig) UnmarshalYAML(unmarshal func(any) error) error {
	type fields FilterStreamConfig
	wire := struct {
		*fields `yaml:",inline"`
		Extra   map[string]any `yaml:",inline"`
	}{fields: (*fields)(c)}
	if err := unmarshal(&wire); err != nil {
		return err
	}
	c.setPropertyValues(wire.Extra)
	return nil
}
func (c FilterStreamConfig) MarshalYAML() (any, error) {
	type fields FilterStreamConfig
	return EncodeConfigurationYAML(fields(c), c.Properties())
}

func (c *JoinStreamConfig) UnmarshalYAML(unmarshal func(any) error) error {
	type fields JoinStreamConfig
	wire := struct {
		*fields `yaml:",inline"`
		Extra   map[string]any `yaml:",inline"`
	}{fields: (*fields)(c)}
	if err := unmarshal(&wire); err != nil {
		return err
	}
	c.setPropertyValues(wire.Extra)
	return nil
}
func (c JoinStreamConfig) MarshalYAML() (any, error) {
	type fields JoinStreamConfig
	return EncodeConfigurationYAML(fields(c), c.Properties())
}

func (c *MultiJoinStreamConfig) UnmarshalYAML(unmarshal func(any) error) error {
	type fields MultiJoinStreamConfig
	wire := struct {
		*fields `yaml:",inline"`
		Extra   map[string]any `yaml:",inline"`
	}{fields: (*fields)(c)}
	if err := unmarshal(&wire); err != nil {
		return err
	}
	c.setPropertyValues(wire.Extra)
	return nil
}
func (c MultiJoinStreamConfig) MarshalYAML() (any, error) {
	type fields MultiJoinStreamConfig
	return EncodeConfigurationYAML(fields(c), c.Properties())
}

func (c *ProcessStreamConfig) UnmarshalYAML(unmarshal func(any) error) error {
	type fields ProcessStreamConfig
	wire := struct {
		*fields `yaml:",inline"`
		Extra   map[string]any `yaml:",inline"`
	}{fields: (*fields)(c)}
	if err := unmarshal(&wire); err != nil {
		return err
	}
	c.setPropertyValues(wire.Extra)
	return nil
}
func (c ProcessStreamConfig) MarshalYAML() (any, error) {
	type fields ProcessStreamConfig
	return EncodeConfigurationYAML(fields(c), c.Properties())
}

func (c *DelayStreamConfig) UnmarshalYAML(unmarshal func(any) error) error {
	type fields DelayStreamConfig
	wire := struct {
		*fields `yaml:",inline"`
		Extra   map[string]any `yaml:",inline"`
	}{fields: (*fields)(c)}
	if err := unmarshal(&wire); err != nil {
		return err
	}
	c.setPropertyValues(wire.Extra)
	return nil
}
func (c DelayStreamConfig) MarshalYAML() (any, error) {
	type fields DelayStreamConfig
	return EncodeConfigurationYAML(fields(c), c.Properties())
}

func (c *FlatMapStreamConfig) UnmarshalYAML(unmarshal func(any) error) error {
	type fields FlatMapStreamConfig
	wire := struct {
		*fields `yaml:",inline"`
		Extra   map[string]any `yaml:",inline"`
	}{fields: (*fields)(c)}
	if err := unmarshal(&wire); err != nil {
		return err
	}
	c.setPropertyValues(wire.Extra)
	return nil
}
func (c FlatMapStreamConfig) MarshalYAML() (any, error) {
	type fields FlatMapStreamConfig
	return EncodeConfigurationYAML(fields(c), c.Properties())
}

func (c *FlatMapIterableStreamConfig) UnmarshalYAML(unmarshal func(any) error) error {
	type fields FlatMapIterableStreamConfig
	wire := struct {
		*fields `yaml:",inline"`
		Extra   map[string]any `yaml:",inline"`
	}{fields: (*fields)(c)}
	if err := unmarshal(&wire); err != nil {
		return err
	}
	c.setPropertyValues(wire.Extra)
	return nil
}
func (c FlatMapIterableStreamConfig) MarshalYAML() (any, error) {
	type fields FlatMapIterableStreamConfig
	return EncodeConfigurationYAML(fields(c), c.Properties())
}

func (c *ConvertStreamConfig) UnmarshalYAML(unmarshal func(any) error) error {
	type fields ConvertStreamConfig
	wire := struct {
		*fields `yaml:",inline"`
		Extra   map[string]any `yaml:",inline"`
	}{fields: (*fields)(c)}
	if err := unmarshal(&wire); err != nil {
		return err
	}
	c.setPropertyValues(wire.Extra)
	return nil
}
func (c ConvertStreamConfig) MarshalYAML() (any, error) {
	type fields ConvertStreamConfig
	return EncodeConfigurationYAML(fields(c), c.Properties())
}

func (c *KeyByStreamConfig) UnmarshalYAML(unmarshal func(any) error) error {
	type fields KeyByStreamConfig
	wire := struct {
		*fields `yaml:",inline"`
		Extra   map[string]any `yaml:",inline"`
	}{fields: (*fields)(c)}
	if err := unmarshal(&wire); err != nil {
		return err
	}
	c.setPropertyValues(wire.Extra)
	return nil
}
func (c KeyByStreamConfig) MarshalYAML() (any, error) {
	type fields KeyByStreamConfig
	return EncodeConfigurationYAML(fields(c), c.Properties())
}

func (c *MergeStreamConfig) UnmarshalYAML(unmarshal func(any) error) error {
	type fields MergeStreamConfig
	wire := struct {
		*fields `yaml:",inline"`
		Extra   map[string]any `yaml:",inline"`
	}{fields: (*fields)(c)}
	if err := unmarshal(&wire); err != nil {
		return err
	}
	c.setPropertyValues(wire.Extra)
	return nil
}
func (c MergeStreamConfig) MarshalYAML() (any, error) {
	type fields MergeStreamConfig
	return EncodeConfigurationYAML(fields(c), c.Properties())
}

func (c *SplitStreamConfig) UnmarshalYAML(unmarshal func(any) error) error {
	type fields SplitStreamConfig
	wire := struct {
		*fields `yaml:",inline"`
		Extra   map[string]any `yaml:",inline"`
	}{fields: (*fields)(c)}
	if err := unmarshal(&wire); err != nil {
		return err
	}
	c.setPropertyValues(wire.Extra)
	return nil
}
func (c SplitStreamConfig) MarshalYAML() (any, error) {
	type fields SplitStreamConfig
	return EncodeConfigurationYAML(fields(c), c.Properties())
}

func (c *CaseStreamConfig) UnmarshalYAML(unmarshal func(any) error) error {
	type fields CaseStreamConfig
	wire := struct {
		*fields `yaml:",inline"`
		Extra   map[string]any `yaml:",inline"`
	}{fields: (*fields)(c)}
	if err := unmarshal(&wire); err != nil {
		return err
	}
	c.setPropertyValues(wire.Extra)
	return nil
}
func (c CaseStreamConfig) MarshalYAML() (any, error) {
	type fields CaseStreamConfig
	return EncodeConfigurationYAML(fields(c), c.Properties())
}

func (c *SinkStreamConfig) UnmarshalYAML(unmarshal func(any) error) error {
	type fields SinkStreamConfig
	wire := struct {
		*fields `yaml:",inline"`
		Extra   map[string]any `yaml:",inline"`
	}{fields: (*fields)(c)}
	if err := unmarshal(&wire); err != nil {
		return err
	}
	c.setPropertyValues(wire.Extra)
	return nil
}
func (c SinkStreamConfig) MarshalYAML() (any, error) {
	type fields SinkStreamConfig
	return EncodeConfigurationYAML(fields(c), c.Properties())
}

func (c *QueryStreamConfig) UnmarshalYAML(unmarshal func(any) error) error {
	type fields QueryStreamConfig
	wire := struct {
		*fields `yaml:",inline"`
		Extra   map[string]any `yaml:",inline"`
	}{fields: (*fields)(c)}
	if err := unmarshal(&wire); err != nil {
		return err
	}
	c.setPropertyValues(wire.Extra)
	return nil
}
func (c QueryStreamConfig) MarshalYAML() (any, error) {
	type fields QueryStreamConfig
	return EncodeConfigurationYAML(fields(c), c.Properties())
}

func (c *CycleLinkStreamConfig) UnmarshalYAML(unmarshal func(any) error) error {
	type fields CycleLinkStreamConfig
	wire := struct {
		*fields `yaml:",inline"`
		Extra   map[string]any `yaml:",inline"`
	}{fields: (*fields)(c)}
	if err := unmarshal(&wire); err != nil {
		return err
	}
	c.setPropertyValues(wire.Extra)
	return nil
}
func (c CycleLinkStreamConfig) MarshalYAML() (any, error) {
	type fields CycleLinkStreamConfig
	return EncodeConfigurationYAML(fields(c), c.Properties())
}

func (c *WhenStreamConfig) UnmarshalYAML(unmarshal func(any) error) error {
	type fields WhenStreamConfig
	wire := struct {
		*fields `yaml:",inline"`
		Extra   map[string]any `yaml:",inline"`
	}{fields: (*fields)(c)}
	if err := unmarshal(&wire); err != nil {
		return err
	}
	c.setPropertyValues(wire.Extra)
	return nil
}
func (c WhenStreamConfig) MarshalYAML() (any, error) {
	type fields WhenStreamConfig
	return EncodeConfigurationYAML(fields(c), c.Properties())
}

func (c *SubStreamConfig) UnmarshalYAML(unmarshal func(any) error) error {
	type fields SubStreamConfig
	wire := struct {
		*fields `yaml:",inline"`
		Extra   map[string]any `yaml:",inline"`
	}{fields: (*fields)(c)}
	if err := unmarshal(&wire); err != nil {
		return err
	}
	c.setPropertyValues(wire.Extra)
	return nil
}
func (c SubStreamConfig) MarshalYAML() (any, error) {
	type fields SubStreamConfig
	return EncodeConfigurationYAML(fields(c), c.Properties())
}

func (c *HttpDataConnectorConfig) UnmarshalYAML(unmarshal func(any) error) error {
	type fields HttpDataConnectorConfig
	wire := struct {
		*fields `yaml:",inline"`
		Extra   map[string]any `yaml:",inline"`
	}{fields: (*fields)(c)}
	if err := unmarshal(&wire); err != nil {
		return err
	}
	c.setPropertyValues(wire.Extra)
	return nil
}
func (c HttpDataConnectorConfig) MarshalYAML() (any, error) {
	type fields HttpDataConnectorConfig
	return EncodeConfigurationYAML(fields(c), c.Properties())
}

func (c *GrpcDataConnectorConfig) UnmarshalYAML(unmarshal func(any) error) error {
	type fields GrpcDataConnectorConfig
	wire := struct {
		*fields `yaml:",inline"`
		Extra   map[string]any `yaml:",inline"`
	}{fields: (*fields)(c)}
	if err := unmarshal(&wire); err != nil {
		return err
	}
	c.setPropertyValues(wire.Extra)
	return nil
}
func (c GrpcDataConnectorConfig) MarshalYAML() (any, error) {
	type fields GrpcDataConnectorConfig
	return EncodeConfigurationYAML(fields(c), c.Properties())
}

func (c *KafkaDataConnectorConfig) UnmarshalYAML(unmarshal func(any) error) error {
	type fields KafkaDataConnectorConfig
	wire := struct {
		*fields `yaml:",inline"`
		Extra   map[string]any `yaml:",inline"`
	}{fields: (*fields)(c)}
	if err := unmarshal(&wire); err != nil {
		return err
	}
	c.setPropertyValues(wire.Extra)
	return nil
}
func (c KafkaDataConnectorConfig) MarshalYAML() (any, error) {
	type fields KafkaDataConnectorConfig
	return EncodeConfigurationYAML(fields(c), c.Properties())
}

func (c *CronDataConnectorConfig) UnmarshalYAML(unmarshal func(any) error) error {
	type fields CronDataConnectorConfig
	wire := struct {
		*fields `yaml:",inline"`
		Extra   map[string]any `yaml:",inline"`
	}{fields: (*fields)(c)}
	if err := unmarshal(&wire); err != nil {
		return err
	}
	c.setPropertyValues(wire.Extra)
	return nil
}
func (c CronDataConnectorConfig) MarshalYAML() (any, error) {
	type fields CronDataConnectorConfig
	return EncodeConfigurationYAML(fields(c), c.Properties())
}

func (c *TemporalDataConnectorConfig) UnmarshalYAML(unmarshal func(any) error) error {
	type fields TemporalDataConnectorConfig
	wire := struct {
		*fields `yaml:",inline"`
		Extra   map[string]any `yaml:",inline"`
	}{fields: (*fields)(c)}
	if err := unmarshal(&wire); err != nil {
		return err
	}
	c.setPropertyValues(wire.Extra)
	return nil
}
func (c TemporalDataConnectorConfig) MarshalYAML() (any, error) {
	type fields TemporalDataConnectorConfig
	return EncodeConfigurationYAML(fields(c), c.Properties())
}

func (c *CustomDataConnectorConfig) UnmarshalYAML(unmarshal func(any) error) error {
	type fields CustomDataConnectorConfig
	wire := struct {
		*fields `yaml:",inline"`
		Extra   map[string]any `yaml:",inline"`
	}{fields: (*fields)(c)}
	if err := unmarshal(&wire); err != nil {
		return err
	}
	c.setPropertyValues(wire.Extra)
	return nil
}
func (c CustomDataConnectorConfig) MarshalYAML() (any, error) {
	type fields CustomDataConnectorConfig
	return EncodeConfigurationYAML(fields(c), c.Properties())
}

func (c *RabbitMQDataConnectorConfig) UnmarshalYAML(unmarshal func(any) error) error {
	type fields RabbitMQDataConnectorConfig
	wire := struct {
		*fields `yaml:",inline"`
		Extra   map[string]any `yaml:",inline"`
	}{fields: (*fields)(c)}
	if err := unmarshal(&wire); err != nil {
		return err
	}
	c.setPropertyValues(wire.Extra)
	return nil
}
func (c RabbitMQDataConnectorConfig) MarshalYAML() (any, error) {
	type fields RabbitMQDataConnectorConfig
	return EncodeConfigurationYAML(fields(c), c.Properties())
}

func (c *RabbitMQEndpointConfig) UnmarshalYAML(unmarshal func(any) error) error {
	type fields RabbitMQEndpointConfig
	wire := struct {
		*fields `yaml:",inline"`
		Extra   map[string]any `yaml:",inline"`
	}{fields: (*fields)(c)}
	if err := unmarshal(&wire); err != nil {
		return err
	}
	c.setPropertyValues(wire.Extra)
	return nil
}
func (c RabbitMQEndpointConfig) MarshalYAML() (any, error) {
	type fields RabbitMQEndpointConfig
	return EncodeConfigurationYAML(fields(c), c.Properties())
}

func (c *TypeConfig) UnmarshalYAML(unmarshal func(any) error) error {
	type fields TypeConfig
	wire := struct {
		*fields `yaml:",inline"`
		Extra   map[string]any `yaml:",inline"`
	}{fields: (*fields)(c)}
	if err := unmarshal(&wire); err != nil {
		return err
	}
	c.setPropertyValues(wire.Extra)
	return nil
}
func (c TypeConfig) MarshalYAML() (any, error) {
	type fields TypeConfig
	return EncodeConfigurationYAML(fields(c), c.Properties())
}

func (c *RedisStreamsDataConnectorConfig) UnmarshalYAML(unmarshal func(any) error) error {
	type fields RedisStreamsDataConnectorConfig
	wire := struct {
		*fields `yaml:",inline"`
		Extra   map[string]any `yaml:",inline"`
	}{fields: (*fields)(c)}
	if err := unmarshal(&wire); err != nil {
		return err
	}
	c.setPropertyValues(wire.Extra)
	return nil
}
func (c RedisStreamsDataConnectorConfig) MarshalYAML() (any, error) {
	type fields RedisStreamsDataConnectorConfig
	return EncodeConfigurationYAML(fields(c), c.Properties())
}

func (c *RedisStreamsEndpointConfig) UnmarshalYAML(unmarshal func(any) error) error {
	type fields RedisStreamsEndpointConfig
	wire := struct {
		*fields `yaml:",inline"`
		Extra   map[string]any `yaml:",inline"`
	}{fields: (*fields)(c)}
	if err := unmarshal(&wire); err != nil {
		return err
	}
	c.setPropertyValues(wire.Extra)
	return nil
}
func (c RedisStreamsEndpointConfig) MarshalYAML() (any, error) {
	type fields RedisStreamsEndpointConfig
	return EncodeConfigurationYAML(fields(c), c.Properties())
}

func (c *PulsarDataConnectorConfig) UnmarshalYAML(unmarshal func(any) error) error {
	type fields PulsarDataConnectorConfig
	wire := struct {
		*fields `yaml:",inline"`
		Extra   map[string]any `yaml:",inline"`
	}{fields: (*fields)(c)}
	if err := unmarshal(&wire); err != nil {
		return err
	}
	c.setPropertyValues(wire.Extra)
	return nil
}
func (c PulsarDataConnectorConfig) MarshalYAML() (any, error) {
	type fields PulsarDataConnectorConfig
	return EncodeConfigurationYAML(fields(c), c.Properties())
}

func (c *PulsarEndpointConfig) UnmarshalYAML(unmarshal func(any) error) error {
	type fields PulsarEndpointConfig
	wire := struct {
		*fields `yaml:",inline"`
		Extra   map[string]any `yaml:",inline"`
	}{fields: (*fields)(c)}
	if err := unmarshal(&wire); err != nil {
		return err
	}
	c.setPropertyValues(wire.Extra)
	return nil
}
func (c PulsarEndpointConfig) MarshalYAML() (any, error) {
	type fields PulsarEndpointConfig
	return EncodeConfigurationYAML(fields(c), c.Properties())
}
