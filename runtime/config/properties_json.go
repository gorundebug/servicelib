// JSON snapshot adapters keep private properties alongside typed fields.
package config

func (c *PostgreSQLBunDataConnectorConfig) UnmarshalJSON(data []byte) error {
	type fields PostgreSQLBunDataConnectorConfig
	return DecodeConfigurationJSON(data, (*fields)(c))
}
func (c PostgreSQLBunDataConnectorConfig) MarshalJSON() ([]byte, error) {
	type fields PostgreSQLBunDataConnectorConfig
	return EncodeConfigurationJSON(fields(c), c.Properties())
}

func (c *QueryEndpointConfig) UnmarshalJSON(data []byte) error {
	type fields QueryEndpointConfig
	return DecodeConfigurationJSON(data, (*fields)(c))
}
func (c QueryEndpointConfig) MarshalJSON() ([]byte, error) {
	type fields QueryEndpointConfig
	return EncodeConfigurationJSON(fields(c), c.Properties())
}

func (c *S3AWSDataConnectorConfig) UnmarshalJSON(data []byte) error {
	type fields S3AWSDataConnectorConfig
	return DecodeConfigurationJSON(data, (*fields)(c))
}
func (c S3AWSDataConnectorConfig) MarshalJSON() ([]byte, error) {
	type fields S3AWSDataConnectorConfig
	return EncodeConfigurationJSON(fields(c), c.Properties())
}

func (c *PoolConfig) UnmarshalJSON(data []byte) error {
	type fields PoolConfig
	return DecodeConfigurationJSON(data, (*fields)(c))
}
func (c PoolConfig) MarshalJSON() ([]byte, error) {
	type fields PoolConfig
	return EncodeConfigurationJSON(fields(c), c.Properties())
}

func (c *ModuleConfig) UnmarshalJSON(data []byte) error {
	type fields ModuleConfig
	return DecodeConfigurationJSON(data, (*fields)(c))
}
func (c ModuleConfig) MarshalJSON() ([]byte, error) {
	type fields ModuleConfig
	return EncodeConfigurationJSON(fields(c), c.Properties())
}

func (c *ServiceConfig) UnmarshalJSON(data []byte) error {
	type fields ServiceConfig
	return DecodeConfigurationJSON(data, (*fields)(c))
}
func (c ServiceConfig) MarshalJSON() ([]byte, error) {
	type fields ServiceConfig
	return EncodeConfigurationJSON(fields(c), c.Properties())
}

func (c *HttpEndpointConfig) UnmarshalJSON(data []byte) error {
	type fields HttpEndpointConfig
	return DecodeConfigurationJSON(data, (*fields)(c))
}
func (c HttpEndpointConfig) MarshalJSON() ([]byte, error) {
	type fields HttpEndpointConfig
	return EncodeConfigurationJSON(fields(c), c.Properties())
}

func (c *GrpcEndpointConfig) UnmarshalJSON(data []byte) error {
	type fields GrpcEndpointConfig
	return DecodeConfigurationJSON(data, (*fields)(c))
}
func (c GrpcEndpointConfig) MarshalJSON() ([]byte, error) {
	type fields GrpcEndpointConfig
	return EncodeConfigurationJSON(fields(c), c.Properties())
}

func (c *KafkaEndpointConfig) UnmarshalJSON(data []byte) error {
	type fields KafkaEndpointConfig
	return DecodeConfigurationJSON(data, (*fields)(c))
}
func (c KafkaEndpointConfig) MarshalJSON() ([]byte, error) {
	type fields KafkaEndpointConfig
	return EncodeConfigurationJSON(fields(c), c.Properties())
}

func (c *CronEndpointConfig) UnmarshalJSON(data []byte) error {
	type fields CronEndpointConfig
	return DecodeConfigurationJSON(data, (*fields)(c))
}
func (c CronEndpointConfig) MarshalJSON() ([]byte, error) {
	type fields CronEndpointConfig
	return EncodeConfigurationJSON(fields(c), c.Properties())
}

func (c *TemporalEndpointConfig) UnmarshalJSON(data []byte) error {
	type fields TemporalEndpointConfig
	return DecodeConfigurationJSON(data, (*fields)(c))
}
func (c TemporalEndpointConfig) MarshalJSON() ([]byte, error) {
	type fields TemporalEndpointConfig
	return EncodeConfigurationJSON(fields(c), c.Properties())
}

func (c *CustomEndpointConfig) UnmarshalJSON(data []byte) error {
	type fields CustomEndpointConfig
	return DecodeConfigurationJSON(data, (*fields)(c))
}
func (c CustomEndpointConfig) MarshalJSON() ([]byte, error) {
	type fields CustomEndpointConfig
	return EncodeConfigurationJSON(fields(c), c.Properties())
}

func (c *LinkConfig) UnmarshalJSON(data []byte) error {
	type fields LinkConfig
	return DecodeConfigurationJSON(data, (*fields)(c))
}
func (c LinkConfig) MarshalJSON() ([]byte, error) {
	type fields LinkConfig
	return EncodeConfigurationJSON(fields(c), c.Properties())
}

func (c *NATSDataConnectorConfig) UnmarshalJSON(data []byte) error {
	type fields NATSDataConnectorConfig
	return DecodeConfigurationJSON(data, (*fields)(c))
}
func (c NATSDataConnectorConfig) MarshalJSON() ([]byte, error) {
	type fields NATSDataConnectorConfig
	return EncodeConfigurationJSON(fields(c), c.Properties())
}

func (c *NATSEndpointConfig) UnmarshalJSON(data []byte) error {
	type fields NATSEndpointConfig
	return DecodeConfigurationJSON(data, (*fields)(c))
}
func (c NATSEndpointConfig) MarshalJSON() ([]byte, error) {
	type fields NATSEndpointConfig
	return EncodeConfigurationJSON(fields(c), c.Properties())
}

func (c *InputStreamConfig) UnmarshalJSON(data []byte) error {
	type fields InputStreamConfig
	return DecodeConfigurationJSON(data, (*fields)(c))
}
func (c InputStreamConfig) MarshalJSON() ([]byte, error) {
	type fields InputStreamConfig
	return EncodeConfigurationJSON(fields(c), c.Properties())
}

func (c *MapStreamConfig) UnmarshalJSON(data []byte) error {
	type fields MapStreamConfig
	return DecodeConfigurationJSON(data, (*fields)(c))
}
func (c MapStreamConfig) MarshalJSON() ([]byte, error) {
	type fields MapStreamConfig
	return EncodeConfigurationJSON(fields(c), c.Properties())
}

func (c *FilterStreamConfig) UnmarshalJSON(data []byte) error {
	type fields FilterStreamConfig
	return DecodeConfigurationJSON(data, (*fields)(c))
}
func (c FilterStreamConfig) MarshalJSON() ([]byte, error) {
	type fields FilterStreamConfig
	return EncodeConfigurationJSON(fields(c), c.Properties())
}

func (c *JoinStreamConfig) UnmarshalJSON(data []byte) error {
	type fields JoinStreamConfig
	return DecodeConfigurationJSON(data, (*fields)(c))
}
func (c JoinStreamConfig) MarshalJSON() ([]byte, error) {
	type fields JoinStreamConfig
	return EncodeConfigurationJSON(fields(c), c.Properties())
}

func (c *MultiJoinStreamConfig) UnmarshalJSON(data []byte) error {
	type fields MultiJoinStreamConfig
	return DecodeConfigurationJSON(data, (*fields)(c))
}
func (c MultiJoinStreamConfig) MarshalJSON() ([]byte, error) {
	type fields MultiJoinStreamConfig
	return EncodeConfigurationJSON(fields(c), c.Properties())
}

func (c *ProcessStreamConfig) UnmarshalJSON(data []byte) error {
	type fields ProcessStreamConfig
	return DecodeConfigurationJSON(data, (*fields)(c))
}
func (c ProcessStreamConfig) MarshalJSON() ([]byte, error) {
	type fields ProcessStreamConfig
	return EncodeConfigurationJSON(fields(c), c.Properties())
}

func (c *DelayStreamConfig) UnmarshalJSON(data []byte) error {
	type fields DelayStreamConfig
	return DecodeConfigurationJSON(data, (*fields)(c))
}
func (c DelayStreamConfig) MarshalJSON() ([]byte, error) {
	type fields DelayStreamConfig
	return EncodeConfigurationJSON(fields(c), c.Properties())
}

func (c *FlatMapStreamConfig) UnmarshalJSON(data []byte) error {
	type fields FlatMapStreamConfig
	return DecodeConfigurationJSON(data, (*fields)(c))
}
func (c FlatMapStreamConfig) MarshalJSON() ([]byte, error) {
	type fields FlatMapStreamConfig
	return EncodeConfigurationJSON(fields(c), c.Properties())
}

func (c *FlatMapIterableStreamConfig) UnmarshalJSON(data []byte) error {
	type fields FlatMapIterableStreamConfig
	return DecodeConfigurationJSON(data, (*fields)(c))
}
func (c FlatMapIterableStreamConfig) MarshalJSON() ([]byte, error) {
	type fields FlatMapIterableStreamConfig
	return EncodeConfigurationJSON(fields(c), c.Properties())
}

func (c *ConvertStreamConfig) UnmarshalJSON(data []byte) error {
	type fields ConvertStreamConfig
	return DecodeConfigurationJSON(data, (*fields)(c))
}
func (c ConvertStreamConfig) MarshalJSON() ([]byte, error) {
	type fields ConvertStreamConfig
	return EncodeConfigurationJSON(fields(c), c.Properties())
}

func (c *KeyByStreamConfig) UnmarshalJSON(data []byte) error {
	type fields KeyByStreamConfig
	return DecodeConfigurationJSON(data, (*fields)(c))
}
func (c KeyByStreamConfig) MarshalJSON() ([]byte, error) {
	type fields KeyByStreamConfig
	return EncodeConfigurationJSON(fields(c), c.Properties())
}

func (c *MergeStreamConfig) UnmarshalJSON(data []byte) error {
	type fields MergeStreamConfig
	return DecodeConfigurationJSON(data, (*fields)(c))
}
func (c MergeStreamConfig) MarshalJSON() ([]byte, error) {
	type fields MergeStreamConfig
	return EncodeConfigurationJSON(fields(c), c.Properties())
}

func (c *SplitStreamConfig) UnmarshalJSON(data []byte) error {
	type fields SplitStreamConfig
	return DecodeConfigurationJSON(data, (*fields)(c))
}
func (c SplitStreamConfig) MarshalJSON() ([]byte, error) {
	type fields SplitStreamConfig
	return EncodeConfigurationJSON(fields(c), c.Properties())
}

func (c *CaseStreamConfig) UnmarshalJSON(data []byte) error {
	type fields CaseStreamConfig
	return DecodeConfigurationJSON(data, (*fields)(c))
}
func (c CaseStreamConfig) MarshalJSON() ([]byte, error) {
	type fields CaseStreamConfig
	return EncodeConfigurationJSON(fields(c), c.Properties())
}

func (c *SinkStreamConfig) UnmarshalJSON(data []byte) error {
	type fields SinkStreamConfig
	return DecodeConfigurationJSON(data, (*fields)(c))
}
func (c SinkStreamConfig) MarshalJSON() ([]byte, error) {
	type fields SinkStreamConfig
	return EncodeConfigurationJSON(fields(c), c.Properties())
}

func (c *QueryStreamConfig) UnmarshalJSON(data []byte) error {
	type fields QueryStreamConfig
	return DecodeConfigurationJSON(data, (*fields)(c))
}
func (c QueryStreamConfig) MarshalJSON() ([]byte, error) {
	type fields QueryStreamConfig
	return EncodeConfigurationJSON(fields(c), c.Properties())
}

func (c *CycleLinkStreamConfig) UnmarshalJSON(data []byte) error {
	type fields CycleLinkStreamConfig
	return DecodeConfigurationJSON(data, (*fields)(c))
}
func (c CycleLinkStreamConfig) MarshalJSON() ([]byte, error) {
	type fields CycleLinkStreamConfig
	return EncodeConfigurationJSON(fields(c), c.Properties())
}

func (c *WhenStreamConfig) UnmarshalJSON(data []byte) error {
	type fields WhenStreamConfig
	return DecodeConfigurationJSON(data, (*fields)(c))
}
func (c WhenStreamConfig) MarshalJSON() ([]byte, error) {
	type fields WhenStreamConfig
	return EncodeConfigurationJSON(fields(c), c.Properties())
}

func (c *SubStreamConfig) UnmarshalJSON(data []byte) error {
	type fields SubStreamConfig
	return DecodeConfigurationJSON(data, (*fields)(c))
}
func (c SubStreamConfig) MarshalJSON() ([]byte, error) {
	type fields SubStreamConfig
	return EncodeConfigurationJSON(fields(c), c.Properties())
}

func (c *HttpDataConnectorConfig) UnmarshalJSON(data []byte) error {
	type fields HttpDataConnectorConfig
	return DecodeConfigurationJSON(data, (*fields)(c))
}
func (c HttpDataConnectorConfig) MarshalJSON() ([]byte, error) {
	type fields HttpDataConnectorConfig
	return EncodeConfigurationJSON(fields(c), c.Properties())
}

func (c *GrpcDataConnectorConfig) UnmarshalJSON(data []byte) error {
	type fields GrpcDataConnectorConfig
	return DecodeConfigurationJSON(data, (*fields)(c))
}
func (c GrpcDataConnectorConfig) MarshalJSON() ([]byte, error) {
	type fields GrpcDataConnectorConfig
	return EncodeConfigurationJSON(fields(c), c.Properties())
}

func (c *KafkaDataConnectorConfig) UnmarshalJSON(data []byte) error {
	type fields KafkaDataConnectorConfig
	return DecodeConfigurationJSON(data, (*fields)(c))
}
func (c KafkaDataConnectorConfig) MarshalJSON() ([]byte, error) {
	type fields KafkaDataConnectorConfig
	return EncodeConfigurationJSON(fields(c), c.Properties())
}

func (c *CronDataConnectorConfig) UnmarshalJSON(data []byte) error {
	type fields CronDataConnectorConfig
	return DecodeConfigurationJSON(data, (*fields)(c))
}
func (c CronDataConnectorConfig) MarshalJSON() ([]byte, error) {
	type fields CronDataConnectorConfig
	return EncodeConfigurationJSON(fields(c), c.Properties())
}

func (c *TemporalDataConnectorConfig) UnmarshalJSON(data []byte) error {
	type fields TemporalDataConnectorConfig
	return DecodeConfigurationJSON(data, (*fields)(c))
}
func (c TemporalDataConnectorConfig) MarshalJSON() ([]byte, error) {
	type fields TemporalDataConnectorConfig
	return EncodeConfigurationJSON(fields(c), c.Properties())
}

func (c *CustomDataConnectorConfig) UnmarshalJSON(data []byte) error {
	type fields CustomDataConnectorConfig
	return DecodeConfigurationJSON(data, (*fields)(c))
}
func (c CustomDataConnectorConfig) MarshalJSON() ([]byte, error) {
	type fields CustomDataConnectorConfig
	return EncodeConfigurationJSON(fields(c), c.Properties())
}

func (c *RabbitMQDataConnectorConfig) UnmarshalJSON(data []byte) error {
	type fields RabbitMQDataConnectorConfig
	return DecodeConfigurationJSON(data, (*fields)(c))
}
func (c RabbitMQDataConnectorConfig) MarshalJSON() ([]byte, error) {
	type fields RabbitMQDataConnectorConfig
	return EncodeConfigurationJSON(fields(c), c.Properties())
}

func (c *RabbitMQEndpointConfig) UnmarshalJSON(data []byte) error {
	type fields RabbitMQEndpointConfig
	return DecodeConfigurationJSON(data, (*fields)(c))
}
func (c RabbitMQEndpointConfig) MarshalJSON() ([]byte, error) {
	type fields RabbitMQEndpointConfig
	return EncodeConfigurationJSON(fields(c), c.Properties())
}

func (c *TypeConfig) UnmarshalJSON(data []byte) error {
	type fields TypeConfig
	return DecodeConfigurationJSON(data, (*fields)(c))
}
func (c TypeConfig) MarshalJSON() ([]byte, error) {
	type fields TypeConfig
	return EncodeConfigurationJSON(fields(c), c.Properties())
}

func (c *RedisStreamsDataConnectorConfig) UnmarshalJSON(data []byte) error {
	type fields RedisStreamsDataConnectorConfig
	return DecodeConfigurationJSON(data, (*fields)(c))
}
func (c RedisStreamsDataConnectorConfig) MarshalJSON() ([]byte, error) {
	type fields RedisStreamsDataConnectorConfig
	return EncodeConfigurationJSON(fields(c), c.Properties())
}

func (c *RedisStreamsEndpointConfig) UnmarshalJSON(data []byte) error {
	type fields RedisStreamsEndpointConfig
	return DecodeConfigurationJSON(data, (*fields)(c))
}
func (c RedisStreamsEndpointConfig) MarshalJSON() ([]byte, error) {
	type fields RedisStreamsEndpointConfig
	return EncodeConfigurationJSON(fields(c), c.Properties())
}

func (c *PulsarDataConnectorConfig) UnmarshalJSON(data []byte) error {
	type fields PulsarDataConnectorConfig
	return DecodeConfigurationJSON(data, (*fields)(c))
}
func (c PulsarDataConnectorConfig) MarshalJSON() ([]byte, error) {
	type fields PulsarDataConnectorConfig
	return EncodeConfigurationJSON(fields(c), c.Properties())
}

func (c *PulsarEndpointConfig) UnmarshalJSON(data []byte) error {
	type fields PulsarEndpointConfig
	return DecodeConfigurationJSON(data, (*fields)(c))
}
func (c PulsarEndpointConfig) MarshalJSON() ([]byte, error) {
	type fields PulsarEndpointConfig
	return EncodeConfigurationJSON(fields(c), c.Properties())
}
