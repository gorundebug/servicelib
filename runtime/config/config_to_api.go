/*
 * Copyright (c) 2026 Sergey Alexeev
 * Email: sergeyalexeev@yahoo.com
 *
 *  Licensed under the MIT License. See the [LICENSE](https://opensource.org/licenses/MIT) file for details.
 */

package config

import "github.com/gorundebug/servicelib/api"

// ConfigToStreamApp reconstructs an api.StreamApp graph from a runtime Config.
func ConfigToStreamApp(config Config) *api.StreamApp {
	app := &api.StreamApp{}

	for _, svc := range config.GetServices() {
		app.Services = append(app.Services, ServiceConfigToAPI(svc))
	}
	for _, sc := range config.GetStreams() {
		app.Streams = append(app.Streams, StreamConfigToAPI(sc))
	}
	for _, dc := range config.GetDataConnectors() {
		app.DataConnectors = append(app.DataConnectors, DataConnectorConfigToAPI(dc))
	}
	for _, ep := range config.GetEndpoints() {
		app.Endpoints = append(app.Endpoints, EndpointConfigToAPI(ep))
	}
	for _, p := range config.GetPools() {
		pool := api.Pool{
			Name:           p.Name,
			ExecutorsCount: p.ExecutorsCount,
		}
		if p.QueueCapacity > 0 {
			pool.QueueCapacity = &p.QueueCapacity
		}
		app.Pools = append(app.Pools, pool)
	}
	for _, l := range config.GetLinks() {
		app.Links = append(app.Links, LinkConfigToAPI(l))
	}
	for _, t := range config.GetTypes() {
		app.Types = append(app.Types, typeConfigToAPI(t))
	}
	if modules := config.GetModules(); len(modules) > 0 {
		apiModules := make([]api.Module, 0, len(modules))
		for _, m := range modules {
			apiModules = append(apiModules, api.Module{
				Name:       m.Name,
				ModulePath: m.Path,
			})
		}
		app.Modules = &apiModules
	}

	return app
}

func ServiceConfigToAPI(s *ServiceConfig) api.Service {
	svc := api.Service{
		Id:                     s.ID,
		Name:                   s.Name,
		Color:                  s.Color,
		DefaultCallSemantics:   callSemanticsFromGroup(s.DefaultCallSemantics),
		DefaultGrpcTimeout:     s.DefaultGrpcTimeout,
		Environment:            s.Environment,
		GrpcHost:               s.GrpcHost,
		GrpcPort:               s.GrpcPort,
		HttpHost:               s.HttpHost,
		HttpPort:               s.HttpPort,
		MetricsHandler:         s.MetricsHandler,
		StartupHandler:         s.StartupHandler,
		ReadinessHandler:       s.ReadinessHandler,
		LivenessHandler:        s.LivenessHandler,
		KubernetesWorkloadType: s.KubernetesWorkloadType,
		ModulePath:             s.ModulePath,
		ProgrammingLanguage:    api.ProgrammingLanguageGoLang,
		ShutdownTimeout:        s.ShutdownTimeout,
		StatusHandler:          s.StatusHandler,
	}
	if s.GolangVersion != "" {
		v := s.GolangVersion
		svc.GolangVersion = &v
	}
	if s.LogLevel != "" {
		ll := s.LogLevel
		svc.LogLevel = &ll
	}
	return svc
}

func callSemanticsFromGroup(g *CallSemanticsGroup) api.CallSemantics {
	if g == nil {
		return api.CallSemanticsInherited
	}
	cs := g.Get()
	if cs == nil {
		return api.CallSemanticsInherited
	}
	return cs.GetType()
}

func StreamConfigToAPI(sc StreamConfig) api.Stream {
	s := api.Stream{
		Id:        sc.GetID(),
		Name:      sc.GetName(),
		Type:      sc.GetType(),
		IdService: sc.GetIdService(),
		IdSource:  sc.GetIdSource(),
		XPos:      float32(sc.GetXPos()),
		YPos:      float32(sc.GetYPos()),
	}
	if p := sc.GetPipeline(); p != "" {
		s.Pipeline = &p
	}
	if named, ok := sc.(interface{ GetComponent() string }); ok {
		s.Component = strOptPtr(named.GetComponent())
	}
	if s.Component == nil {
		if component, ok, err := sc.Properties().String("component"); ok && err == nil {
			s.Component = strOptPtr(component)
		}
	}
	if sources := sc.GetIdSources(); len(sources) > 0 {
		cp := make([]int, len(sources))
		copy(cp, sources)
		s.IdSources = &cp
	}

	switch c := sc.(type) {
	case *SubStreamConfig:
		s.ValueType = strOptPtr(c.ValueType)
	case *InputStreamConfig:
		s.ValueType = strOptPtr(c.ValueType)
		s.IdEndpoint = intOptPtr(c.IdEndpoint)
	case *ConvertStreamConfig:
		s.ValueType = strOptPtr(c.ValueType)
	case *MapStreamConfig:
		s.ValueType = strOptPtr(c.ValueType)
		s.FunctionName = strOptPtr(c.FunctionName)
		s.FunctionPackage = strOptPtr(c.FunctionPackage)
		s.FunctionModule = strOptPtr(c.FunctionModule)
		s.FunctionDescription = strOptPtr(c.FunctionDescription)
		s.FunctionInitializerGroup = strOptPtr(c.FunctionInitializerGroup)
		s.PublicFunction = boolOptPtr(c.PublicFunction)
	case *FilterStreamConfig:
		s.FunctionName = strOptPtr(c.FunctionName)
		s.FunctionPackage = strOptPtr(c.FunctionPackage)
		s.FunctionModule = strOptPtr(c.FunctionModule)
		s.FunctionDescription = strOptPtr(c.FunctionDescription)
		s.FunctionInitializerGroup = strOptPtr(c.FunctionInitializerGroup)
		s.PublicFunction = boolOptPtr(c.PublicFunction)
	case *JoinStreamConfig:
		s.ValueType = strOptPtr(c.ValueType)
		s.FunctionName = strOptPtr(c.FunctionName)
		s.FunctionPackage = strOptPtr(c.FunctionPackage)
		s.FunctionModule = strOptPtr(c.FunctionModule)
		s.FunctionDescription = strOptPtr(c.FunctionDescription)
		s.FunctionInitializerGroup = strOptPtr(c.FunctionInitializerGroup)
		s.PublicFunction = boolOptPtr(c.PublicFunction)
		if c.JoinType != 0 {
			jt := c.JoinType
			s.JoinType = &jt
		}
		if storage := c.JoinStorage.Get(); storage != nil {
			js := storage.GetType()
			s.JoinStorage = &js
			s.JoinStorageConfig = joinStorageSettingsToAPI(storage)
		}
		s.Ttl = intOptPtr(c.Ttl)
		s.RenewTTL = boolOptPtr(c.RenewTTL)
	case *MultiJoinStreamConfig:
		s.ValueType = strOptPtr(c.ValueType)
		s.FunctionName = strOptPtr(c.FunctionName)
		s.FunctionPackage = strOptPtr(c.FunctionPackage)
		s.FunctionModule = strOptPtr(c.FunctionModule)
		s.FunctionDescription = strOptPtr(c.FunctionDescription)
		s.FunctionInitializerGroup = strOptPtr(c.FunctionInitializerGroup)
		s.PublicFunction = boolOptPtr(c.PublicFunction)
		if storage := c.JoinStorage.Get(); storage != nil {
			js := storage.GetType()
			s.JoinStorage = &js
			s.JoinStorageConfig = joinStorageSettingsToAPI(storage)
		}
		s.Ttl = intOptPtr(c.Ttl)
		s.RenewTTL = boolOptPtr(c.RenewTTL)
	case *ProcessStreamConfig:
		s.FunctionName = strOptPtr(c.FunctionName)
		s.FunctionPackage = strOptPtr(c.FunctionPackage)
		s.FunctionModule = strOptPtr(c.FunctionModule)
		s.FunctionDescription = strOptPtr(c.FunctionDescription)
		s.FunctionInitializerGroup = strOptPtr(c.FunctionInitializerGroup)
		s.PublicFunction = boolOptPtr(c.PublicFunction)
		if c.VisualStyle != "" {
			style := c.VisualStyle
			s.VisualStyle = &style
		}
	case *DelayStreamConfig:
		s.FunctionName = strOptPtr(c.FunctionName)
		s.FunctionPackage = strOptPtr(c.FunctionPackage)
		s.FunctionModule = strOptPtr(c.FunctionModule)
		s.FunctionDescription = strOptPtr(c.FunctionDescription)
		s.FunctionInitializerGroup = strOptPtr(c.FunctionInitializerGroup)
		s.PublicFunction = boolOptPtr(c.PublicFunction)
		s.Duration = intOptPtr(c.Duration)
	case *FlatMapStreamConfig:
		s.ValueType = strOptPtr(c.ValueType)
		s.FunctionName = strOptPtr(c.FunctionName)
		s.FunctionPackage = strOptPtr(c.FunctionPackage)
		s.FunctionModule = strOptPtr(c.FunctionModule)
		s.FunctionDescription = strOptPtr(c.FunctionDescription)
		s.FunctionInitializerGroup = strOptPtr(c.FunctionInitializerGroup)
		s.PublicFunction = boolOptPtr(c.PublicFunction)
	case *FlatMapIterableStreamConfig:
		s.ValueType = strOptPtr(c.ValueType)
	case *KeyByStreamConfig:
		s.KeyType = strOptPtr(c.KeyType)
		s.ValueType = strOptPtr(c.ValueType)
		s.FunctionName = strOptPtr(c.FunctionName)
		s.FunctionPackage = strOptPtr(c.FunctionPackage)
		s.FunctionModule = strOptPtr(c.FunctionModule)
		s.FunctionDescription = strOptPtr(c.FunctionDescription)
		s.FunctionInitializerGroup = strOptPtr(c.FunctionInitializerGroup)
		s.PublicFunction = boolOptPtr(c.PublicFunction)
	case *CaseStreamConfig:
		s.FunctionName = strOptPtr(c.FunctionName)
		s.FunctionPackage = strOptPtr(c.FunctionPackage)
		s.FunctionModule = strOptPtr(c.FunctionModule)
		s.FunctionDescription = strOptPtr(c.FunctionDescription)
		s.FunctionInitializerGroup = strOptPtr(c.FunctionInitializerGroup)
		s.PublicFunction = boolOptPtr(c.PublicFunction)
	case *WhenStreamConfig:
		s.ValueType = strOptPtr(c.ValueType)
	case *QueryStreamConfig:
		s.ValueType = strOptPtr(c.ValueType)
		s.IdEndpoint = intOptPtr(c.IdEndpoint)
	case *SinkStreamConfig:
		s.ValueType = strOptPtr(c.ValueType)
		s.IdEndpoint = intOptPtr(c.IdEndpoint)
	}

	return s
}

func DataConnectorConfigToAPI(dc DataConnectorConfig) api.DataConnector {
	implementation := dc.GetImplementation()
	d := api.DataConnector{
		Id:   dc.GetID(),
		Name: dc.GetName(),
		Type: dc.GetType(),
	}
	if d.Type == api.DataConnectorTypeCustom {
		d.Implementation = &implementation
	} else if d.Type != api.DataConnectorTypePostgreSQLBun && d.Type != api.DataConnectorTypeS3AWS {
		bindings := map[string]string{"golang": string(implementation)}
		d.Implementations = &bindings
	}
	switch c := dc.(type) {
	case *S3AWSDataConnectorConfig:
		d.Region = strOptPtr(c.Region)
		d.ForcePathStyle = boolOptPtr(c.ForcePathStyle)
		// Address is runtime-only: avoid exposing private endpoint details.
	case *PostgreSQLBunDataConnectorConfig:
		// ConnectionString may include credentials; runtime status must not export it.
		d.ConnectionsCount = intOptPtr(c.ConnectionsCount)
		d.ConnectTimeoutMs = intOptPtr(c.ConnectTimeoutMs)
		d.OperationTimeoutMs = intOptPtr(c.OperationTimeoutMs)
	case *HttpDataConnectorConfig:
		d.Host = strOptPtr(c.Host)
		d.Module = strOptPtr(c.Module)
		d.Port = intOptPtr(c.Port)
		d.UseDedicatedListener = boolOptPtr(c.UseDedicatedListener)
	case *GrpcDataConnectorConfig:
		d.Address = strOptPtr(c.Address)
		d.Module = strOptPtr(c.Module)
		if c.ConnectionsCount > 0 {
			connectionsCount := c.ConnectionsCount
			d.ConnectionsCount = &connectionsCount
		}
	case *KafkaDataConnectorConfig:
		d.Brokers = strOptPtr(c.Brokers)
		d.Version = strOptPtr(c.Version)
		if c.DialTimeout != 0 {
			dt := c.DialTimeout
			d.DialTimeout = &dt
		}
		d.UsePartitioner = boolOptPtr(c.UsePartitioner)
		d.Async = boolOptPtr(c.Async)
		d.SecurityProtocol = &c.SecurityProtocol
		d.SaslMechanism = &c.SaslMechanism
		d.Username = strOptPtr(c.Username)
		d.Password = strOptPtr(c.Password)
	case *NATSDataConnectorConfig:
		servers := append([]string(nil), c.Servers...)
		d.Servers = &servers
		d.ConnectTimeoutMs = intOptPtr(c.ConnectTimeoutMs)
		d.OperationTimeoutMs = intOptPtr(c.OperationTimeoutMs)
		d.Username = strOptPtr(c.Username)
		d.Password = strOptPtr(c.Password)
		d.Token = strOptPtr(c.Token)
		d.CredentialsFile = strOptPtr(c.CredentialsFile)
		d.TlsServerName = strOptPtr(c.TLSServerName)
		d.TlsCaFile = strOptPtr(c.TLSCAFile)
		d.TlsCertFile = strOptPtr(c.TLSCertFile)
		d.TlsKeyFile = strOptPtr(c.TLSKeyFile)
		d.TlsEnabled = boolOptPtr(c.TLSEnabled)
	case *RabbitMQDataConnectorConfig:
		d.VirtualHost = strOptPtr(c.VirtualHost)
		servers := append([]string(nil), c.Servers...)
		d.Servers = &servers
		d.ConnectTimeoutMs = intOptPtr(c.ConnectTimeoutMs)
		d.OperationTimeoutMs = intOptPtr(c.OperationTimeoutMs)
		d.Username = strOptPtr(c.Username)
		d.Password = strOptPtr(c.Password)
		d.TlsServerName = strOptPtr(c.TLSServerName)
		d.TlsCaFile = strOptPtr(c.TLSCAFile)
		d.TlsCertFile = strOptPtr(c.TLSCertFile)
		d.TlsKeyFile = strOptPtr(c.TLSKeyFile)
		d.TlsEnabled = boolOptPtr(c.TLSEnabled)
	case *RedisStreamsDataConnectorConfig:
		database := c.RedisDatabase
		d.RedisDatabase = &database
		servers := append([]string(nil), c.Servers...)
		d.Servers = &servers
		d.ConnectTimeoutMs = intOptPtr(c.ConnectTimeoutMs)
		d.OperationTimeoutMs = intOptPtr(c.OperationTimeoutMs)
		d.Username = strOptPtr(c.Username)
		d.Password = strOptPtr(c.Password)
		d.TlsServerName = strOptPtr(c.TLSServerName)
		d.TlsCaFile = strOptPtr(c.TLSCAFile)
		d.TlsCertFile = strOptPtr(c.TLSCertFile)
		d.TlsKeyFile = strOptPtr(c.TLSKeyFile)
		d.TlsEnabled = boolOptPtr(c.TLSEnabled)
	case *PulsarDataConnectorConfig:
		servers := append([]string(nil), c.Servers...)
		d.Servers = &servers
		d.AdminUrl = strOptPtr(c.AdminURL)
		d.Token = strOptPtr(c.Token)
		d.ConnectTimeoutMs = intOptPtr(c.ConnectTimeoutMs)
		d.OperationTimeoutMs = intOptPtr(c.OperationTimeoutMs)
		d.TlsCaFile = strOptPtr(c.TLSCAFile)
		d.TlsCertFile = strOptPtr(c.TLSCertFile)
		d.TlsKeyFile = strOptPtr(c.TLSKeyFile)
	case *TemporalDataConnectorConfig:
		d.Address = strOptPtr(c.Address)
		d.Namespace = strOptPtr(c.Namespace)
		d.Identity = strOptPtr(c.Identity)
		d.ApiKey = strOptPtr(c.APIKey)
		d.TlsEnabled = boolOptPtr(c.TLSEnabled)
		d.TlsServerName = strOptPtr(c.TLSServerName)
		d.TlsCaFile = strOptPtr(c.TLSCAFile)
		d.TlsCertFile = strOptPtr(c.TLSCertFile)
		d.TlsKeyFile = strOptPtr(c.TLSKeyFile)
		d.WorkerStopTimeout = intOptPtr(c.WorkerStopTimeout)
	}
	return d
}

func EndpointConfigToAPI(ep EndpointConfig) api.Endpoint {
	e := api.Endpoint{
		Id:              ep.GetID(),
		Name:            ep.GetName(),
		IdDataConnector: ep.GetIdDataConnector(),
		TracingEnabled:  boolOptPtr(ep.GetTracingEnabled()),
	}
	switch c := ep.(type) {
	case *QueryEndpointConfig:
		e.Enabled = &c.Enabled
		e.QueryOperation = &c.QueryOperation
		e.SqlFile = strOptPtr(c.SQLFile)
		e.FetchSize = intOptPtr(c.FetchSize)
		e.Bucket = strOptPtr(c.Bucket)
		e.FunctionName = c.FunctionName
		e.FunctionPackage = strOptPtr(c.FunctionPackage)
		e.FunctionModule = strOptPtr(c.FunctionModule)
		e.FunctionDescription = strOptPtr(c.FunctionDescription)
		e.FunctionInitializerGroup = strOptPtr(c.FunctionInitializerGroup)
		e.PublicFunction = boolOptPtr(c.PublicFunction)
	case *HttpEndpointConfig:
		if c.HttpMethodType != "" {
			m := c.HttpMethodType
			e.HttpMethodType = &m
		}
		e.Path = strOptPtr(c.Path)
		e.FunctionName = c.FunctionName
		e.FunctionPackage = strOptPtr(c.FunctionPackage)
		e.FunctionModule = strOptPtr(c.FunctionModule)
		e.FunctionDescription = strOptPtr(c.FunctionDescription)
		e.FunctionInitializerGroup = strOptPtr(c.FunctionInitializerGroup)
		e.PublicFunction = boolOptPtr(c.PublicFunction)
	case *GrpcEndpointConfig:
		if c.GrpcMethodType != 0 {
			m := c.GrpcMethodType
			e.GrpcMethodType = &m
		}
		e.MethodName = strOptPtr(c.MethodName)
		e.FunctionName = c.FunctionName
		e.FunctionPackage = strOptPtr(c.FunctionPackage)
		e.FunctionModule = strOptPtr(c.FunctionModule)
		e.FunctionDescription = strOptPtr(c.FunctionDescription)
		e.FunctionInitializerGroup = strOptPtr(c.FunctionInitializerGroup)
		e.PublicFunction = boolOptPtr(c.PublicFunction)
	case *KafkaEndpointConfig:
		e.Enabled = boolOptPtr(c.Enabled)
		e.Topic = strOptPtr(c.Topic)
		e.ConsumerGroup = strOptPtr(c.ConsumerGroup)
		e.FunctionName = c.FunctionName
		e.FunctionPackage = strOptPtr(c.FunctionPackage)
		e.FunctionModule = strOptPtr(c.FunctionModule)
		e.FunctionDescription = strOptPtr(c.FunctionDescription)
		e.FunctionInitializerGroup = strOptPtr(c.FunctionInitializerGroup)
		e.PublicFunction = boolOptPtr(c.PublicFunction)
		e.CreateTopic = boolOptPtr(c.CreateTopic)
		e.Partitions = intOptPtr(c.Partitions)
		e.ReplicationFactor = intOptPtr(c.ReplicationFactor)
	case *NATSEndpointConfig:
		e.Enabled = boolOptPtr(c.Enabled)
		e.CreateStream = boolOptPtr(c.CreateStream)
		e.CreateConsumer = boolOptPtr(c.CreateConsumer)
		e.PublicFunction = boolOptPtr(c.PublicFunction)
		e.Subject = strOptPtr(c.Subject)
		e.QueueGroup = strOptPtr(c.QueueGroup)
		e.StreamName = strOptPtr(c.StreamName)
		e.DurableName = strOptPtr(c.DurableName)
		e.FunctionPackage = strOptPtr(c.FunctionPackage)
		e.FunctionModule = strOptPtr(c.FunctionModule)
		e.FunctionDescription = strOptPtr(c.FunctionDescription)
		e.FunctionInitializerGroup = strOptPtr(c.FunctionInitializerGroup)
		e.FunctionName = c.FunctionName
	case *RabbitMQEndpointConfig:
		e.Enabled = boolOptPtr(c.Enabled)
		e.PublicFunction = boolOptPtr(c.PublicFunction)
		e.FunctionPackage = strOptPtr(c.FunctionPackage)
		e.FunctionModule = strOptPtr(c.FunctionModule)
		e.FunctionDescription = strOptPtr(c.FunctionDescription)
		e.FunctionInitializerGroup = strOptPtr(c.FunctionInitializerGroup)
		e.FunctionName = c.FunctionName

		e.QueueName = strOptPtr(c.QueueName)
		e.ExchangeName = strOptPtr(c.ExchangeName)
		e.RoutingKey = strOptPtr(c.RoutingKey)
		e.CreateQueue = boolOptPtr(c.CreateQueue)
		e.CreateExchange = boolOptPtr(c.CreateExchange)
		e.CreateBinding = boolOptPtr(c.CreateBinding)
		e.ConsumerCredits = intOptPtr(c.ConsumerCredits)
		e.PublisherMaxInFlight = intOptPtr(c.PublisherMaxInFlight)
		if c.QueueType != "" {
			v := c.QueueType
			e.QueueType = &v
		}
		if c.ExchangeType != "" {
			v := c.ExchangeType
			e.ExchangeType = &v
		}
	case *RedisStreamsEndpointConfig:
		e.Enabled = boolOptPtr(c.Enabled)
		e.PublicFunction = boolOptPtr(c.PublicFunction)
		e.FunctionPackage = strOptPtr(c.FunctionPackage)
		e.FunctionModule = strOptPtr(c.FunctionModule)
		e.FunctionDescription = strOptPtr(c.FunctionDescription)
		e.FunctionInitializerGroup = strOptPtr(c.FunctionInitializerGroup)
		e.FunctionName = c.FunctionName

		e.StreamKey = strOptPtr(c.StreamKey)
		e.ConsumerGroup = strOptPtr(c.ConsumerGroup)
		e.ConsumerName = strOptPtr(c.ConsumerName)
		e.CreateConsumerGroup = boolOptPtr(c.CreateConsumerGroup)
		e.GroupStartId = strOptPtr(c.GroupStartId)
		e.ReadCount = intOptPtr(c.ReadCount)
		e.ReadBlockMs = intOptPtr(c.ReadBlockMs)
		e.ClaimIdleMs = intOptPtr(c.ClaimIdleMs)
		e.ClaimIntervalMs = intOptPtr(c.ClaimIntervalMs)
		e.CreateStream = boolOptPtr(c.CreateStream)
		e.PublisherMaxInFlight = intOptPtr(c.PublisherMaxInFlight)
	case *PulsarEndpointConfig:
		e.Enabled = boolOptPtr(c.Enabled)
		e.PublicFunction = boolOptPtr(c.PublicFunction)
		e.FunctionPackage = strOptPtr(c.FunctionPackage)
		e.FunctionModule = strOptPtr(c.FunctionModule)
		e.FunctionDescription = strOptPtr(c.FunctionDescription)
		e.FunctionInitializerGroup = strOptPtr(c.FunctionInitializerGroup)
		e.FunctionName = c.FunctionName

		e.Topic = strOptPtr(c.Topic)
		e.SubscriptionName = strOptPtr(c.SubscriptionName)
		e.CreateTopic = boolOptPtr(c.CreateTopic)
		e.CreateSubscription = boolOptPtr(c.CreateSubscription)
		e.Partitions = intOptPtr(c.Partitions)
		e.ReceiverQueueSize = intOptPtr(c.ReceiverQueueSize)
		e.NegativeAckRedeliveryDelayMs = intOptPtr(c.NegativeAckRedeliveryDelayMs)
		e.PublisherMaxInFlight = intOptPtr(c.PublisherMaxInFlight)
		if c.SubscriptionType != "" {
			v := c.SubscriptionType
			e.SubscriptionType = &v
		}
		if c.SubscriptionInitialPosition != "" {
			v := c.SubscriptionInitialPosition
			e.SubscriptionInitialPosition = &v
		}
	case *CronEndpointConfig:
		e.Enabled = boolOptPtr(c.Enabled)
		e.Schedule = strOptPtr(c.Schedule)
		e.Timezone = strOptPtr(c.Timezone)
		if c.OverlapPolicy != "" {
			p := c.OverlapPolicy
			e.OverlapPolicy = &p
		}
		if c.MissedRunPolicy != "" {
			p := c.MissedRunPolicy
			e.MissedRunPolicy = &p
		}
		e.FunctionName = c.FunctionName
		e.FunctionPackage = strOptPtr(c.FunctionPackage)
		e.FunctionModule = strOptPtr(c.FunctionModule)
		e.FunctionDescription = strOptPtr(c.FunctionDescription)
		e.FunctionInitializerGroup = strOptPtr(c.FunctionInitializerGroup)
		e.PublicFunction = boolOptPtr(c.PublicFunction)
	case *TemporalEndpointConfig:
		e.Enabled = boolOptPtr(c.Enabled)
		e.TaskQueue = strOptPtr(c.TaskQueue)
		if c.TemporalExecutionType != "" {
			executionType := c.TemporalExecutionType
			e.TemporalExecutionType = &executionType
		}
		e.Schedule = strOptPtr(c.Schedule)
		e.ScheduleId = strOptPtr(c.ScheduleID)
		e.Timezone = strOptPtr(c.Timezone)
		if c.OverlapPolicy != "" {
			p := c.OverlapPolicy
			e.OverlapPolicy = &p
		}
		if c.MissedRunPolicy != "" {
			p := c.MissedRunPolicy
			e.MissedRunPolicy = &p
		}
		e.WorkflowExecutionTimeout = intOptPtr(c.WorkflowExecutionTimeout)
		e.MaxConcurrentActivities = intOptPtr(c.MaxConcurrentActivities)
		e.MaxConcurrentWorkflowTasks = intOptPtr(c.MaxConcurrentWorkflowTasks)
		e.ActivityStartToCloseTimeout = intOptPtr(c.ActivityStartToCloseTimeout)
		e.ActivityHeartbeatTimeout = intOptPtr(c.ActivityHeartbeatTimeout)
		e.MaximumAttempts = intOptPtr(c.MaximumAttempts)
		e.FunctionName = c.FunctionName
		e.FunctionPackage = strOptPtr(c.FunctionPackage)
		e.FunctionModule = strOptPtr(c.FunctionModule)
		e.FunctionDescription = strOptPtr(c.FunctionDescription)
		e.FunctionInitializerGroup = strOptPtr(c.FunctionInitializerGroup)
		e.PublicFunction = boolOptPtr(c.PublicFunction)
	case *CustomEndpointConfig:
		e.Enabled = boolOptPtr(c.Enabled)
		e.FunctionName = c.FunctionName
		e.FunctionPackage = strOptPtr(c.FunctionPackage)
		e.FunctionModule = strOptPtr(c.FunctionModule)
		e.FunctionDescription = strOptPtr(c.FunctionDescription)
		e.FunctionInitializerGroup = strOptPtr(c.FunctionInitializerGroup)
		e.PublicFunction = boolOptPtr(c.PublicFunction)
	}
	return e
}

func LinkConfigToAPI(l *LinkConfig) api.Link {
	link := api.Link{
		From:          l.From,
		To:            l.To,
		CallSemantics: api.CallSemanticsInherited,
	}
	if l.Order > 0 {
		link.Order = &l.Order
	}
	if l.CallSemantics != nil {
		if cs := l.CallSemantics.Get(); cs != nil {
			link.CallSemantics = cs.GetType()
		}
		switch {
		case l.CallSemantics.TaskPool != nil:
			link.PoolName = strOptPtr(l.CallSemantics.TaskPool.PoolName)
		case l.CallSemantics.PriorityTaskPool != nil:
			link.PoolName = strOptPtr(l.CallSemantics.PriorityTaskPool.PoolName)
			p := l.CallSemantics.PriorityTaskPool.Priority
			link.Priority = &p
		}
	}
	return link
}

func typeConfigToAPI(t *TypeConfig) api.Type {
	at := api.Type{
		Name: t.Name,
		Type: t.Type,
	}
	if t.TypeDefinition != "" || t.TypeImport != "" {
		at.Bindings = &map[string]api.NativeTypeBinding{"go": {
			Definition: strOptPtr(t.TypeDefinition), Import: strOptPtr(t.TypeImport), Package: strOptPtr(t.Package),
		}}
	}
	at.ValueType = strOptPtr(t.ValueType)
	at.KeyType = strOptPtr(t.KeyType)
	at.Package = strOptPtr(t.Package)
	at.Module = strOptPtr(t.Module)
	if t.DefinitionFormat != 0 {
		df := t.DefinitionFormat
		at.DefinitionFormat = &df
	}
	at.PublicType = boolOptPtr(t.PublicType)
	at.TransferByValue = boolOptPtr(t.TransferByValue)
	at.UseAlias = boolOptPtr(t.UseAlias)
	return at
}

func strOptPtr(s string) *string {
	if s == "" {
		return nil
	}
	return &s
}

func intOptPtr(i int) *int {
	if i == 0 {
		return nil
	}
	return &i
}

func boolOptPtr(b bool) *bool {
	if !b {
		return nil
	}
	return &b
}

func joinStorageSettingsToAPI(storage JoinStorageConfig) *api.JoinStorageSettings {
	switch s := storage.(type) {
	case *RocksDBJoinStorageConfig:
		return &api.JoinStorageSettings{Rocksdb: &api.RocksDBJoinStorageSettings{Path: strOptPtr(s.Path)}}
	case *AerospikeJoinStorageConfig:
		return &api.JoinStorageSettings{Aerospike: &api.AerospikeJoinStorageSettings{
			Hosts: strOptPtr(s.Hosts), Namespace: strOptPtr(s.Namespace), Set: strOptPtr(s.Set),
			Username: strOptPtr(s.Username), TimeoutMs: intOptPtr(s.TimeoutMs),
		}}
	default:
		return nil
	}
}
