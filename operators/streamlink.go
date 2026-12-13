/*
 * Copyright (c) 2024 Sergey Alexeev
 * Email: sergeyalexeev@yahoo.com
 *
 *  Licensed under the MIT License. See the [LICENSE](https://opensource.org/licenses/MIT) file for details.
 */

package operators

import (
	"github.com/gorundebug/servicelib/runtime"
	"github.com/gorundebug/servicelib/runtime/config"
	"github.com/gorundebug/servicelib/runtime/environment"
)

type configuredStream interface {
	runtime.Stream
	GetConfig() config.StreamConfig
}

// streamLink delegates metadata and runtime configuration to its parent.
type streamLink struct {
	stream configuredStream
}

func (s *streamLink) GetID() int {
	return s.stream.GetID()
}

func (s *streamLink) GetName() string {
	return s.stream.GetName()
}

func (s *streamLink) GetPipelineName() string {
	return s.stream.GetPipelineName()
}

func (s *streamLink) GetComponentName() string {
	return s.stream.GetComponentName()
}

func (s *streamLink) GetEnvironment() environment.ServiceEnvironment {
	return s.stream.GetEnvironment()
}

func (s *streamLink) GetConfig() config.StreamConfig {
	return s.stream.GetConfig()
}

func (s *streamLink) GetTransformationName() string {
	return s.stream.GetTransformationName()
}

func (s *streamLink) GetTypeName() string {
	return s.stream.GetTypeName()
}

func (s *streamLink) Build() error {
	return nil
}
