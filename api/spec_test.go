package api

import (
	"testing"

	"go.yaml.in/yaml/v3"
)

// callSemantics defines how a Link delivers; the removed async flag must not return.
func TestLinkHasNoAsyncProperty(t *testing.T) {
	var spec struct {
		Components struct {
			Schemas map[string]struct {
				Properties map[string]any `yaml:"properties"`
			} `yaml:"schemas"`
		} `yaml:"components"`
	}
	if err := yaml.Unmarshal(Spec(), &spec); err != nil {
		t.Fatalf("parse embedded API schema: %v", err)
	}

	properties := spec.Components.Schemas["Link"].Properties
	if _, exists := properties["callSemantics"]; !exists {
		t.Fatal("Link.callSemantics is missing")
	}
	if _, exists := properties["async"]; exists {
		t.Fatal("Link.async must not exist")
	}
}
