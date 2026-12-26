package config

import (
	"testing"

	"github.com/stretchr/testify/require"
	"gopkg.in/yaml.v3"

	"github.com/gorundebug/servicelib/api"
)

func TestAppToYamlWritesVisualFieldsOnlyBelowAppearance(t *testing.T) {
	pipeline := "main"
	app := &api.StreamApp{
		Services: []api.Service{{
			Id: 1, Name: "Order Service", Color: "#123456",
		}},
		Streams: []api.Stream{{
			Id: 1, IdService: 1, Name: "Input", Pipeline: &pipeline,
			Type: api.TransformationTypeInput, XPos: 12.5, YPos: -7,
		}},
	}

	data, err := AppToYaml(app)
	require.NoError(t, err)
	var document map[string]any
	require.NoError(t, yaml.Unmarshal(data, &document))
	service := document["services"].(map[string]any)["orderService"].(map[string]any)
	require.NotContains(t, service, "color")
	stream := service["pipelines"].(map[string]any)["main"].(map[string]any)["input"].(map[string]any)
	require.NotContains(t, stream, "xPos")
	require.NotContains(t, stream, "yPos")
	appearance := service["appearance"].(map[string]any)
	require.Equal(t, "#123456", appearance["color"])
	position := appearance["pipelines"].(map[string]any)["main"].(map[string]any)["input"].(map[string]any)
	require.Equal(t, 12.5, position["x"])
	require.EqualValues(t, -7, position["y"])
}

func TestProcessVisualStyleSurvivesRuntimeAPIAndYAML(t *testing.T) {
	for _, style := range []api.VisualStyle{"", api.Admit, api.Account} {
		process := &ProcessStreamConfig{ID: 1, IdService: 1, Name: "Process", Pipeline: "main", VisualStyle: style}
		stream := StreamConfigToAPI(process)
		yamlData, err := AppToYaml(&api.StreamApp{
			Services: []api.Service{{Id: 1, Name: "Service"}},
			Streams:  []api.Stream{stream},
		})
		require.NoError(t, err)
		if style == "" {
			require.Nil(t, stream.VisualStyle)
			require.NotContains(t, string(yamlData), "visualStyle:")
		} else {
			require.Equal(t, style, *stream.VisualStyle)
			require.Contains(t, string(yamlData), "visualStyle: "+string(style))
		}
	}
}

func TestDeclaredCallsAreWrittenByStreamKey(t *testing.T) {
	calls, endpointID, outside, pipeline := []int{2, 9}, 5, []int{9}, "main"
	data, err := AppToYaml(&api.StreamApp{
		Services: []api.Service{{Id: 1, Name: "Service"}},
		Streams: []api.Stream{
			{Id: 1, IdService: 1, Pipeline: &pipeline, Name: "Decide", Type: api.TransformationTypeMap, IdCalls: &calls},
			{Id: 2, IdService: 1, Pipeline: &pipeline, Name: "Lookup Customer", Type: api.TransformationTypeSubStream},
			{Id: 3, IdService: 1, Pipeline: &pipeline, Name: "Notify", Type: api.TransformationTypeMap, IdCalls: &outside},
			{Id: 4, IdService: 1, Pipeline: &pipeline, Name: "Receive", Type: api.TransformationTypeInput, IdEndpoint: &endpointID},
		},
		DataConnectors: []api.DataConnector{{Id: 6, Name: "Api", Type: api.DataConnectorTypeHTTP}},
		Endpoints:      []api.Endpoint{{Id: 5, IdDataConnector: 6, Name: "Orders", FunctionName: "Orders", IdCalls: &calls}},
	})
	require.NoError(t, err)
	var document map[string]any
	require.NoError(t, yaml.Unmarshal(data, &document))
	streams := document["services"].(map[string]any)["service"].(map[string]any)["pipelines"].(map[string]any)["main"].(map[string]any)
	require.Equal(t, []any{"lookupCustomer"}, streams["decide"].(map[string]any)["calls"])
	require.NotContains(t, streams["notify"], "calls")
	endpoint := document["dataConnectors"].(map[string]any)["api"].(map[string]any)["endpoints"].(map[string]any)["orders"].(map[string]any)
	require.Equal(t, []any{"lookupCustomer"}, endpoint["calls"])
}
