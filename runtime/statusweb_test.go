package runtime

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/gorundebug/servicelib/api"
	"github.com/gorundebug/servicelib/runtime/config"
)

func TestStatusPageRefreshesLiveCounters(t *testing.T) {
	require.True(t, strings.Contains(string(statusHtml), "new vis.DataSet"))
	require.True(t, strings.Contains(
		string(statusHtml),
		"window.setTimeout(refreshNetwork, 1000)",
	))
}

func TestStatusIconsMatchGraphDesignerEndpointOverrides(t *testing.T) {
	runtimeConfig, err := config.NewRuntimeConfig(&testConnectorConfig{})
	require.NoError(t, err)

	input := &config.InputStreamConfig{IdEndpoint: 1}
	sink := &config.SinkStreamConfig{IdEndpoint: 1}

	require.Equal(t, mdiAPI, statusIconPath(runtimeConfig, input))
	require.Equal(t, mdiCallMade, statusIconPath(runtimeConfig, sink))
	require.True(t, statusIconIsAPI(runtimeConfig, input))
	require.True(t, statusIconIsAPI(runtimeConfig, sink))
	require.Contains(t, makeNodeImageURI(mdiAPI, "#0050FF", true), "rx=%2230%22")
	require.Contains(t, makeNodeImageSelectedURI(mdiAPI, "#0050FF", true), "rx=%2228%22")
	require.Contains(t, makeNodeImageURI(mdiFunction, "#0050FF", false), "rx=%2210%22")
}

func TestStatusProcessVisualStyles(t *testing.T) {
	process := &config.ProcessStreamConfig{}
	require.Equal(t, mdiFunction, statusIconPath(nil, process))
	require.Len(t, processVisualIcons, 20)
	for style, icon := range processVisualIcons {
		process.VisualStyle = style
		require.Equal(t, icon, statusIconPath(nil, process))
	}
	process.VisualStyle = api.VisualStyle("unknown")
	require.Equal(t, mdiFunction, statusIconPath(nil, process))
}
