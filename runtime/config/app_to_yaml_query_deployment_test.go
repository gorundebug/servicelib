package config

import (
	"encoding/json"
	"testing"

	"github.com/gorundebug/servicelib/api"
	"github.com/stretchr/testify/require"
	"gopkg.in/yaml.v3"
)

func TestAppToYamlPreservesDeployment(t *testing.T) {
	const policy = `{"kubernetes":{"terminationGracePeriodSeconds":0,"command":[],"resources":{},"probes":{"readiness":{"enabled":false,"spec":{"httpGet":{"path":"/ready","port":"http"}}}},"securityContext":{"runAsNonRoot":false},"secretEnv":{"TOKEN":{"name":"existing","key":"token","optional":false}},"extraVolumes":[{"name":"cache","emptyDir":{}}]}}`
	var app api.StreamApp
	require.NoError(t, json.Unmarshal([]byte(`{"settings":{"name":"Example","deployment":`+policy+`},"services":[{"id":1,"name":"Worker","deployment":`+policy+`}]}`), &app))
	data, err := AppToYaml(&app)
	require.NoError(t, err)
	var doc map[string]any
	require.NoError(t, yaml.Unmarshal(data, &doc))
	for _, owner := range []map[string]any{doc["settings"].(map[string]any), doc["services"].(map[string]any)["worker"].(map[string]any)} {
		got, err := json.Marshal(owner["deployment"])
		require.NoError(t, err)
		require.JSONEq(t, policy, string(got))
	}
	app.Settings.Deployment = nil
	app.Services[0].Deployment = nil
	data, err = AppToYaml(&app)
	require.NoError(t, err)
	require.NotContains(t, string(data), "deployment:")
}

func TestAppToYamlPreservesQueryOptions(t *testing.T) {
	var app api.StreamApp
	require.NoError(t, json.Unmarshal([]byte(`{"settings":{"name":"Queries"},"dataConnectors":[{"id":1,"name":"Database","connectionString":"${DATABASE_URL}"},{"id":2,"name":"Storage","region":"us-east-1","forcePathStyle":false}],"endpoints":[{"id":10,"idDataConnector":1,"name":"Rows","queryOperation":"Rows","sqlFile":"queries/items.sql","fetchSize":0},{"id":20,"idDataConnector":2,"name":"Objects","queryOperation":"ListObjects","bucket":"test-bucket"}]}`), &app))
	data, err := AppToYaml(&app)
	require.NoError(t, err)
	var doc map[string]any
	require.NoError(t, yaml.Unmarshal(data, &doc))
	connectors := doc["dataConnectors"].(map[string]any)
	db := connectors["database"].(map[string]any)
	require.Equal(t, "${DATABASE_URL}", db["connectionString"])
	rows := db["endpoints"].(map[string]any)["rows"].(map[string]any)
	require.Equal(t, "Rows", rows["queryOperation"])
	require.Equal(t, "queries/items.sql", rows["sqlFile"])
	require.Equal(t, 0, rows["fetchSize"])
	storage := connectors["storage"].(map[string]any)
	require.Equal(t, false, storage["forcePathStyle"])
	require.Equal(t, "us-east-1", storage["region"])
	objects := storage["endpoints"].(map[string]any)["objects"].(map[string]any)
	require.Equal(t, "ListObjects", objects["queryOperation"])
	require.Equal(t, "test-bucket", objects["bucket"])
}
