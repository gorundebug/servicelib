package config

import (
	"encoding/json"
	"github.com/go-viper/mapstructure/v2"
	"github.com/stretchr/testify/require"
	"gopkg.in/yaml.v3"
	"testing"
	"time"
)

func TestTypedPropertiesPreserveArbitraryValues(t *testing.T) {
	const source = "id: 7\nname: tick\ncustom:\n  sequence: [true, null, 3, hello]\n  delay: 250us\nlarge: 18446744073709551615\nbroken: text\nnullValue: null\nmillis: 0.125\n"
	var config CronEndpointConfig
	require.NoError(t, yaml.Unmarshal([]byte(source), &config))
	require.Equal(t, 7, config.ID)
	p := config.Properties()
	n, present, err := p.Uint64("large")
	require.NoError(t, err)
	require.True(t, present)
	require.Equal(t, ^uint64(0), n)
	_, present, err = p.Int("missing")
	require.NoError(t, err)
	require.False(t, present)
	_, present, err = p.Int("broken")
	require.Error(t, err)
	require.True(t, present)
	require.True(t, p.Has("nullValue"))
	require.True(t, p.IsNull("nullValue"))
	_, present, err = p.String("nullValue")
	require.Error(t, err)
	require.True(t, present)
	object, present, err := p.Object("custom")
	require.NoError(t, err)
	require.True(t, present)
	delay, _, err := object.Duration("delay")
	require.NoError(t, err)
	require.Equal(t, 250*time.Microsecond, delay)
	delay, _, err = p.Duration("millis")
	require.NoError(t, err)
	require.Equal(t, 125*time.Microsecond, delay)
	array, _, err := object.Array("sequence")
	require.NoError(t, err)
	require.Len(t, array, 4)
	truth, err := array[0].Bool()
	require.NoError(t, err)
	require.True(t, truth)
	require.True(t, array[1].IsNull())
	_, err = array[3].Int()
	require.ErrorContains(t, err, "custom.sequence[3]")
	exported, err := yaml.Marshal(&config)
	require.NoError(t, err)
	var restored CronEndpointConfig
	require.NoError(t, yaml.Unmarshal(exported, &restored))
	require.Equal(t, config.Properties(), restored.Properties())
	var decoded CronEndpointConfig
	decoder, err := mapstructure.NewDecoder(&mapstructure.DecoderConfig{Result: &decoded, DecodeHook: PropertiesDecodeHook(), TagName: "mapstructure"})
	require.NoError(t, err)
	var values map[string]any
	require.NoError(t, yaml.Unmarshal([]byte(source), &values))
	require.NoError(t, decoder.Decode(values))
	require.Equal(t, config, decoded)
}

func TestPropertiesRejectInvalidConversions(t *testing.T) {
	p, err := DecodeProperties([]byte("fraction: 1.5\nnegative: -1\noverflow: 256\nbool: true\nnan: .nan\nquoted: '12'\ntooFine: 0.1ns\ntooLong: 99999999999999999h\n"))
	require.NoError(t, err)
	_, _, err = p.Int("fraction")
	require.Error(t, err)
	_, _, err = p.Uint("negative")
	require.Error(t, err)
	_, _, err = p.Uint8("overflow")
	require.Error(t, err)
	_, _, err = p.Int("bool")
	require.Error(t, err)
	_, _, err = p.Float64("nan")
	require.Error(t, err)
	_, _, err = p.Int("quoted")
	require.Error(t, err)
	_, _, err = p.Duration("tooFine")
	require.Error(t, err)
	_, _, err = p.Duration("tooLong")
	require.Error(t, err)
}

func TestPropertiesOverlayPreservesGeneratedTopologyDefaults(t *testing.T) {
	type root struct {
		PropertyHolder `mapstructure:"-"`
		Endpoint       CronEndpointConfig `mapstructure:"endpoint"`
	}
	defaults := root{Endpoint: CronEndpointConfig{ID: 7, Name: "Tick"}}
	defaults.Endpoint.PropertyHolder = NewPropertyHolder(Properties{}.WithString("unchanged", "default"))
	decoder, err := mapstructure.NewDecoder(&mapstructure.DecoderConfig{Result: &defaults, DecodeHook: PropertiesDecodeHook(), TagName: "mapstructure"})
	require.NoError(t, err)
	require.NoError(t, decoder.Decode(map[string]any{"endpoint": map[string]any{"schedule": "@every 1s", "customDelay": "250us"}}))
	require.Equal(t, 7, defaults.Endpoint.ID)
	require.Equal(t, "Tick", defaults.Endpoint.Name)
	require.Equal(t, "@every 1s", defaults.Endpoint.Schedule)
	value, found, err := defaults.Endpoint.Properties().String("unchanged")
	require.NoError(t, err)
	require.True(t, found)
	require.Equal(t, "default", value)
	delay, found, err := defaults.Endpoint.Properties().Duration("customDelay")
	require.NoError(t, err)
	require.True(t, found)
	require.Equal(t, 250*time.Microsecond, delay)
}

func TestPropertiesJSONSnapshotPreservesNestedValues(t *testing.T) {
	var original CronEndpointConfig
	require.NoError(t, DecodeConfigurationOverlays(&original, []byte("id: 7\nname: tick\nschedule: '@every 1s'\nmaxPageSize: 18446744073709551615\ncustomDelay: 250us\nnullable: null\noptions:\n  MixedCase: yes\nitems:\n  - ItemID: 42\n")))
	encoded, err := json.Marshal(original)
	require.NoError(t, err)
	var restored CronEndpointConfig
	require.NoError(t, json.Unmarshal(encoded, &restored))
	require.Equal(t, original.ID, restored.ID)
	require.Equal(t, original.Schedule, restored.Schedule)
	value, found, err := restored.Properties().Uint64("maxPageSize")
	require.NoError(t, err)
	require.True(t, found)
	require.Equal(t, ^uint64(0), value)
	delay, found, err := restored.Properties().Duration("customDelay")
	require.NoError(t, err)
	require.True(t, found)
	require.Equal(t, 250*time.Microsecond, delay)
	_, found, err = restored.Properties().Int("nullable")
	require.True(t, found)
	require.Error(t, err)
	object, found, err := restored.Properties().Object("options")
	require.NoError(t, err)
	require.True(t, found)
	label, found, err := object.String("MixedCase")
	require.NoError(t, err)
	require.True(t, found)
	require.Equal(t, "yes", label)
	items, found, err := restored.Properties().Array("items")
	require.NoError(t, err)
	require.True(t, found)
	require.Len(t, items, 1)
	item, err := items[0].Object()
	require.NoError(t, err)
	id, found, err := item.Int("ItemID")
	require.NoError(t, err)
	require.True(t, found)
	require.Equal(t, 42, id)
}

func TestConfigurationOverlaysPreserveCaseAndMerge(t *testing.T) {
	type root struct {
		PropertyHolder `mapstructure:"-"`
		Endpoint       CronEndpointConfig `mapstructure:"endpoint"`
	}
	cfg := root{Endpoint: CronEndpointConfig{ID: 42}}
	require.NoError(t, DecodeConfigurationOverlays(&cfg,
		[]byte("RootKey: original\nendpoint:\n  maxPageSize: 10\n  options:\n    KeepCase: retained\n    ChangeCase: before\n  items: [{ItemID: 1}]\n"),
		[]byte("RootKey: updated\nendpoint:\n  maxPageSize: 20\n  options:\n    ChangeCase: after\n  items: [{ItemID: 2}]\n")))
	require.Equal(t, 42, cfg.Endpoint.ID)
	value, found, err := cfg.Properties().String("RootKey")
	require.NoError(t, err)
	require.True(t, found)
	require.Equal(t, "updated", value)
	count, found, err := cfg.Endpoint.Properties().Int("maxPageSize")
	require.NoError(t, err)
	require.True(t, found)
	require.Equal(t, 20, count)
	_, found, err = cfg.Endpoint.Properties().Int("maxpagesize")
	require.NoError(t, err)
	require.False(t, found)
	object, found, err := cfg.Endpoint.Properties().Object("options")
	require.NoError(t, err)
	require.True(t, found)
	for key, expected := range map[string]string{"KeepCase": "retained", "ChangeCase": "after"} {
		value, found, err := object.String(key)
		require.NoError(t, err)
		require.True(t, found)
		require.Equal(t, expected, value)
	}
	items, found, err := cfg.Endpoint.Properties().Array("items")
	require.NoError(t, err)
	require.True(t, found)
	require.Len(t, items, 1)
	item, err := items[0].Object()
	require.NoError(t, err)
	id, found, err := item.Int("ItemID")
	require.NoError(t, err)
	require.True(t, found)
	require.Equal(t, 2, id)
}

func TestJSONSnapshotExportsNumericYAML(t *testing.T) {
	var cfg CronEndpointConfig
	require.NoError(t, json.Unmarshal([]byte(`{"ID":7,"maxPageSize":18446744073709551615,"delay":0.125,"nested":{"Count":30},"items":[{"ItemID":42}]}`), &cfg))
	encoded, err := yaml.Marshal(cfg)
	require.NoError(t, err)
	var restored CronEndpointConfig
	require.NoError(t, yaml.Unmarshal(encoded, &restored))
	maximum, present, err := restored.Properties().Uint64("maxPageSize")
	require.NoError(t, err)
	require.True(t, present)
	require.Equal(t, ^uint64(0), maximum)
	delay, present, err := restored.Properties().Duration("delay")
	require.NoError(t, err)
	require.True(t, present)
	require.Equal(t, 125*time.Microsecond, delay)
	object, present, err := restored.Properties().Object("nested")
	require.NoError(t, err)
	require.True(t, present)
	count, present, err := object.Int("Count")
	require.NoError(t, err)
	require.True(t, present)
	require.Equal(t, 30, count)
	items, present, err := restored.Properties().Array("items")
	require.NoError(t, err)
	require.True(t, present)
	require.Len(t, items, 1)
	item, err := items[0].Object()
	require.NoError(t, err)
	id, present, err := item.Int("ItemID")
	require.NoError(t, err)
	require.True(t, present)
	require.Equal(t, 42, id)
}

func TestConfigurationJSONUsesCanonicalNamesAndTypedFieldPriority(t *testing.T) {
	cfg := CronEndpointConfig{ID: 7, Name: "tick", IdDataConnector: 3, Schedule: "@every 1s"}
	cfg.PropertyHolder = NewPropertyHolder(Properties{}.WithString("name", "shadow").WithString("CustomKey", "retained"))
	encoded, err := json.Marshal(cfg)
	require.NoError(t, err)
	var fields map[string]json.RawMessage
	require.NoError(t, json.Unmarshal(encoded, &fields))
	require.Contains(t, fields, "id")
	require.Contains(t, fields, "idDataConnector")
	require.NotContains(t, fields, "ID")
	require.NotContains(t, fields, "IdDataConnector")
	require.JSONEq(t, `"tick"`, string(fields["name"]))
	require.JSONEq(t, `"retained"`, string(fields["CustomKey"]))
}
