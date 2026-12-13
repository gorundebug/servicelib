package config

import (
	"bytes"
	"encoding/json"
	"fmt"
	"reflect"
	"strings"
)

// EncodeConfigurationJSON preserves the existing JSON names of typed fields,
// merging private arbitrary properties at the same level. Pass a method-free
// alias of the concrete configuration to avoid recursively invoking its codec.
func EncodeConfigurationJSON(fields any, properties Properties) ([]byte, error) {
	encoded, err := json.Marshal(fields)
	if err != nil {
		return nil, err
	}
	var values map[string]json.RawMessage
	if err := json.Unmarshal(encoded, &values); err != nil {
		return nil, err
	}
	if values == nil {
		values = map[string]json.RawMessage{}
	}
	known := configurationJSONFields(reflect.TypeOf(fields))
	for key, value := range properties.values {
		if _, exists := known[strings.ToLower(key)]; exists {
			continue
		}
		encoded, err := json.Marshal(value)
		if err != nil {
			return nil, err
		}
		values[key] = encoded
	}
	return json.Marshal(values)
}

// DecodeConfigurationJSON is the snapshot codec for SDK and generated configs.
// Typed fields use encoding/json unchanged; unknown values use json.Number so
// uint64 and nanosecond-precision inputs do not first round through float64.
func DecodeConfigurationJSON(data []byte, target any) error {
	owner, ok := target.(propertyOwner)
	if !ok {
		return fmt.Errorf("configuration JSON target must own properties")
	}
	if err := json.Unmarshal(data, target); err != nil {
		return err
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(data, &fields); err != nil {
		return err
	}
	known := configurationJSONFields(reflect.TypeOf(target))
	values := map[string]any{}
	for key, value := range owner.Properties().values {
		values[key] = value
	}
	for key, encoded := range fields {
		if _, exists := known[strings.ToLower(key)]; exists {
			continue
		}
		var value any
		decoder := json.NewDecoder(bytes.NewReader(encoded))
		decoder.UseNumber()
		if err := decoder.Decode(&value); err != nil {
			return err
		}
		values[key] = value
	}
	owner.setPropertyValues(values)
	return nil
}

func configurationJSONFields(t reflect.Type) map[string]struct{} {
	keys := map[string]struct{}{}
	var visit func(reflect.Type)
	visit = func(t reflect.Type) {
		for t.Kind() == reflect.Pointer {
			t = t.Elem()
		}
		if t.Kind() != reflect.Struct {
			return
		}
		for index := 0; index < t.NumField(); index++ {
			field := t.Field(index)
			if field.PkgPath != "" {
				continue
			}
			name, _, _ := strings.Cut(field.Tag.Get("json"), ",")
			if name == "-" {
				continue
			}
			nested := field.Type
			for nested.Kind() == reflect.Pointer {
				nested = nested.Elem()
			}
			if field.Anonymous && name == "" && nested.Kind() == reflect.Struct {
				visit(nested)
				continue
			}
			if name == "" {
				name = field.Name
			}
			keys[strings.ToLower(name)] = struct{}{}
		}
	}
	visit(t)
	return keys
}
