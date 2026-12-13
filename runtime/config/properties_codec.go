package config

import (
	"encoding/json"
	"fmt"
	"math/big"
	"reflect"
	"strconv"

	"github.com/go-viper/mapstructure/v2"
	"gopkg.in/yaml.v3"
)

// PropertyHolder provides the typed Properties view to configurations. Storage is
// private; arbitrary YAML keys are populated by the configuration codec.
type PropertyHolder struct{ properties Properties }

func (h *PropertyHolder) Properties() Properties { return h.properties }

func (h *PropertyHolder) setPropertyValues(values map[string]any) {
	h.properties = Properties{values: values}
}

// DecodeConfigurationOverlays preserves arbitrary property names, including
// case, through startup and reload. Maps merge recursively; arrays/scalars are
// replaced. The target already contains generated topology defaults.
func DecodeConfigurationOverlays(target any, documents ...[]byte) error {
	values := map[string]any{}
	for index, document := range documents {
		var overlay map[string]any
		if err := yaml.Unmarshal(document, &overlay); err != nil {
			return fmt.Errorf("configuration document %d: %w", index+1, err)
		}
		mergeConfigurationValues(values, overlay)
	}
	return decodeConfigurationValues(values, target)
}

func mergeConfigurationValues(target, overlay map[string]any) {
	for key, value := range overlay {
		previous, previousMap := target[key].(map[string]any)
		next, nextMap := value.(map[string]any)
		if previousMap && nextMap {
			mergeConfigurationValues(previous, next)
		} else {
			target[key] = value
		}
	}
}

func decodeConfigurationValues(values map[string]any, target any) error {
	decoder, err := mapstructure.NewDecoder(&mapstructure.DecoderConfig{Result: target, TagName: "mapstructure", WeaklyTypedInput: true, DecodeHook: PropertiesDecodeHook()})
	if err != nil {
		return err
	}
	return decoder.Decode(values)
}

type propertyOwner interface {
	Properties() Properties
	setPropertyValues(map[string]any)
}

var propertyOwnerType = reflect.TypeOf((*propertyOwner)(nil)).Elem()

// PropertiesDecodeHook preserves unknown fields in the typed reader, including
// generated root configurations. It retains the existing typed-field duration and list conversions.
func PropertiesDecodeHook() mapstructure.DecodeHookFunc {
	return mapstructure.ComposeDecodeHookFunc(propertiesDecodeHook(nil), mapstructure.StringToTimeDurationHookFunc(), mapstructure.StringToSliceHookFunc(","))
}
func propertiesDecodeHook(skip reflect.Type) mapstructure.DecodeHookFuncValue {
	first := true
	return func(from, to reflect.Value) (any, error) {
		data := from.Interface()
		if first && to.Type() == skip {
			first = false
			return data, nil
		}
		if to.Kind() != reflect.Struct || !reflect.PointerTo(to.Type()).Implements(propertyOwnerType) || from.Kind() != reflect.Map {
			return data, nil
		}
		target := reflect.New(to.Type())
		// Decode an overlay into the supplied defaults, not a zero value. Generated
		// configs keep topology IDs/names in defaults, outside the YAML overlay.
		target.Elem().Set(to)
		metadata := new(mapstructure.Metadata)
		decoder, err := mapstructure.NewDecoder(&mapstructure.DecoderConfig{
			Result: target.Interface(), Metadata: metadata, TagName: "mapstructure", WeaklyTypedInput: true,
			DecodeHook: mapstructure.ComposeDecodeHookFunc(propertiesDecodeHook(to.Type()), mapstructure.StringToTimeDurationHookFunc(), mapstructure.StringToSliceHookFunc(",")),
		})
		if err != nil {
			return nil, err
		}
		if err = decoder.Decode(data); err != nil {
			return nil, err
		}
		remaining := map[string]any{}
		for key, value := range target.Interface().(propertyOwner).Properties().values {
			remaining[key] = value
		}
		input := reflect.ValueOf(data)
		// Metadata may contain paths for nested objects. Only direct map keys belong
		// to this holder; nested configuration holders collect their own extras.
		for _, key := range metadata.Unused {
			k := reflect.ValueOf(key)
			if !k.Type().AssignableTo(input.Type().Key()) {
				continue
			}
			value := input.MapIndex(k)
			if value.IsValid() {
				remaining[key] = value.Interface()
			}
		}
		target.Interface().(propertyOwner).setPropertyValues(remaining)
		return target.Elem().Interface(), nil
	}
}

// DecodeProperties reads a standalone YAML mapping without an untyped accessor.
// This also provides a way to construct properties for programmatic configs.
func DecodeProperties(data []byte) (Properties, error) {
	var values map[string]any
	if err := yaml.Unmarshal(data, &values); err != nil {
		return Properties{}, err
	}
	return Properties{values: values}, nil
}

// DecodeConfigurationYAML is the codec entry point for generated configurations.
// The target must retain mapstructure tags matching its YAML fields.
func DecodeConfigurationYAML(unmarshal func(any) error, target any) error {
	var values map[string]any
	if err := unmarshal(&values); err != nil {
		return err
	}
	return decodeConfigurationValues(values, target)
}

// EncodeConfigurationYAML merges private arbitrary keys into a generated wire
// record. It is a serialization operation, not a raw property accessor.
func EncodeConfigurationYAML(fields any, properties Properties) (any, error) {
	encoded, err := yaml.Marshal(fields)
	if err != nil {
		return nil, err
	}
	var values map[string]any
	if err = yaml.Unmarshal(encoded, &values); err != nil {
		return nil, err
	}
	for key, value := range properties.values {
		if _, known := values[key]; !known {
			converted, err := propertyYAMLValue(value, key)
			if err != nil {
				return nil, err
			}
			values[key] = converted
		}
	}
	return values, nil
}

func NewPropertyHolder(properties Properties) PropertyHolder {
	return PropertyHolder{properties: properties}
}

// JSON numbers must remain YAML numbers, including values nested in objects and
// arrays. Refuse an export that would silently round an unsupported number.
func propertyYAMLValue(value any, path string) (any, error) {
	switch value := value.(type) {
	case json.Number:
		rational, ok := new(big.Rat).SetString(string(value))
		if !ok {
			return nil, &PropertyError{Path: path, Expected: "finite YAML number"}
		}
		if rational.IsInt() {
			integer := rational.Num()
			if integer.IsInt64() {
				return integer.Int64(), nil
			}
			if integer.IsUint64() {
				return integer.Uint64(), nil
			}
		}
		number, err := strconv.ParseFloat(string(value), 64)
		if err == nil {
			restored, ok := new(big.Rat).SetString(strconv.FormatFloat(number, 'g', -1, 64))
			if ok && restored.Cmp(rational) == 0 {
				return number, nil
			}
		}
		return nil, &PropertyError{Path: path, Expected: "YAML number without precision loss"}
	case map[string]any:
		converted := make(map[string]any, len(value))
		for key, item := range value {
			result, err := propertyYAMLValue(item, path+"."+key)
			if err != nil {
				return nil, err
			}
			converted[key] = result
		}
		return converted, nil
	case []any:
		converted := make([]any, len(value))
		for index, item := range value {
			result, err := propertyYAMLValue(item, fmt.Sprintf("%s[%d]", path, index))
			if err != nil {
				return nil, err
			}
			converted[index] = result
		}
		return converted, nil
	default:
		return value, nil
	}
}
