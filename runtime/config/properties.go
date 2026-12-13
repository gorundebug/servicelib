package config

import (
	"encoding/json"
	"fmt"
	"math"
	"math/big"
	"reflect"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"time"
)

// Properties is an immutable view of arbitrary configuration keys. Reads return
// (zero, false, nil) for a missing key and (zero, true, error) for an invalid value.
// Objects and arrays preserve arbitrary nested values without exposing raw maps.
type Properties struct {
	values map[string]any
	path   string
}

// PropertyValue is a typed view of an array element. Its backing value is private.
type PropertyValue struct {
	value any
	path  string
}

// PropertyError identifies the key (including nested array indices), never its
// potentially sensitive value.
type PropertyError struct {
	Path     string
	Expected string
}

func (e *PropertyError) Error() string {
	return fmt.Sprintf("property %q: expected %s", e.Path, e.Expected)
}
func (v PropertyValue) invalid(expected string) error {
	return &PropertyError{Path: v.path, Expected: expected}
}
func (p Properties) Has(name string) bool    { _, ok := p.values[name]; return ok }
func (p Properties) IsNull(name string) bool { value, ok := p.values[name]; return ok && value == nil }
func (p Properties) Keys() []string {
	keys := make([]string, 0, len(p.values))
	for key := range p.values {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	return keys
}
func (v PropertyValue) IsNull() bool { return v.value == nil }
func (v PropertyValue) String() (string, error) {
	value, ok := v.value.(string)
	if !ok {
		return "", v.invalid("string")
	}
	return value, nil
}
func (v PropertyValue) Bool() (bool, error) {
	value, ok := v.value.(bool)
	if !ok {
		return false, v.invalid("boolean")
	}
	return value, nil
}

func (v PropertyValue) number() (*big.Rat, error) {
	r := new(big.Rat)
	if n, ok := v.value.(json.Number); ok {
		if _, ok = r.SetString(string(n)); ok {
			return r, nil
		}
		return nil, v.invalid("finite number")
	}
	value := reflect.ValueOf(v.value)
	if !value.IsValid() {
		return nil, v.invalid("number")
	}
	switch value.Kind() {
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		return r.SetInt64(value.Int()), nil
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		return r.SetInt(new(big.Int).SetUint64(value.Uint())), nil
	case reflect.Float32, reflect.Float64:
		f := value.Float()
		if math.IsNaN(f) || math.IsInf(f, 0) {
			return nil, v.invalid("finite number")
		}
		if _, ok := r.SetString(strconv.FormatFloat(f, 'g', -1, value.Type().Bits())); !ok {
			return nil, v.invalid("finite number")
		}
		return r, nil
	default:
		return nil, v.invalid("number")
	}
}
func (v PropertyValue) signed(bits int) (int64, error) {
	r, err := v.number()
	if err != nil {
		return 0, err
	}
	if !r.IsInt() || !r.Num().IsInt64() {
		return 0, v.invalid("signed integer without overflow")
	}
	n := r.Num().Int64()
	if bits < 64 && (n < -(int64(1)<<(bits-1)) || n > (int64(1)<<(bits-1))-1) {
		return 0, v.invalid(fmt.Sprintf("int%d", bits))
	}
	return n, nil
}
func (v PropertyValue) unsigned(bits int) (uint64, error) {
	r, err := v.number()
	if err != nil {
		return 0, err
	}
	if !r.IsInt() || !r.Num().IsUint64() {
		return 0, v.invalid("unsigned integer without overflow")
	}
	n := r.Num().Uint64()
	if bits < 64 && n > (uint64(1)<<bits)-1 {
		return 0, v.invalid(fmt.Sprintf("uint%d", bits))
	}
	return n, nil
}
func (v PropertyValue) Float64() (float64, error) {
	r, err := v.number()
	if err != nil {
		return 0, err
	}
	f, _ := r.Float64()
	if math.IsInf(f, 0) {
		return 0, v.invalid("finite float64")
	}
	return f, nil
}
func (v PropertyValue) Float32() (float32, error) {
	f, err := v.Float64()
	if err != nil {
		return 0, err
	}
	n := float32(f)
	if math.IsInf(float64(n), 0) {
		return 0, v.invalid("finite float32")
	}
	return n, nil
}

// Duration accepts strings with ns/us/µs/ms/s/m/h units (including compound
// values such as "1m30s"), or numbers in milliseconds. Numeric values must be
// representable as a whole number of nanoseconds within time.Duration's range.
func (v PropertyValue) Duration() (time.Duration, error) {
	if text, ok := v.value.(string); ok {
		value, err := parsePropertyDuration(text)
		if err != nil {
			return 0, v.invalid("duration with units")
		}
		return value, nil
	}
	r, err := v.number()
	if err != nil {
		return 0, err
	}
	r.Mul(r, big.NewRat(int64(time.Millisecond), 1))
	if !r.IsInt() || !r.Num().IsInt64() {
		return 0, v.invalid("duration representable in nanoseconds without overflow")
	}
	return time.Duration(r.Num().Int64()), nil
}
func (v PropertyValue) Object() (Properties, error) {
	value, ok := v.value.(map[string]any)
	if !ok {
		return Properties{}, v.invalid("object")
	}
	return Properties{values: value, path: v.path}, nil
}
func (v PropertyValue) Array() ([]PropertyValue, error) {
	value := reflect.ValueOf(v.value)
	if !value.IsValid() || (value.Kind() != reflect.Slice && value.Kind() != reflect.Array) {
		return nil, v.invalid("array")
	}
	result := make([]PropertyValue, value.Len())
	for i := range result {
		result[i] = PropertyValue{value: value.Index(i).Interface(), path: fmt.Sprintf("%s[%d]", v.path, i)}
	}
	return result, nil
}
func (v PropertyValue) Int() (int, error)     { n, err := v.signed(strconv.IntSize); return int(n), err }
func (v PropertyValue) Int8() (int8, error)   { n, err := v.signed(8); return int8(n), err }
func (v PropertyValue) Int16() (int16, error) { n, err := v.signed(16); return int16(n), err }
func (v PropertyValue) Int32() (int32, error) { n, err := v.signed(32); return int32(n), err }
func (v PropertyValue) Int64() (int64, error) { n, err := v.signed(64); return int64(n), err }
func (v PropertyValue) Uint() (uint, error) {
	n, err := v.unsigned(strconv.IntSize)
	return uint(n), err
}
func (v PropertyValue) Uint8() (uint8, error)   { n, err := v.unsigned(8); return uint8(n), err }
func (v PropertyValue) Uint16() (uint16, error) { n, err := v.unsigned(16); return uint16(n), err }
func (v PropertyValue) Uint32() (uint32, error) { n, err := v.unsigned(32); return uint32(n), err }
func (v PropertyValue) Uint64() (uint64, error) { n, err := v.unsigned(64); return uint64(n), err }
func (p Properties) String(name string) (string, bool, error) {
	raw, ok := p.values[name]
	if !ok {
		var zero string
		return zero, false, nil
	}
	value, err := (PropertyValue{value: raw, path: p.propertyPath(name)}).String()
	return value, true, err
}
func (p Properties) Bool(name string) (bool, bool, error) {
	raw, ok := p.values[name]
	if !ok {
		var zero bool
		return zero, false, nil
	}
	value, err := (PropertyValue{value: raw, path: p.propertyPath(name)}).Bool()
	return value, true, err
}
func (p Properties) Int(name string) (int, bool, error) {
	raw, ok := p.values[name]
	if !ok {
		var zero int
		return zero, false, nil
	}
	value, err := (PropertyValue{value: raw, path: p.propertyPath(name)}).Int()
	return value, true, err
}
func (p Properties) Int8(name string) (int8, bool, error) {
	raw, ok := p.values[name]
	if !ok {
		var zero int8
		return zero, false, nil
	}
	value, err := (PropertyValue{value: raw, path: p.propertyPath(name)}).Int8()
	return value, true, err
}
func (p Properties) Int16(name string) (int16, bool, error) {
	raw, ok := p.values[name]
	if !ok {
		var zero int16
		return zero, false, nil
	}
	value, err := (PropertyValue{value: raw, path: p.propertyPath(name)}).Int16()
	return value, true, err
}
func (p Properties) Int32(name string) (int32, bool, error) {
	raw, ok := p.values[name]
	if !ok {
		var zero int32
		return zero, false, nil
	}
	value, err := (PropertyValue{value: raw, path: p.propertyPath(name)}).Int32()
	return value, true, err
}
func (p Properties) Int64(name string) (int64, bool, error) {
	raw, ok := p.values[name]
	if !ok {
		var zero int64
		return zero, false, nil
	}
	value, err := (PropertyValue{value: raw, path: p.propertyPath(name)}).Int64()
	return value, true, err
}
func (p Properties) Uint(name string) (uint, bool, error) {
	raw, ok := p.values[name]
	if !ok {
		var zero uint
		return zero, false, nil
	}
	value, err := (PropertyValue{value: raw, path: p.propertyPath(name)}).Uint()
	return value, true, err
}
func (p Properties) Uint8(name string) (uint8, bool, error) {
	raw, ok := p.values[name]
	if !ok {
		var zero uint8
		return zero, false, nil
	}
	value, err := (PropertyValue{value: raw, path: p.propertyPath(name)}).Uint8()
	return value, true, err
}
func (p Properties) Uint16(name string) (uint16, bool, error) {
	raw, ok := p.values[name]
	if !ok {
		var zero uint16
		return zero, false, nil
	}
	value, err := (PropertyValue{value: raw, path: p.propertyPath(name)}).Uint16()
	return value, true, err
}
func (p Properties) Uint32(name string) (uint32, bool, error) {
	raw, ok := p.values[name]
	if !ok {
		var zero uint32
		return zero, false, nil
	}
	value, err := (PropertyValue{value: raw, path: p.propertyPath(name)}).Uint32()
	return value, true, err
}
func (p Properties) Uint64(name string) (uint64, bool, error) {
	raw, ok := p.values[name]
	if !ok {
		var zero uint64
		return zero, false, nil
	}
	value, err := (PropertyValue{value: raw, path: p.propertyPath(name)}).Uint64()
	return value, true, err
}
func (p Properties) Float32(name string) (float32, bool, error) {
	raw, ok := p.values[name]
	if !ok {
		var zero float32
		return zero, false, nil
	}
	value, err := (PropertyValue{value: raw, path: p.propertyPath(name)}).Float32()
	return value, true, err
}
func (p Properties) Float64(name string) (float64, bool, error) {
	raw, ok := p.values[name]
	if !ok {
		var zero float64
		return zero, false, nil
	}
	value, err := (PropertyValue{value: raw, path: p.propertyPath(name)}).Float64()
	return value, true, err
}
func (p Properties) Duration(name string) (time.Duration, bool, error) {
	raw, ok := p.values[name]
	if !ok {
		var zero time.Duration
		return zero, false, nil
	}
	value, err := (PropertyValue{value: raw, path: p.propertyPath(name)}).Duration()
	return value, true, err
}
func (p Properties) Object(name string) (Properties, bool, error) {
	raw, ok := p.values[name]
	if !ok {
		var zero Properties
		return zero, false, nil
	}
	value, err := (PropertyValue{value: raw, path: p.propertyPath(name)}).Object()
	return value, true, err
}
func (p Properties) Array(name string) ([]PropertyValue, bool, error) {
	raw, ok := p.values[name]
	if !ok {
		var zero []PropertyValue
		return zero, false, nil
	}
	value, err := (PropertyValue{value: raw, path: p.propertyPath(name)}).Array()
	return value, true, err
}

func (p Properties) with(name string, value any) Properties {
	values := make(map[string]any, len(p.values)+1)
	for key, item := range p.values {
		values[key] = item
	}
	values[name] = value
	return Properties{values: values}
}
func (p Properties) WithNull(name string) Properties                   { return p.with(name, nil) }
func (p Properties) WithString(name string, value string) Properties   { return p.with(name, value) }
func StringProperty(value string) PropertyValue                        { return PropertyValue{value: value} }
func (p Properties) WithBool(name string, value bool) Properties       { return p.with(name, value) }
func BoolProperty(value bool) PropertyValue                            { return PropertyValue{value: value} }
func (p Properties) WithInt(name string, value int) Properties         { return p.with(name, value) }
func IntProperty(value int) PropertyValue                              { return PropertyValue{value: value} }
func (p Properties) WithInt8(name string, value int8) Properties       { return p.with(name, value) }
func Int8Property(value int8) PropertyValue                            { return PropertyValue{value: value} }
func (p Properties) WithInt16(name string, value int16) Properties     { return p.with(name, value) }
func Int16Property(value int16) PropertyValue                          { return PropertyValue{value: value} }
func (p Properties) WithInt32(name string, value int32) Properties     { return p.with(name, value) }
func Int32Property(value int32) PropertyValue                          { return PropertyValue{value: value} }
func (p Properties) WithInt64(name string, value int64) Properties     { return p.with(name, value) }
func Int64Property(value int64) PropertyValue                          { return PropertyValue{value: value} }
func (p Properties) WithUint(name string, value uint) Properties       { return p.with(name, value) }
func UintProperty(value uint) PropertyValue                            { return PropertyValue{value: value} }
func (p Properties) WithUint8(name string, value uint8) Properties     { return p.with(name, value) }
func Uint8Property(value uint8) PropertyValue                          { return PropertyValue{value: value} }
func (p Properties) WithUint16(name string, value uint16) Properties   { return p.with(name, value) }
func Uint16Property(value uint16) PropertyValue                        { return PropertyValue{value: value} }
func (p Properties) WithUint32(name string, value uint32) Properties   { return p.with(name, value) }
func Uint32Property(value uint32) PropertyValue                        { return PropertyValue{value: value} }
func (p Properties) WithUint64(name string, value uint64) Properties   { return p.with(name, value) }
func Uint64Property(value uint64) PropertyValue                        { return PropertyValue{value: value} }
func (p Properties) WithFloat32(name string, value float32) Properties { return p.with(name, value) }
func Float32Property(value float32) PropertyValue                      { return PropertyValue{value: value} }
func (p Properties) WithFloat64(name string, value float64) Properties { return p.with(name, value) }
func Float64Property(value float64) PropertyValue                      { return PropertyValue{value: value} }
func (p Properties) WithDuration(name string, value time.Duration) Properties {
	return p.with(name, value.String())
}
func DurationProperty(value time.Duration) PropertyValue { return PropertyValue{value: value.String()} }
func (p Properties) WithObject(name string, value Properties) Properties {
	return p.with(name, value.values)
}
func ObjectProperty(value Properties) PropertyValue { return PropertyValue{value: value.values} }
func NullProperty() PropertyValue                   { return PropertyValue{} }
func ArrayProperty(values []PropertyValue) PropertyValue {
	raw := make([]any, len(values))
	for i, v := range values {
		raw[i] = v.value
	}
	return PropertyValue{value: raw}
}
func (p Properties) WithArray(name string, values []PropertyValue) Properties {
	return p.with(name, ArrayProperty(values).value)
}

func (p Properties) propertyPath(name string) string {
	if p.path == "" {
		return name
	}
	return p.path + "." + name
}

var propertyDurationPart = regexp.MustCompile(`^(\d+(?:\.\d*)?|\.\d+)(ns|us|µs|μs|ms|s|m|h)`)

func parsePropertyDuration(text string) (time.Duration, error) {
	sign := int64(1)
	if strings.HasPrefix(text, "-") || strings.HasPrefix(text, "+") {
		if text[0] == '-' {
			sign = -1
		}
		text = text[1:]
	}
	if text == "0" {
		return 0, nil
	}
	invalid := func() (time.Duration, error) { return 0, fmt.Errorf("invalid duration") }
	if text == "" {
		return invalid()
	}
	units := map[string]int64{"ns": 1, "us": 1000, "µs": 1000, "μs": 1000, "ms": 1000000, "s": 1000000000, "m": 60000000000, "h": 3600000000000}
	total := new(big.Rat)
	for text != "" {
		match := propertyDurationPart.FindStringSubmatch(text)
		if match == nil {
			return invalid()
		}
		value, ok := new(big.Rat).SetString(match[1])
		if !ok {
			return invalid()
		}
		value.Mul(value, big.NewRat(units[match[2]], 1))
		if !value.IsInt() {
			return invalid()
		}
		total.Add(total, value)
		text = text[len(match[0]):]
	}
	total.Mul(total, big.NewRat(sign, 1))
	if !total.IsInt() || !total.Num().IsInt64() {
		return invalid()
	}
	return time.Duration(total.Num().Int64()), nil
}

// Default-valued readers use the fallback only for an absent key.
// Explicit null and invalid present values retain the original accessor error.
// StringOr returns defaultValue only when name is absent; invalid values remain errors.
func (p Properties) StringOr(name string, defaultValue string) (string, error) {
	value, present, err := p.String(name)
	if err != nil {
		return value, err
	}
	if !present {
		return defaultValue, nil
	}
	return value, nil
}

// BoolOr returns defaultValue only when name is absent; invalid values remain errors.
func (p Properties) BoolOr(name string, defaultValue bool) (bool, error) {
	value, present, err := p.Bool(name)
	if err != nil {
		return value, err
	}
	if !present {
		return defaultValue, nil
	}
	return value, nil
}

// IntOr returns defaultValue only when name is absent; invalid values remain errors.
func (p Properties) IntOr(name string, defaultValue int) (int, error) {
	value, present, err := p.Int(name)
	if err != nil {
		return value, err
	}
	if !present {
		return defaultValue, nil
	}
	return value, nil
}

// DurationOr returns defaultValue only when name is absent; invalid values remain errors.
func (p Properties) DurationOr(name string, defaultValue time.Duration) (time.Duration, error) {
	value, present, err := p.Duration(name)
	if err != nil {
		return value, err
	}
	if !present {
		return defaultValue, nil
	}
	return value, nil
}
