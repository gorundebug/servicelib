package store

import (
	"context"
	"encoding/binary"
	"fmt"
	"time"

	"github.com/gorundebug/servicelib/runtime/serde"
)

// joinPayload stores a generation's values. Generation identifiers are unique
// to the process; database records cannot resurrect completed or old joins.
type joinPayload interface {
	Start(context.Context) error
	Stop(context.Context)
	Get(context.Context, string) ([]byte, error)
	Put(context.Context, string, []byte, time.Duration) error
	Delete(context.Context, string) error
}

func encodeJoinValues(values [][]interface{}, serializer func(int) serde.Serializer) ([]byte, error) {
	encoded := binary.AppendUvarint(nil, uint64(len(values)))
	for index, group := range values {
		encoded = binary.AppendUvarint(encoded, uint64(len(group)))
		if len(group) == 0 {
			continue
		}
		codec := serializer(index)
		if codec == nil || codec.IsStub() {
			return nil, fmt.Errorf("join input %d has no serializer", index)
		}
		for _, value := range group {
			data, err := codec.SerializeObj(value, nil)
			if err != nil {
				return nil, fmt.Errorf("serialize join input %d: %w", index, err)
			}
			encoded = binary.AppendUvarint(encoded, uint64(len(data)))
			encoded = append(encoded, data...)
		}
	}
	return encoded, nil
}

func decodeJoinValues(data []byte, serializer func(int) serde.Serializer) ([][]interface{}, error) {
	readCount := func() (int, error) {
		count, size := binary.Uvarint(data)
		if size <= 0 || count > uint64(len(data)-size) {
			return 0, fmt.Errorf("invalid join payload length")
		}
		data = data[size:]
		return int(count), nil
	}
	count, err := readCount()
	if err != nil {
		return nil, err
	}
	values := make([][]interface{}, count)
	for index := range values {
		count, err := readCount()
		if err != nil {
			return nil, err
		}
		if count == 0 {
			continue
		}
		codec := serializer(index)
		if codec == nil || codec.IsStub() {
			return nil, fmt.Errorf("join input %d has no serializer", index)
		}
		values[index] = make([]interface{}, count)
		for i := range values[index] {
			size, err := readCount()
			if err != nil {
				return nil, err
			}
			value, err := codec.DeserializeObj(data[:size])
			if err != nil {
				return nil, fmt.Errorf("deserialize join input %d: %w", index, err)
			}
			values[index][i] = value
			data = data[size:]
		}
	}
	if len(data) != 0 {
		return nil, fmt.Errorf("trailing bytes in join payload")
	}
	return values, nil
}
