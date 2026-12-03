package observability

import (
	"fmt"
	"maps"
	"slices"

	"github.com/0x626f/author"
)

// Marshall writes the attributes, keys sorted, as the fields of a JSON object.
func (attributes Attributes) Marshall(record *author.JsonLogRecord) {
	names := slices.Sorted(maps.Keys(attributes))
	for _, name := range names {
		writeValue(record, name, attributes[name])
	}
}

func writeValue(record *author.JsonLogRecord, name string, value any) {
	switch typed := value.(type) {
	case string:
		record.String(name, typed)
	case bool:
		record.Bool(name, typed)
	case int:
		record.Int(name, typed)
	case int8:
		record.Int8(name, typed)
	case int16:
		record.Int16(name, typed)
	case int32:
		record.Int32(name, typed)
	case int64:
		record.Int64(name, typed)
	case uint:
		record.UInt(name, typed)
	case uint8:
		record.UInt8(name, typed)
	case uint16:
		record.UInt16(name, typed)
	case uint32:
		record.UInt32(name, typed)
	case uint64:
		record.UInt64(name, typed)
	case float32:
		record.Float32(name, typed)
	case float64:
		record.Float64(name, typed)
	case []string:
		record.StringArray(name, typed)
	case Attributes:
		record.Object(name, typed)
	case error:
		record.String(name, typed.Error())
	case fmt.Stringer:
		record.String(name, typed.String())
	case nil:
		record.String(name, "")
	default:
		record.String(name, fmt.Sprint(typed))
	}
}

// serviceObject is the record's "service" object:
// {"name", "instance": {"id"}, "tag"}.
type serviceObject struct{ name, id, tag string }

func (service serviceObject) Marshall(record *author.JsonLogRecord) {
	if service.name != "" {
		record.String("name", service.name)
	}
	if service.id != "" {
		record.Object("instance", instanceObject{id: service.id})
	}
	if service.tag != "" {
		record.String("tag", service.tag)
	}
}

type instanceObject struct{ id string }

func (instance instanceObject) Marshall(record *author.JsonLogRecord) {
	record.String("id", instance.id)
}
