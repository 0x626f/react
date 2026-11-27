package runtime

import (
	"bytes"
	"context"
	"encoding/json"
	"reflect"
	"sync"
)

// Merge applies a JSON merge patch to a document. A null removes a field.
func Merge(document, patch json.RawMessage) (json.RawMessage, error) {
	var base, changes map[string]any
	if err := decode(document, &base); err != nil {
		return nil, err
	}
	if err := decode(patch, &changes); err != nil {
		return nil, err
	}
	if base == nil || changes == nil {
		return nil, ErrDocument
	}
	// Unknown fields with values fail the listener's strict decode of the
	// merged document; removing one the document does not have is rejected here.
	for key, value := range changes {
		if _, known := base[key]; value == nil && !known {
			return nil, ErrNotEditable
		}
	}
	merge(base, changes)
	return json.Marshal(base)
}

// Same compares documents by content, independent of formatting.
func Same(left, right json.RawMessage) bool {
	var a, b any
	if decode(left, &a) != nil || decode(right, &b) != nil {
		return false
	}
	return reflect.DeepEqual(a, b)
}

// Specified is the merge patch of the settings a file names. It leaves out
// every field that still has its zero value, so a setting the file does not
// mention keeps its saved value. An entry of a map is kept whole.
func Specified(value any) (json.RawMessage, error) {
	if value == nil {
		return nil, nil
	}
	raw, err := json.Marshal(value)
	if err != nil {
		return nil, err
	}
	zero, err := json.Marshal(reflect.Zero(reflect.TypeOf(value)).Interface())
	if err != nil {
		return nil, err
	}
	var given, empty any
	if err = decode(raw, &given); err != nil {
		return nil, err
	}
	if err = decode(zero, &empty); err != nil {
		return nil, err
	}
	fields, ok := given.(map[string]any)
	if !ok {
		return nil, ErrDocument
	}
	defaults, _ := empty.(map[string]any)
	prune(fields, defaults)
	if len(fields) == 0 {
		return nil, nil
	}
	return json.Marshal(fields)
}

// prune removes the fields that equal the zero document's.
func prune(given, zero map[string]any) {
	for key, value := range given {
		empty, known := zero[key]
		if !known {
			continue
		}
		nested, isObject := value.(map[string]any)
		emptyNested, _ := empty.(map[string]any)
		if isObject && emptyNested != nil {
			prune(nested, emptyNested)
			if len(nested) == 0 {
				delete(given, key)
			}
			continue
		}
		if reflect.DeepEqual(value, empty) || isObject && len(nested) == 0 {
			delete(given, key)
		}
	}
}

func merge(base, changes map[string]any) {
	for key, value := range changes {
		if value == nil {
			delete(base, key)
			continue
		}
		if nested, ok := value.(map[string]any); ok {
			previous, ok := base[key].(map[string]any)
			if !ok {
				previous = map[string]any{}
			}
			merge(previous, nested)
			base[key] = previous
		} else {
			base[key] = value
		}
	}
}

// decode preserves native-width integers rather than rounding via float64.
func decode(raw []byte, target any) error {
	if !json.Valid(raw) {
		return ErrDocument
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.UseNumber()
	return decoder.Decode(target)
}

func object(raw json.RawMessage) bool {
	raw = bytes.TrimSpace(raw)
	return len(raw) > 1 && len(raw) <= 1<<20 && raw[0] == '{' && json.Valid(raw)
}

func clone(document json.RawMessage) json.RawMessage {
	return append(json.RawMessage(nil), document...)
}

// editable is the saved form of settings: their editable part without bound
// shared values.
func editable(settings Configuration, binder ConfigurationBinder) (json.RawMessage, error) {
	raw, err := json.Marshal(settings.ServiceConfiguration())
	if err != nil {
		return nil, err
	}
	return unbind(binder, raw)
}

// bind adds run-time values to a saved configuration; without a binder it is unchanged.
func bind(ctx context.Context, binder ConfigurationBinder, raw json.RawMessage) (json.RawMessage, error) {
	if binder == nil {
		return raw, nil
	}
	return binder.Bind(ctx, raw)
}

// unbind returns the saved form of a configuration.
func unbind(binder ConfigurationBinder, raw json.RawMessage) (json.RawMessage, error) {
	if binder == nil {
		return raw, nil
	}
	return binder.Unbind(raw)
}

// MemoryStore keeps a document in memory: the store of an application without
// persistent settings. Its first document is empty settings.
type MemoryStore struct {
	mu       sync.Mutex
	document json.RawMessage
}

func (store *MemoryStore) Load(context.Context) (json.RawMessage, error) {
	store.mu.Lock()
	defer store.mu.Unlock()
	if store.document == nil {
		return json.RawMessage(`{}`), nil
	}
	return clone(store.document), nil
}

func (store *MemoryStore) Save(_ context.Context, document json.RawMessage) error {
	store.mu.Lock()
	defer store.mu.Unlock()
	store.document = clone(document)
	return nil
}
