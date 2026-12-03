package outbox

import (
	"encoding/json"
	"maps"
	"strconv"
)

// Payload returns the payload attribute and whether it is present.
func (attributes Attributes) Payload() (json.RawMessage, bool) {
	payload, ok := attributes[AttributePayload]
	return payload, ok
}

// WithPayload returns a copy of the attributes whose payload is the JSON
// encoding of value. The receiver is not changed.
func (attributes Attributes) WithPayload(value any) (Attributes, error) {
	encoded, err := json.Marshal(value)
	if err != nil {
		return nil, err
	}
	return attributes.with(AttributePayload, encoded), nil
}

// Digest returns the digest attribute and whether it is present as a string.
func (attributes Attributes) Digest() (string, bool) {
	var digest string
	if err := json.Unmarshal(attributes[AttributeDigest], &digest); err != nil {
		return "", false
	}
	return digest, true
}

// Attempts returns the attempts attribute, or 0 when it is absent or not a
// non-negative integer.
func (attributes Attributes) Attempts() int {
	attempts, err := strconv.Atoi(string(attributes[AttributeAttempts]))
	if err != nil || attempts < 0 {
		return 0
	}
	return attempts
}

// with returns a copy of the attributes with key set.
func (attributes Attributes) with(key string, value json.RawMessage) Attributes {
	updated := make(Attributes, len(attributes)+1)
	maps.Copy(updated, attributes)
	updated[key] = value
	return updated
}

// withAttempts returns a copy of the attributes with the attempts attribute set.
func (attributes Attributes) withAttempts(attempts int) Attributes {
	return attributes.with(AttributeAttempts, json.RawMessage(strconv.Itoa(attempts)))
}
