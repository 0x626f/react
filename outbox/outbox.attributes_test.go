package outbox

import (
	"encoding/json"
	"testing"
)

func TestWithPayloadCopiesTheAttributesAndEncodesTheValue(t *testing.T) {
	original := Attributes{"custom": json.RawMessage(`"x"`)}
	updated, err := original.WithPayload(map[string]int{"n": 1})
	if err != nil {
		t.Fatalf("WithPayload: %v", err)
	}
	if _, present := original.Payload(); present {
		t.Fatal("WithPayload changed its receiver")
	}
	payload, present := updated.Payload()
	if !present || string(payload) != `{"n":1}` {
		t.Fatalf("payload = %s, %v; want {\"n\":1}", payload, present)
	}
	if string(updated["custom"]) != `"x"` {
		t.Fatalf("custom attribute = %s, want it kept", updated["custom"])
	}
	if _, err = original.WithPayload(make(chan int)); err == nil {
		t.Fatal("WithPayload encoded a channel")
	}
}

func TestAttributesReadDigestAndAttempts(t *testing.T) {
	tests := []struct {
		name       string
		attributes Attributes
		digest     string
		hasDigest  bool
		attempts   int
	}{
		{name: "nil"},
		{name: "empty", attributes: Attributes{}},
		{name: "both", attributes: Attributes{"digest": json.RawMessage(`"ab12"`), "attempts": json.RawMessage(`3`)}, digest: "ab12", hasDigest: true, attempts: 3},
		{name: "digest not a string", attributes: Attributes{"digest": json.RawMessage(`5`)}},
		{name: "attempts not a number", attributes: Attributes{"attempts": json.RawMessage(`"3"`)}},
		{name: "negative attempts", attributes: Attributes{"attempts": json.RawMessage(`-2`)}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			digest, has := test.attributes.Digest()
			if digest != test.digest || has != test.hasDigest {
				t.Fatalf("Digest() = %q, %v; want %q, %v", digest, has, test.digest, test.hasDigest)
			}
			if got := test.attributes.Attempts(); got != test.attempts {
				t.Fatalf("Attempts() = %d, want %d", got, test.attempts)
			}
		})
	}
}
