package outbox

import (
	"errors"
	"testing"
)

func TestJoinMessageIdJoinsPartsAndRejectsInvalidOnes(t *testing.T) {
	tests := []struct {
		name    string
		parts   []string
		want    MessageId
		invalid bool
	}{
		{name: "one part", parts: []string{"doc"}, want: "doc"},
		{name: "several parts", parts: []string{"docs", "42", "v3"}, want: "docs:42:v3"},
		{name: "no parts", parts: nil, invalid: true},
		{name: "empty part", parts: []string{"docs", ""}, invalid: true},
		{name: "separator in a part", parts: []string{"docs", "4:2"}, invalid: true},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			got, err := JoinMessageId(test.parts...)
			if test.invalid {
				if !errors.Is(err, ErrInvalidMessageId) {
					t.Fatalf("JoinMessageId(%q) = %q, %v; want ErrInvalidMessageId", test.parts, got, err)
				}
				return
			}
			if err != nil || got != test.want {
				t.Fatalf("JoinMessageId(%q) = %q, %v; want %q", test.parts, got, err, test.want)
			}
		})
	}
}

func TestDeriveMessageIdAppendsPartsToAValidBase(t *testing.T) {
	derived, err := DeriveMessageId("docs:42", "report", "1")
	if err != nil || derived != "docs:42:report:1" {
		t.Fatalf("DeriveMessageId = %q, %v; want docs:42:report:1", derived, err)
	}
	for name, call := range map[string]func() (MessageId, error){
		"empty base":      func() (MessageId, error) { return DeriveMessageId("", "x") },
		"empty segment":   func() (MessageId, error) { return DeriveMessageId("a::b", "x") },
		"trailing colon":  func() (MessageId, error) { return DeriveMessageId("a:", "x") },
		"no parts":        func() (MessageId, error) { return DeriveMessageId("a") },
		"separator":       func() (MessageId, error) { return DeriveMessageId("a", "b:c") },
		"empty new part":  func() (MessageId, error) { return DeriveMessageId("a", "") },
		"leading colon":   func() (MessageId, error) { return DeriveMessageId(":a", "x") },
		"only separators": func() (MessageId, error) { return DeriveMessageId(":", "x") },
	} {
		if got, err := call(); !errors.Is(err, ErrInvalidMessageId) {
			t.Errorf("%s: got %q, %v; want ErrInvalidMessageId", name, got, err)
		}
	}
}

func TestDifferentPartListsNeverProduceTheSameMessageId(t *testing.T) {
	seen := map[MessageId][]string{}
	for _, parts := range [][]string{{"a", "b", "c"}, {"a", "bc"}, {"ab", "c"}, {"abc"}, {"a", "b"}, {"b", "a"}} {
		id, err := JoinMessageId(parts...)
		if err != nil {
			t.Fatalf("JoinMessageId(%q): %v", parts, err)
		}
		if previous, clash := seen[id]; clash {
			t.Fatalf("%q and %q both produce %q", previous, parts, id)
		}
		seen[id] = parts
	}
}
