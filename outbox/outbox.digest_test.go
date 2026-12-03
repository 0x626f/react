package outbox

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"testing"
)

func TestCanonicalJSONFollowsRFC8785(t *testing.T) {
	tests := []struct {
		name string
		text string
		want string
	}{
		{"key order and whitespace", ` { "b" : [ 1 , 2 ] , "a" : { "d" : true , "c" : null } } `, `{"a":{"c":null,"d":true},"b":[1,2]}`},
		{"utf-16 key order", `{"€":1,"\r":2,"דּ":3,"1":4,"😀":5,"\u0080":6,"ö":7}`, "{\"\\r\":2,\"1\":4,\"\u0080\":6,\"ö\":7,\"€\":1,\"\U0001F600\":5,\"דּ\":3}"},
		{"string escapes", `"a\u000fb\u0008\u0009\n\f\r\"\\\/é<>&"`, `"a\u000fb\b\t\n\f\r\"\\/é<>&"`},
		{"integer forms", `[1, 1.0, 1e0, 10E-1, -0, 0.0]`, `[1,1,1,1,0,0]`},
		{"small and large numbers", `[4.50, 2e-3, 1e30, 1E21, 1e-7, 0.000001, 333333333.33333329, 123456789012345680000, 9007199254740992]`, `[4.5,0.002,1e+30,1e+21,1e-7,0.000001,333333333.3333333,123456789012345680000,9007199254740992]`},
		{"negative number", `[-1.5e-10, -250000]`, `[-1.5e-10,-250000]`},
		{"empty containers", `{"a":[],"b":{}}`, `{"a":[],"b":{}}`},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			got, err := canonicalJSON([]byte(test.text))
			if err != nil || string(got) != test.want {
				t.Fatalf("canonicalJSON(%s) = %s, %v; want %s", test.text, got, err, test.want)
			}
		})
	}
}

func TestCanonicalJSONRejectsInvalidInput(t *testing.T) {
	for _, text := range []string{``, `{`, `{"a":1} {"b":2}`, `1e999`, `[1,]`} {
		if got, err := canonicalJSON([]byte(text)); err == nil {
			t.Errorf("canonicalJSON(%q) = %s, want an error", text, got)
		}
	}
}

func TestDigestHashesTheCanonicalDestinationAndAttributes(t *testing.T) {
	attributes := Attributes{"b": json.RawMessage(`[1, 2.0]`), "a": json.RawMessage(`"x"`)}
	got, err := Digest("reports", attributes)
	if err != nil {
		t.Fatalf("Digest: %v", err)
	}
	sum := sha256.Sum256([]byte(`{"attributes":{"a":"x","b":[1,2]},"destination":"reports"}`))
	if want := hex.EncodeToString(sum[:]); got != want {
		t.Fatalf("Digest = %s, want %s", got, want)
	}
}

func TestDigestIgnoresReservedKeysAndFormattingButNotContent(t *testing.T) {
	base := Attributes{"payload": json.RawMessage(`{"n":1,"m":2}`)}
	want, err := Digest("d", base)
	if err != nil {
		t.Fatalf("Digest: %v", err)
	}
	same := map[string]Attributes{
		"digest and attempts": {"payload": json.RawMessage(`{"n":1,"m":2}`), "digest": json.RawMessage(`"old"`), "attempts": json.RawMessage(`4`)},
		"key order":           {"payload": json.RawMessage(`{"m":2,"n":1}`)},
		"whitespace":          {"payload": json.RawMessage("{ \"n\" : 1,\n\"m\" : 2 }")},
		"number form":         {"payload": json.RawMessage(`{"n":1.0,"m":2e0}`)},
	}
	for name, attributes := range same {
		if got, err := Digest("d", attributes); err != nil || got != want {
			t.Errorf("%s: Digest = %s, %v; want %s", name, got, err, want)
		}
	}
	different := map[string]struct {
		destination string
		attributes  Attributes
	}{
		"destination": {"other", base},
		"payload":     {"d", Attributes{"payload": json.RawMessage(`{"n":2,"m":2}`)}},
		"extra key":   {"d", Attributes{"payload": json.RawMessage(`{"n":1,"m":2}`), "k": json.RawMessage(`1`)}},
		"nil":         {"d", nil},
	}
	for name, input := range different {
		if got, err := Digest(input.destination, input.attributes); err != nil || got == want {
			t.Errorf("%s: Digest = %s, %v; want a different digest", name, got, err)
		}
	}
	empty, _ := Digest("d", nil)
	if other, _ := Digest("d", Attributes{}); other != empty {
		t.Error("nil and empty attributes have different digests")
	}
}

func TestDigestRejectsInvalidAttributes(t *testing.T) {
	if _, err := Digest("d", Attributes{"a": json.RawMessage(`{`)}); !errors.Is(err, ErrInvalid) {
		t.Fatalf("Digest of invalid JSON = %v, want ErrInvalid", err)
	}
}
