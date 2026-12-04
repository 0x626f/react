package react

import (
	"encoding/json"
	"errors"
	"testing"
	"time"
)

func TestDurationIsText(t *testing.T) {
	var config struct {
		Timeout Duration `json:"timeout"`
	}
	if err := json.Unmarshal([]byte(`{"timeout":"1m30s"}`), &config); err != nil || config.Timeout.Value() != 90*time.Second {
		t.Fatalf("decoded %v: %v", config.Timeout, err)
	}
	encoded, err := json.Marshal(config)
	if err != nil || string(encoded) != `{"timeout":"1m30s"}` {
		t.Fatalf("encoded %s: %v", encoded, err)
	}
	if err := json.Unmarshal([]byte(`{"timeout":"soon"}`), &config); err == nil {
		t.Fatal("an invalid duration was accepted")
	}
}

func TestFieldErrorMatchesItsSentinel(t *testing.T) {
	sentinel := errors.New("postgres: invalid configuration")
	err := InvalidField(sentinel, "port", "must be positive")
	var field *FieldError
	if !errors.Is(err, sentinel) || !errors.As(err, &field) || field.Field != "port" || err.Error() != "postgres: invalid configuration: port: must be positive" {
		t.Fatalf("field error %v", err)
	}
}

func TestDurationEncodesAsTextAndDecodesTextOrIntegerNanoseconds(t *testing.T) {
	encoded, err := json.Marshal(Duration(90 * time.Second))
	if err != nil || string(encoded) != `"1m30s"` {
		t.Fatalf("encoded = %s, %v; want \"1m30s\"", encoded, err)
	}
	tests := []struct {
		name  string
		input string
		want  time.Duration
		fails bool
	}{
		{name: "text", input: `"1m30s"`, want: 90 * time.Second},
		{name: "empty text", input: `""`, want: 0},
		{name: "integer nanoseconds", input: `1500000000`, want: 1500 * time.Millisecond},
		{name: "zero", input: `0`, want: 0},
		{name: "null", input: `null`, want: 0},
		{name: "float rejected", input: `1.5`, fails: true},
		{name: "boolean rejected", input: `true`, fails: true},
		{name: "invalid text rejected", input: `"soon"`, fails: true},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			var decoded Duration
			err := json.Unmarshal([]byte(test.input), &decoded)
			if test.fails != (err != nil) || (!test.fails && decoded.Value() != test.want) {
				t.Fatalf("decode %s = %v, %v; want %v, failure %t", test.input, decoded.Value(), err, test.want, test.fails)
			}
		})
	}
}
