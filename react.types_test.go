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
		input string
		want  time.Duration
		fails bool
	}{
		{input: `"1m30s"`, want: 90 * time.Second},
		{input: `""`, want: 0},
		{input: `1500000000`, want: 1500 * time.Millisecond},
		{input: `0`, want: 0},
		{input: `null`, want: 0},
		{input: `1.5`, fails: true},
		{input: `true`, fails: true},
		{input: `"soon"`, fails: true},
	}
	for _, test := range tests {
		var decoded Duration
		err := json.Unmarshal([]byte(test.input), &decoded)
		if test.fails != (err != nil) || (!test.fails && decoded.Value() != test.want) {
			t.Errorf("decode %s = %v, %v; want %v, failure %t", test.input, decoded.Value(), err, test.want, test.fails)
		}
	}
}
