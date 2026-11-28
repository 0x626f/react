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
