package redis

import (
	"reflect"
	"slices"
	"testing"
	"time"

	"github.com/0x626f/gioc"
	"github.com/0x626f/react"
)

func TestStreamsConfigZeroValueUsesDefaults(t *testing.T) {
	got, err := (StreamsConfig{}).normalized()
	if err != nil {
		t.Fatalf("normalize zero config: %v", err)
	}
	want := DefaultStreamsConfig()
	want.RefreshInterval = want.ReclaimAfter / 3
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("normalized config = %+v, want %+v", got, want)
	}
}

func TestStreamsConfigRejectsInvalidBounds(t *testing.T) {
	tests := []struct {
		name      string
		configure func(*StreamsConfig)
	}{
		{name: "workers", configure: func(config *StreamsConfig) { config.WorkerCount = -1 }},
		{name: "consumer count", configure: func(config *StreamsConfig) { config.DefaultConsumerCount = 5 }},
		{name: "batch", configure: func(config *StreamsConfig) { config.DefaultBatchSize = maxStreamsBatchSize + 1 }},
		{name: "block", configure: func(config *StreamsConfig) { config.BlockTimeout = time.Nanosecond }},
		{name: "reclaim", configure: func(config *StreamsConfig) { config.ReclaimAfter = time.Second }},
		{name: "deliveries", configure: func(config *StreamsConfig) { config.MaximumDeliveries = -1 }},
		{name: "retry", configure: func(config *StreamsConfig) { config.RetryMaximumDelay = time.Millisecond }},
		{name: "message", configure: func(config *StreamsConfig) { config.MaximumMessageBytes = -1 }},
		{name: "retention", configure: func(config *StreamsConfig) { config.MaximumStreamLength = -1 }},
		{name: "refresh at reclaim after", configure: func(config *StreamsConfig) { config.RefreshInterval = config.ReclaimAfter }},
		{name: "negative refresh", configure: func(config *StreamsConfig) { config.RefreshInterval = -1 }},
		{name: "trim", configure: func(config *StreamsConfig) { config.TrimInterval = -1 }},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			config := DefaultStreamsConfig()
			test.configure(&config)
			if _, err := config.normalized(); err == nil {
				t.Fatalf("normalize invalid config = nil error: %+v", config)
			}
		})
	}
}

func TestStreamsConfigRefreshesAtAThirdOfReclaimAfterByDefault(t *testing.T) {
	got, err := (StreamsConfig{ReclaimInterval: 10 * time.Millisecond, ReclaimAfter: 90 * time.Millisecond}).normalized()
	if err != nil {
		t.Fatalf("normalize: %v", err)
	}
	if got.RefreshInterval != 30*time.Millisecond || got.TrimInterval != 0 {
		t.Fatalf("refresh interval %s and trim interval %s, want 30ms and 0", got.RefreshInterval, got.TrimInterval)
	}
}

func TestStreamsConfigDefaultsRefreshAfterALowerReclaimAfter(t *testing.T) {
	config := DefaultStreamsConfig()
	config.ReclaimAfter = 6 * time.Second
	got, err := config.normalized()
	if err != nil {
		t.Fatalf("normalize the defaults with a 6s reclaim after: %v", err)
	}
	if got.RefreshInterval != 2*time.Second {
		t.Fatalf("refresh interval %s, want 2s", got.RefreshInterval)
	}
}

func TestStreamsConsumerConfigUsesServiceDefaults(t *testing.T) {
	service := DefaultStreamsConfig()
	got, err := (StreamsConsumerConfig{}).normalized(service)
	if err != nil {
		t.Fatalf("normalize consumer config: %v", err)
	}
	if got.ConsumerCount != service.DefaultConsumerCount || got.BatchSize != service.DefaultBatchSize || got.StartFrom != StreamsStartBeginning {
		t.Fatalf("normalized consumer config = %+v", got)
	}
}

func TestStreamsServiceDeclaresDedicatedDependencies(t *testing.T) {
	for _, token := range []gioc.Token{
		ServiceToken,
		StreamsConfigToken,
		react.ApplicationLifecycleToken,
		react.LoggerToken,
	} {
		found := slices.Contains(StreamsServiceInjections, token)
		if !found {
			t.Fatalf("StreamsServiceInjections does not contain %q", token)
		}
	}
}
