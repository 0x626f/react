package rmq

import (
	"testing"
	"time"
)

func TestQueueSetMessageTTLKeepsMillisecondsBeyondInt32(t *testing.T) {
	tests := []struct {
		name string
		ttl  time.Duration
		want int64
	}{
		{"one minute", time.Minute, 60_000},
		{"sub-millisecond truncates", 1500 * time.Microsecond, 1},
		{"thirty days", 30 * 24 * time.Hour, 2_592_000_000},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			queue := (&Queue{}).SetMessageTTL(test.ttl)
			got, ok := queue.Args["x-message-ttl"].(int64)
			if !ok || got != test.want {
				t.Fatalf("x-message-ttl = %#v, want int64(%d)", queue.Args["x-message-ttl"], test.want)
			}
		})
	}
}
