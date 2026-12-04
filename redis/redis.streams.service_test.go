package redis

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/0x626f/gioc"
	goredis "github.com/redis/go-redis/v9"
)

// fastStreamsConfig reclaims after 300ms and refreshes every 50ms, so a case
// runs in well under a second while a refresh has six chances per reclaim.
func fastStreamsConfig() StreamsConfig {
	config := DefaultStreamsConfig()
	config.BlockTimeout = 20 * time.Millisecond
	config.ReclaimInterval = 20 * time.Millisecond
	config.ReclaimAfter = 300 * time.Millisecond
	config.RefreshInterval = 50 * time.Millisecond
	config.RetryMinimumDelay = 10 * time.Millisecond
	config.RetryMaximumDelay = 50 * time.Millisecond
	return config
}

func newMiniredisStreams(t *testing.T, config StreamsConfig) *StreamsService {
	t.Helper()
	_, container := newMiniredisContainer(t, &config)
	streams, err := gioc.Get[*StreamsService](container, StreamsServiceToken)
	if err != nil {
		t.Fatal(err)
	}
	return streams
}

func receive(t *testing.T, messages <-chan StreamsMessage) StreamsMessage {
	t.Helper()
	select {
	case message, open := <-messages:
		if !open {
			t.Fatal("the subscription closed before delivering a message")
		}
		return message
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for a stream message")
		return StreamsMessage{}
	}
}

func awaitClosed(t *testing.T, messages <-chan StreamsMessage) {
	t.Helper()
	select {
	case _, open := <-messages:
		if open {
			t.Fatal("the subscription delivered a message while closing")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for the subscription to close")
	}
}

func pendingEntries(t *testing.T, streams *StreamsService, stream, group string) []goredis.XPendingExt {
	t.Helper()
	pending, err := streams.backend.Client().XPendingExt(t.Context(), &goredis.XPendingExtArgs{
		Stream: stream, Group: group, Start: "-", End: "+", Count: 100,
	}).Result()
	if err != nil {
		t.Fatal(err)
	}
	return pending
}

func TestStreamsKeepsFetchedEntriesFreshUntilTheReceiverTakesThem(t *testing.T) {
	streams := newMiniredisStreams(t, fastStreamsConfig())
	// Publish first, so that the slow reader fetches all three in one read.
	for _, key := range []string{"a", "b", "c"} {
		if err := streams.Publish(t.Context(), "orders", key, key); err != nil {
			t.Fatal(err)
		}
	}
	slow, err := streams.Consume(t.Context(), "billing", "orders", StreamsConsumerConfig{BatchSize: 3})
	if err != nil {
		t.Fatal(err)
	}
	eventually(t, "the slow reader did not fetch the three entries", func() bool {
		return len(pendingEntries(t, streams, "orders", "billing")) == 3
	})
	owner := pendingEntries(t, streams, "orders", "billing")[0].Consumer
	handled := receive(t, slow)

	// A second reader of the group reclaims what the receiver holds past
	// ReclaimAfter, but never the entries the slow reader still buffers.
	other, err := streams.Consume(t.Context(), "billing", "orders")
	if err != nil {
		t.Fatal(err)
	}
	reclaimed := receive(t, other)
	if reclaimed.ID != handled.ID || reclaimed.Attempts != 2 {
		t.Fatalf("reclaimed %s attempt %d, want %s attempt 2", reclaimed.ID, reclaimed.Attempts, handled.ID)
	}
	for _, entry := range pendingEntries(t, streams, "orders", "billing") {
		if entry.ID != handled.ID && (entry.Consumer != owner || entry.RetryCount != 1) {
			t.Fatalf("buffered entry %s is owned by %s after %d deliveries, want %s after 1", entry.ID, entry.Consumer, entry.RetryCount, owner)
		}
	}
	for range 2 {
		message := receive(t, slow)
		if message.Attempts != 1 {
			t.Fatalf("buffered message %s has attempt %d, want 1", message.ID, message.Attempts)
		}
		if err = streams.Ack(t.Context(), message); err != nil {
			t.Fatalf("Ack of a buffered message: %v", err)
		}
	}
	if err = streams.Ack(t.Context(), handled); !errors.Is(err, ErrStreamsDeliveryLost) {
		t.Fatalf("Ack of the reclaimed delivery = %v, want ErrStreamsDeliveryLost", err)
	}
	if err = streams.Ack(t.Context(), reclaimed); err != nil {
		t.Fatalf("Ack of the reclaiming delivery: %v", err)
	}
}

func TestStreamsRefreshKeepsOnlyEntriesTheReaderStillOwns(t *testing.T) {
	streams := newMiniredisStreams(t, fastStreamsConfig())
	client := streams.backend.Client()
	ctx := t.Context()
	if err := client.XGroupCreateMkStream(ctx, "jobs", "workers", "0").Err(); err != nil {
		t.Fatal(err)
	}
	for _, key := range []string{"a", "b"} {
		if err := streams.Publish(ctx, "jobs", key, key); err != nil {
			t.Fatal(err)
		}
	}
	read, err := client.XReadGroup(ctx, &goredis.XReadGroupArgs{Group: "workers", Consumer: "mine", Streams: []string{"jobs", ">"}, Count: 2}).Result()
	if err != nil {
		t.Fatal(err)
	}
	subscription := &streamsSubscription{ctx: ctx, stream: "jobs", group: "workers"}
	var fetched []StreamsMessage
	for _, raw := range read[0].Messages {
		message, ok := streams.message(subscription, "mine", raw, 1)
		if !ok {
			t.Fatalf("entry %s was rejected", raw.ID)
		}
		fetched = append(fetched, message)
	}
	if err = client.XClaim(ctx, &goredis.XClaimArgs{Stream: "jobs", Group: "workers", Consumer: "theirs", Messages: []string{fetched[1].ID}}).Err(); err != nil {
		t.Fatal(err)
	}
	kept := streams.refresh(subscription, "mine", fetched)
	if len(kept) != 1 || kept[0].ID != fetched[0].ID {
		t.Fatalf("refresh kept %v, want only %s", kept, fetched[0].ID)
	}
	for _, entry := range pendingEntries(t, streams, "jobs", "workers") {
		if entry.ID == fetched[0].ID && (entry.Consumer != "mine" || entry.RetryCount != 1) {
			t.Fatalf("refreshed entry owned by %s after %d deliveries, want mine after 1", entry.Consumer, entry.RetryCount)
		}
	}
}

func TestStreamsReaderLeavesTheGroupOnlyWithoutPendingEntries(t *testing.T) {
	streams := newMiniredisStreams(t, fastStreamsConfig())
	for _, test := range []struct {
		group     string
		ack       bool
		consumers int64
	}{
		{group: "acknowledged", ack: true, consumers: 0},
		{group: "unacknowledged", ack: false, consumers: 1},
	} {
		t.Run(test.group, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			messages, err := streams.Consume(ctx, test.group, "events")
			if err != nil {
				t.Fatal(err)
			}
			if err = streams.Publish(t.Context(), "events", "k", test.group); err != nil {
				t.Fatal(err)
			}
			for {
				message := receive(t, messages)
				if string(message.Payload) != `"`+test.group+`"` {
					continue
				}
				if test.ack {
					if err = streams.Ack(t.Context(), message); err != nil {
						t.Fatal(err)
					}
				}
				break
			}
			cancel()
			awaitClosed(t, messages)
			groups, err := streams.backend.Client().XInfoGroups(t.Context(), "events").Result()
			if err != nil {
				t.Fatal(err)
			}
			for _, group := range groups {
				if group.Name == test.group && group.Consumers != test.consumers {
					t.Fatalf("group %s has %d consumers, want %d", group.Name, group.Consumers, test.consumers)
				}
			}
		})
	}
}

func TestStreamsTrimsOnlyWhatEveryGroupAcknowledged(t *testing.T) {
	streams := newMiniredisStreams(t, fastStreamsConfig())
	client := streams.backend.Client()
	ctx := t.Context()
	length := func() int64 {
		t.Helper()
		count, err := client.XLen(ctx, "audit").Result()
		if err != nil {
			t.Fatal(err)
		}
		return count
	}
	if err := streams.trimAcknowledged(ctx, "audit"); err == nil {
		t.Fatal("trimming a missing stream succeeded")
	}
	messages, err := streams.Consume(ctx, "fast", "audit")
	if err != nil {
		t.Fatal(err)
	}
	for _, key := range []string{"1", "2", "3", "4", "5"} {
		if err = streams.Publish(ctx, "audit", key, key); err != nil {
			t.Fatal(err)
		}
	}
	var received []StreamsMessage
	for range 5 {
		received = append(received, receive(t, messages))
	}
	for _, message := range received[:3] {
		if err = streams.Ack(ctx, message); err != nil {
			t.Fatal(err)
		}
	}
	if err = streams.trimAcknowledged(ctx, "audit"); err != nil {
		t.Fatal(err)
	}
	if got := length(); got != 2 {
		t.Fatalf("length %d after trimming, want the 2 unacknowledged entries", got)
	}

	if err = client.XGroupCreate(ctx, "audit", "late", "0").Err(); err != nil {
		t.Fatal(err)
	}
	for _, message := range received[3:] {
		if err = streams.Ack(ctx, message); err != nil {
			t.Fatal(err)
		}
	}
	if err = streams.trimAcknowledged(ctx, "audit"); err != nil {
		t.Fatal(err)
	}
	if got := length(); got != 2 {
		t.Fatalf("length %d after trimming with a group that read nothing, want 2", got)
	}
	if err = client.XGroupDestroy(ctx, "audit", "late").Err(); err != nil {
		t.Fatal(err)
	}
	if err = streams.trimAcknowledged(ctx, "audit"); err != nil {
		t.Fatal(err)
	}
	if got := length(); got != 1 {
		t.Fatalf("length %d after every entry was acknowledged, want the last delivered entry only", got)
	}
}

func TestStreamsTrimsOnItsInterval(t *testing.T) {
	config := fastStreamsConfig()
	config.TrimInterval = 20 * time.Millisecond
	streams := newMiniredisStreams(t, config)
	messages, err := streams.Consume(t.Context(), "readers", "ticks")
	if err != nil {
		t.Fatal(err)
	}
	for _, key := range []string{"1", "2", "3"} {
		if err = streams.Publish(t.Context(), "ticks", key, key); err != nil {
			t.Fatal(err)
		}
	}
	for range 3 {
		if err = streams.Ack(t.Context(), receive(t, messages)); err != nil {
			t.Fatal(err)
		}
	}
	eventually(t, "the acknowledged entries were not trimmed", func() bool {
		count, err := streams.backend.Client().XLen(t.Context(), "ticks").Result()
		return err == nil && count == 1
	})
}

func TestStreamsDeadLettersAfterMaximumDeliveries(t *testing.T) {
	config := fastStreamsConfig()
	config.MaximumDeliveries = 1
	streams := newMiniredisStreams(t, config)
	ctx, cancel := context.WithCancel(t.Context())
	first, err := streams.Consume(ctx, "billing", "{payments}")
	if err != nil {
		t.Fatal(err)
	}
	if err = streams.Publish(t.Context(), "{payments}", "poison", "poison"); err != nil {
		t.Fatal(err)
	}
	receive(t, first)
	cancel()
	awaitClosed(t, first)
	second, err := streams.Consume(t.Context(), "billing", "{payments}")
	if err != nil {
		t.Fatal(err)
	}
	eventually(t, "the message was not dead-lettered", func() bool {
		count, err := streams.backend.Client().XLen(t.Context(), "{payments}:dead").Result()
		return err == nil && count == 1
	})
	select {
	case message := <-second:
		t.Fatalf("a message past its maximum deliveries was routed again: %+v", message)
	default:
	}
}

func TestStreamsConsumeRequiresAHashTagInClusterMode(t *testing.T) {
	streams := newMiniredisStreams(t, fastStreamsConfig())
	streams.cluster = true
	if _, err := streams.Consume(t.Context(), "billing", "orders"); !errors.Is(err, ErrStreamsHashTag) {
		t.Fatalf("Consume of a stream without a hash tag = %v, want ErrStreamsHashTag", err)
	}
	if _, err := streams.Consume(t.Context(), "billing", "orders:{eu}"); err != nil {
		t.Fatalf("Consume of a stream with a hash tag: %v", err)
	}
	for key, want := range map[string]bool{
		"{orders}": true, "orders:{eu}:x": true, "orders": false, "{}orders": false, "orders{": false, "}{a}": true,
	} {
		if got := hasHashTag(key); got != want {
			t.Errorf("hasHashTag(%q) = %v, want %v", key, got, want)
		}
	}
}

func TestStreamsPositionsParseAndCompare(t *testing.T) {
	low, err := parseStreamsPosition("5-10")
	if err != nil {
		t.Fatal(err)
	}
	high, err := parseStreamsPosition("6-0")
	if err != nil {
		t.Fatal(err)
	}
	if low.compare(high) >= 0 || high.compare(low) <= 0 || low.compare(low) != 0 || low.String() != "5-10" {
		t.Fatalf("positions %v and %v compare wrongly", low, high)
	}
	if bare, err := parseStreamsPosition("7"); err != nil || bare != (streamsPosition{milliseconds: 7}) {
		t.Fatalf("parseStreamsPosition(7) = %v, %v; want 7-0", bare, err)
	}
	for _, invalid := range []string{"x-1", "1-y", "", "1-2-3"} {
		if _, err = parseStreamsPosition(invalid); err == nil {
			t.Errorf("parseStreamsPosition(%q) succeeded", invalid)
		}
	}
}
