package inbox

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/0x626f/react/outbox"
)

func TestMessageIdIsTheOutboxMessageId(t *testing.T) {
	var id MessageId = outbox.MessageId("docs:1")
	derived, err := outbox.DeriveMessageId(id, "report")
	if err != nil || derived != "docs:1:report" {
		t.Fatalf("DeriveMessageId(%q) = %q, %v", id, derived, err)
	}
}

// TestInboxStoreContract checks the in-memory store the service tests run on
// against the storage requirements of IStore, IN-1 to IN-7. A consumer's
// store must meet the same requirements.
func TestInboxStoreContract(t *testing.T) {
	cases := []struct {
		name string
		run  func(t *testing.T, suite storeSuite)
	}{
		{"a failed apply leaves no receipt and no write", testStoreRollback},
		{"a committed receipt reports a duplicate with the existing receipt", testStoreDuplicate},
		{"concurrent duplicates apply once", testStoreConcurrentDuplicates},
		{"distinct message ids accept in parallel", testStoreParallel},
		{"owners are isolated", testStoreOwners},
		{"created at comes from the store's clock", testStoreCreatedAt},
		{"purge deletes by duration and limit", testStorePurge},
		{"the watermark never moves back", testStoreWatermark},
		{"a message older than the watermark plus the margin expires", testStoreExpiry},
		{"a message without a production time skips the age check", testStoreUnknownProduction},
		{"accepts race purges without applying twice", testStoreAcceptRacesPurge},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			clock := newFakeClock()
			testCase.run(t, storeSuite{store: newMemoryStore(clock.Now), clock: clock})
		})
	}
}

// storeSuite is one case's in-memory store and the clock it reads.
type storeSuite struct {
	store *memoryStore
	clock *fakeClock
}

func (suite storeSuite) advance(duration time.Duration) { suite.clock.Advance(duration) }

// write records the business write name in the unit of work tx.
func (suite storeSuite) write(_ context.Context, tx *memoryTx, name string) error {
	tx.writes = append(tx.writes, name)
	return nil
}

// accept accepts a message whose apply writes name, and counts the applies.
func (suite storeSuite) accept(ctx context.Context, receipt Receipt, margin time.Duration, name string, applied *atomic.Int64) (Acceptance, error) {
	return suite.store.Accept(ctx, receipt, margin, func(ctx context.Context, tx *memoryTx) error {
		if applied != nil {
			applied.Add(1)
		}
		return suite.write(ctx, tx, name)
	})
}

func receiptOf(owner, id string) Receipt {
	return Receipt{Owner: owner, MessageId: MessageId(id)}
}

func testStoreRollback(t *testing.T, suite storeSuite) {
	failure := errors.New("business failure")
	_, err := suite.store.Accept(t.Context(), receiptOf("o", "m"), 0, func(ctx context.Context, tx *memoryTx) error {
		if err := suite.write(ctx, tx, "lost"); err != nil {
			return err
		}
		return failure
	})
	if !errors.Is(err, failure) {
		t.Fatalf("Accept = %v, want the apply error", err)
	}
	if written := suite.store.writes(); len(written) != 0 {
		t.Fatalf("a failed apply left the writes %v", written)
	}
	var applied atomic.Int64
	acceptance, err := suite.accept(t.Context(), receiptOf("o", "m"), 0, "kept", &applied)
	if err != nil || acceptance.Duplicate || applied.Load() != 1 {
		t.Fatalf("retry = %+v, %v, applied %d; want a fresh accept that applies", acceptance, err, applied.Load())
	}
	if written := suite.store.writes(); !slices.Equal(written, []string{"kept"}) {
		t.Fatalf("writes %v, want [kept]", written)
	}
}

func testStoreDuplicate(t *testing.T, suite storeSuite) {
	var applied atomic.Int64
	attributes := Attributes{"digest": []byte(`"abc"`)}
	receipt := Receipt{Owner: "o", MessageId: "m", Attributes: attributes}
	if acceptance, err := suite.accept(t.Context(), receipt, 0, "once", &applied); err != nil || acceptance.Duplicate {
		t.Fatalf("first accept = %+v, %v", acceptance, err)
	}
	for range 2 {
		acceptance, err := suite.accept(t.Context(), receiptOf("o", "m"), 0, "twice", &applied)
		if err != nil || !acceptance.Duplicate || acceptance.Existing == nil {
			t.Fatalf("repeated accept = %+v, %v; want a duplicate with the existing receipt", acceptance, err)
		}
		existing := acceptance.Existing
		if existing.Owner != "o" || existing.MessageId != "m" || string(existing.Attributes["digest"]) != `"abc"` {
			t.Fatalf("existing receipt = %+v, want the first one", existing)
		}
	}
	if applied.Load() != 1 || !slices.Equal(suite.store.writes(), []string{"once"}) {
		t.Fatalf("applied %d times, writes %v; want once", applied.Load(), suite.store.writes())
	}
}

func testStoreConcurrentDuplicates(t *testing.T, suite storeSuite) {
	const callers = 8
	var applied atomic.Int64
	var group sync.WaitGroup
	for range callers {
		group.Go(func() {
			// A duplicate and a retryable error are both allowed to the loser.
			_, _ = suite.accept(t.Context(), receiptOf("o", "same"), 0, "same", &applied)
		})
	}
	group.Wait()
	if applied.Load() != 1 {
		t.Fatalf("apply ran %d times for one message, want 1", applied.Load())
	}
	if acceptance, err := suite.accept(t.Context(), receiptOf("o", "same"), 0, "same", &applied); err != nil || !acceptance.Duplicate {
		t.Fatalf("accept after the race = %+v, %v; want a duplicate", acceptance, err)
	}
}

func testStoreParallel(t *testing.T, suite storeSuite) {
	const count = 16
	var group sync.WaitGroup
	for index := range count {
		group.Go(func() {
			name := fmt.Sprintf("m-%02d", index)
			if _, err := suite.accept(t.Context(), receiptOf("o", name), 0, name, nil); err != nil {
				t.Errorf("accept %s: %v", name, err)
			}
		})
	}
	group.Wait()
	if got := len(suite.store.writes()); got != count {
		t.Fatalf("%d writes, want %d", got, count)
	}
}

func testStoreOwners(t *testing.T, suite storeSuite) {
	var applied atomic.Int64
	for _, owner := range []string{"first", "second"} {
		acceptance, err := suite.accept(t.Context(), receiptOf(owner, "shared"), 0, owner, &applied)
		if err != nil || acceptance.Duplicate {
			t.Fatalf("accept for %s = %+v, %v; want a fresh accept", owner, acceptance, err)
		}
	}
	if applied.Load() != 2 {
		t.Fatalf("applied %d times, want once per owner", applied.Load())
	}
}

func testStoreCreatedAt(t *testing.T, suite storeSuite) {
	before := suite.clock.Now()
	if _, err := suite.accept(t.Context(), receiptOf("o", "m"), 0, "m", nil); err != nil {
		t.Fatalf("accept: %v", err)
	}
	after := suite.clock.Now()
	acceptance, err := suite.accept(t.Context(), receiptOf("o", "m"), 0, "m", nil)
	if err != nil || !acceptance.Duplicate {
		t.Fatalf("second accept = %+v, %v", acceptance, err)
	}
	createdAt := acceptance.Existing.CreatedAt
	if createdAt.Before(before.Add(-time.Second)) || createdAt.After(after.Add(time.Second)) {
		t.Fatalf("CreatedAt %s is not between the store's clock readings %s and %s", createdAt, before, after)
	}
}

func testStorePurge(t *testing.T, suite storeSuite) {
	for index := range 3 {
		if _, err := suite.accept(t.Context(), receiptOf("o", fmt.Sprintf("old-%d", index)), 0, "old", nil); err != nil {
			t.Fatalf("accept: %v", err)
		}
	}
	suite.advance(time.Hour)
	if _, err := suite.accept(t.Context(), receiptOf("o", "recent"), 0, "recent", nil); err != nil {
		t.Fatalf("accept: %v", err)
	}
	suite.advance(time.Minute)
	if purged, err := suite.store.Purge(t.Context(), 30*time.Minute, 2); err != nil || purged != 2 {
		t.Fatalf("purge with limit 2 = %d, %v; want 2", purged, err)
	}
	if purged, err := suite.store.Purge(t.Context(), 30*time.Minute, 10); err != nil || purged != 1 {
		t.Fatalf("second purge = %d, %v; want the last old receipt", purged, err)
	}
	if purged, err := suite.store.Purge(t.Context(), 30*time.Minute, 10); err != nil || purged != 0 {
		t.Fatalf("third purge = %d, %v; want nothing: the recent receipt stays", purged, err)
	}
	if acceptance, err := suite.accept(t.Context(), receiptOf("o", "recent"), 0, "again", nil); err != nil || !acceptance.Duplicate {
		t.Fatalf("accept of the recent message = %+v, %v; want a duplicate", acceptance, err)
	}
}

func testStoreWatermark(t *testing.T, suite storeSuite) {
	if _, err := suite.store.Purge(t.Context(), time.Hour, 10); err != nil {
		t.Fatalf("purge: %v", err)
	}
	// A later purge with a longer duration would put the watermark back.
	if _, err := suite.store.Purge(t.Context(), 24*time.Hour, 10); err != nil {
		t.Fatalf("purge: %v", err)
	}
	produced := suite.clock.Now().Add(-2 * time.Hour)
	receipt := Receipt{Owner: "o", MessageId: "m", ProducedAt: produced}
	if _, err := suite.accept(t.Context(), receipt, 0, "m", nil); !errors.Is(err, ErrExpired) {
		t.Fatalf("accept of a message produced before the first purge's watermark = %v, want ErrExpired", err)
	}
}

func testStoreExpiry(t *testing.T, suite storeSuite) {
	if _, err := suite.store.Purge(t.Context(), time.Hour, 10); err != nil {
		t.Fatalf("purge: %v", err)
	}
	watermark := suite.clock.Now().Add(-time.Hour)
	margin := 10 * time.Minute
	var applied atomic.Int64
	expired := Receipt{Owner: "o", MessageId: "expired", ProducedAt: watermark.Add(margin - 2*time.Minute)}
	if _, err := suite.accept(t.Context(), expired, margin, "expired", &applied); !errors.Is(err, ErrExpired) {
		t.Fatalf("accept before watermark + margin = %v, want ErrExpired", err)
	}
	if applied.Load() != 0 || len(suite.store.writes()) != 0 {
		t.Fatal("an expired message was applied")
	}
	fresh := Receipt{Owner: "o", MessageId: "fresh", ProducedAt: watermark.Add(margin + 2*time.Minute)}
	if acceptance, err := suite.accept(t.Context(), fresh, margin, "fresh", &applied); err != nil || acceptance.Duplicate {
		t.Fatalf("accept after watermark + margin = %+v, %v; want a fresh accept", acceptance, err)
	}
	// An expired message left no receipt: a later accept with a fresh
	// timestamp applies it.
	expired.ProducedAt = watermark.Add(margin + 2*time.Minute)
	if acceptance, err := suite.accept(t.Context(), expired, margin, "expired", &applied); err != nil || acceptance.Duplicate {
		t.Fatalf("accept after the rejection = %+v, %v; want it to apply", acceptance, err)
	}
}

func testStoreUnknownProduction(t *testing.T, suite storeSuite) {
	suite.advance(24 * time.Hour)
	if _, err := suite.store.Purge(t.Context(), time.Hour, 10); err != nil {
		t.Fatalf("purge: %v", err)
	}
	var applied atomic.Int64
	acceptance, err := suite.accept(t.Context(), receiptOf("o", "untimed"), time.Minute, "untimed", &applied)
	if err != nil || acceptance.Duplicate || applied.Load() != 1 {
		t.Fatalf("accept without ProducedAt after a purge = %+v, %v, applied %d; want a fresh accept", acceptance, err, applied.Load())
	}
}

func testStoreAcceptRacesPurge(t *testing.T, suite storeSuite) {
	const messages = 20
	produced := suite.clock.Now()
	var applied atomic.Int64
	for range 3 {
		var group sync.WaitGroup
		for index := range messages {
			group.Go(func() {
				// Every round redelivers the messages with their original timestamp.
				receipt := Receipt{Owner: "o", MessageId: MessageId(fmt.Sprintf("race-%02d", index)), ProducedAt: produced}
				_, _ = suite.accept(t.Context(), receipt, time.Minute, "race", &applied)
			})
		}
		group.Go(func() {
			if _, err := suite.store.Purge(t.Context(), 0, messages); err != nil {
				t.Errorf("purge: %v", err)
			}
		})
		group.Wait()
		suite.advance(2 * time.Minute)
	}
	if got := applied.Load(); got > messages {
		t.Fatalf("%d applies for %d messages: a purge let a redelivery apply again", got, messages)
	}
}
