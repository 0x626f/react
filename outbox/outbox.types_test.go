package outbox

import (
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"sync"
	"testing"
	"time"
)

func TestTerminalErrorWrapsAndNamesItsCause(t *testing.T) {
	cause := errors.New("rejected")
	var err error = &TerminalError{Err: cause}
	if !errors.Is(err, cause) || err.Error() != "rejected" {
		t.Fatalf("TerminalError = %q, want it to wrap and report %q", err, cause)
	}
	wrapped := fmt.Errorf("deliver: %w", err)
	if terminal := (*TerminalError)(nil); !errors.As(wrapped, &terminal) || terminal.Err != cause {
		t.Fatal("errors.As did not find the TerminalError")
	}
	if got := (&TerminalError{}).Error(); got == "" {
		t.Fatal("a TerminalError without a cause has no message")
	}
}

func TestNewOutboxRecordValidateRejectsInvalidRecords(t *testing.T) {
	tests := map[string]NewRecord{
		"no message id":    {Destination: "d"},
		"bad message id":   {MessageId: "a::b", Destination: "d"},
		"no destination":   {MessageId: "a"},
		"reserved digest":  {MessageId: "a", Destination: "d", Attributes: Attributes{"digest": []byte(`"x"`)}},
		"reserved attempt": {MessageId: "a", Destination: "d", Attributes: Attributes{"attempts": []byte(`1`)}},
		"not JSON":         {MessageId: "a", Destination: "d", Attributes: Attributes{"payload": []byte(`{`)}},
	}
	for name, record := range tests {
		if err := record.validate(); !errors.Is(err, ErrInvalid) {
			t.Errorf("%s: validate() = %v, want ErrInvalid", name, err)
		}
	}
	valid := NewRecord{MessageId: "a:b", Destination: "d", Attributes: Attributes{"payload": []byte(`{"n":1}`)}}
	if err := valid.validate(); err != nil {
		t.Fatalf("validate() of a valid record = %v", err)
	}
}

// TestOutboxStoreContract checks the in-memory store the service tests run on
// against the storage requirements of IStore: OUT-1 to OUT-10, OUT-12
// and OUT-13. A consumer's store must meet the same requirements.
func TestOutboxStoreContract(t *testing.T) {
	cases := []struct {
		name string
		run  func(t *testing.T, suite storeSuite)
	}{
		{"append commits and rolls back with the unit of work", testStoreAppendUnitOfWork},
		{"append reports duplicates and conflicts", testStoreAppendDuplicates},
		{"append stores attributes verbatim", testStoreAppendAttributes},
		{"parallel appends of distinct ids all land", testStoreParallelAppends},
		{"claim returns pending records of the destinations in order", testStoreClaimOrder},
		{"concurrent claims never share a record", testStoreClaimExclusive},
		{"an expired lease is taken over", testStoreClaimTakeover},
		{"release holds the record for the delay", testStoreReleaseGate},
		{"stale owners and settled records are fenced", testStoreFencing},
		{"settled records are never claimed", testStoreSettlement},
		{"replay returns settled records to pending", testStoreReplay},
		{"purge deletes only settled records older than the duration", testStorePurge},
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

const (
	suiteLease = time.Minute
	suiteOwner = "suite-owner"
)

func (suite storeSuite) advance(duration time.Duration) { suite.clock.Advance(duration) }

// transact runs work in one unit of work of the store: it commits when work
// returns nil and returns work's error otherwise.
func (suite storeSuite) transact(work func(*memoryTx) error) error {
	tx := suite.store.begin()
	if err := work(tx); err != nil {
		return err
	}
	tx.commit()
	return nil
}

// append commits records in one unit of work and returns the results.
func (suite storeSuite) append(t *testing.T, records ...NewRecord) []AppendResult {
	t.Helper()
	results, err := suite.tryAppend(t, records...)
	if err != nil {
		t.Fatalf("append %v: %v", records, err)
	}
	return results
}

func (suite storeSuite) tryAppend(t *testing.T, records ...NewRecord) ([]AppendResult, error) {
	t.Helper()
	var results []AppendResult
	err := suite.transact(func(tx *memoryTx) error {
		var err error
		results, err = suite.store.Append(t.Context(), tx, records...)
		return err
	})
	return results, err
}

func (suite storeSuite) claim(t *testing.T, owner string, limit int, destinations ...string) []Record {
	t.Helper()
	records, err := suite.store.Claim(t.Context(), Claim{Owner: owner, Destinations: destinations, Limit: limit, LeaseDuration: suiteLease})
	if err != nil {
		t.Fatalf("claim: %v", err)
	}
	return records
}

func suiteRecord(id, destination string) NewRecord {
	return NewRecord{MessageId: MessageId(id), Destination: destination}
}

func messageIds(records []Record) []MessageId {
	ids := make([]MessageId, len(records))
	for index, record := range records {
		ids[index] = record.MessageId
	}
	return ids
}

func digestAttributes(digest string) Attributes {
	encoded, err := json.Marshal(digest)
	if err != nil {
		panic(err)
	}
	return Attributes{AttributeDigest: encoded}
}

func testStoreAppendUnitOfWork(t *testing.T, suite storeSuite) {
	rollback := errors.New("rollback")
	err := suite.transact(func(tx *memoryTx) error {
		if _, err := suite.store.Append(t.Context(), tx, suiteRecord("rolled-back", "d")); err != nil {
			return err
		}
		return rollback
	})
	if !errors.Is(err, rollback) {
		t.Fatalf("transaction error = %v, want the rollback error", err)
	}
	if claimed := suite.claim(t, suiteOwner, 10, "d"); len(claimed) != 0 {
		t.Fatalf("a rolled back append was claimed: %v", messageIds(claimed))
	}
	suite.append(t, suiteRecord("committed", "d"))
	if got := messageIds(suite.claim(t, suiteOwner, 10, "d")); !slices.Equal(got, []MessageId{"committed"}) {
		t.Fatalf("claimed %v, want [committed]", got)
	}
}

func testStoreAppendDuplicates(t *testing.T, suite storeSuite) {
	if results := suite.append(t, suiteRecord("a", "d")); results[0].Duplicate {
		t.Fatal("first append reported a duplicate")
	}
	if results := suite.append(t, suiteRecord("a", "d")); !results[0].Duplicate {
		t.Fatal("repeated append of a pending record did not report a duplicate")
	}
	suite.append(t, NewRecord{MessageId: "digested", Destination: "d", Attributes: digestAttributes("one")})
	if results := suite.append(t, NewRecord{MessageId: "digested", Destination: "d", Attributes: digestAttributes("one")}); !results[0].Duplicate {
		t.Fatal("append with the same digest was not a duplicate")
	}
	if _, err := suite.tryAppend(t, NewRecord{MessageId: "digested", Destination: "d", Attributes: digestAttributes("two")}); !errors.Is(err, ErrConflict) {
		t.Fatalf("append with a different digest = %v, want ErrConflict", err)
	}
	if results := suite.append(t, NewRecord{MessageId: "digested", Destination: "d"}); !results[0].Duplicate {
		t.Fatal("append without a digest was not a duplicate of a digested record")
	}
	for _, settle := range []string{"completed", "failed"} {
		id := MessageId("settled-" + settle)
		suite.append(t, NewRecord{MessageId: id, Destination: "settled", Attributes: digestAttributes("one")})
		claimed := suite.claim(t, suiteOwner, 10, "settled")
		for _, record := range claimed {
			if record.MessageId != id {
				continue
			}
			var err error
			if settle == "completed" {
				err = suite.store.Complete(t.Context(), id, record.Owner)
			} else {
				err = suite.store.Fail(t.Context(), id, record.Owner, Failure{Reason: "test"})
			}
			if err != nil {
				t.Fatalf("settle %s: %v", id, err)
			}
		}
		if results := suite.append(t, NewRecord{MessageId: id, Destination: "settled", Attributes: digestAttributes("one")}); !results[0].Duplicate {
			t.Fatalf("append of a %s record was not a duplicate", settle)
		}
		if _, err := suite.tryAppend(t, NewRecord{MessageId: id, Destination: "settled", Attributes: digestAttributes("two")}); !errors.Is(err, ErrConflict) {
			t.Fatalf("append of a %s record with another digest = %v, want ErrConflict", settle, err)
		}
	}
}

func testStoreAppendAttributes(t *testing.T, suite storeSuite) {
	attributes := Attributes{"payload": []byte(`{"b":1,"a":[true,null]}`), "custom": []byte(`"x"`)}
	suite.append(t, NewRecord{MessageId: "attributes", Destination: "d", Attributes: attributes})
	claimed := suite.claim(t, suiteOwner, 1, "d")
	if len(claimed) != 1 {
		t.Fatalf("claimed %d records, want 1", len(claimed))
	}
	for key, want := range attributes {
		got, ok := claimed[0].Attributes[key]
		if !ok || !jsonEqual(got, want) {
			t.Fatalf("attribute %q = %s, want %s", key, got, want)
		}
	}
}

func testStoreParallelAppends(t *testing.T, suite storeSuite) {
	const count = 16
	var group sync.WaitGroup
	failures := make(chan error, count)
	for index := range count {
		group.Go(func() {
			_, err := suite.tryAppend(t, suiteRecord(fmt.Sprintf("parallel-%02d", index), "d"))
			failures <- err
		})
	}
	group.Wait()
	close(failures)
	for err := range failures {
		if err != nil {
			t.Fatalf("parallel append: %v", err)
		}
	}
	if got := len(suite.claim(t, suiteOwner, count, "d")); got != count {
		t.Fatalf("claimed %d records, want %d", got, count)
	}
}

func testStoreClaimOrder(t *testing.T, suite storeSuite) {
	suite.append(t, suiteRecord("b", "one"), suiteRecord("a", "one"), suiteRecord("other", "two"))
	suite.advance(time.Millisecond)
	suite.append(t, suiteRecord("c", "one"), suiteRecord("d", "one"))
	first := suite.claim(t, "first", 3, "one")
	if got := messageIds(first); !slices.Equal(got, []MessageId{"a", "b", "c"}) {
		t.Fatalf("claimed %v, want [a b c]: CreatedAt, then MessageId, at most Limit", got)
	}
	for _, record := range first {
		if record.Owner != "first" || record.Takeover || record.CreatedAt.IsZero() || record.UpdatedAt.IsZero() {
			t.Fatalf("claimed record %+v: want owner first, no takeover and times set", record)
		}
	}
	if got := messageIds(suite.claim(t, "second", 10, "one")); !slices.Equal(got, []MessageId{"d"}) {
		t.Fatalf("second claim = %v, want [d]", got)
	}
	if got := messageIds(suite.claim(t, "third", 10, "two")); !slices.Equal(got, []MessageId{"other"}) {
		t.Fatalf("claim of another destination = %v, want [other]", got)
	}
}

func testStoreClaimExclusive(t *testing.T, suite storeSuite) {
	const records, claimers = 12, 4
	for index := range records {
		suite.append(t, suiteRecord(fmt.Sprintf("exclusive-%02d", index), "d"))
	}
	var mu sync.Mutex
	seen := map[MessageId]int{}
	var group sync.WaitGroup
	for index := range claimers {
		group.Go(func() {
			claimed, err := suite.store.Claim(t.Context(), Claim{Owner: fmt.Sprintf("claimer-%d", index), Destinations: []string{"d"}, Limit: records, LeaseDuration: suiteLease})
			if err != nil {
				t.Errorf("claim: %v", err)
				return
			}
			mu.Lock()
			defer mu.Unlock()
			for _, record := range claimed {
				seen[record.MessageId]++
			}
		})
	}
	group.Wait()
	if len(seen) != records {
		t.Fatalf("%d records were claimed, want %d", len(seen), records)
	}
	for id, count := range seen {
		if count != 1 {
			t.Fatalf("record %s was claimed %d times", id, count)
		}
	}
}

func testStoreClaimTakeover(t *testing.T, suite storeSuite) {
	suite.append(t, suiteRecord("lease", "d"))
	suite.claim(t, "crashed", 1, "d")
	suite.advance(suiteLease / 2)
	if claimed := suite.claim(t, "early", 1, "d"); len(claimed) != 0 {
		t.Fatalf("a held lease was claimed: %v", messageIds(claimed))
	}
	suite.advance(suiteLease)
	claimed := suite.claim(t, "taker", 1, "d")
	if len(claimed) != 1 || !claimed[0].Takeover || claimed[0].Owner != "taker" {
		t.Fatalf("claim after expiry = %+v, want one takeover owned by taker", claimed)
	}
	if err := suite.store.Complete(t.Context(), "lease", "crashed"); !errors.Is(err, ErrLeaseLost) {
		t.Fatalf("complete by the previous owner = %v, want ErrLeaseLost", err)
	}
}

func testStoreReleaseGate(t *testing.T, suite storeSuite) {
	attributes := Attributes{"attempts": []byte("2")}
	suite.append(t, suiteRecord("gate", "d"))
	suite.claim(t, "owner", 1, "d")
	if err := suite.store.Release(t.Context(), "gate", "owner", time.Hour, attributes); err != nil {
		t.Fatalf("release: %v", err)
	}
	if claimed := suite.claim(t, "early", 1, "d"); len(claimed) != 0 {
		t.Fatalf("a released record was claimed before its delay: %v", messageIds(claimed))
	}
	suite.advance(2 * time.Hour)
	claimed := suite.claim(t, "later", 1, "d")
	if len(claimed) != 1 || claimed[0].Takeover || claimed[0].Attributes.Attempts() != 2 {
		t.Fatalf("claim after the delay = %+v, want one fresh record with attempts 2", claimed)
	}
}

func testStoreFencing(t *testing.T, suite storeSuite) {
	suite.append(t, suiteRecord("fence", "d"))
	suite.claim(t, "owner", 1, "d")
	operations := map[string]func(owner string) error{
		"renew":    func(owner string) error { return suite.store.Renew(t.Context(), "fence", owner) },
		"complete": func(owner string) error { return suite.store.Complete(t.Context(), "fence", owner) },
		"release": func(owner string) error {
			return suite.store.Release(t.Context(), "fence", owner, 0, nil)
		},
		"fail": func(owner string) error {
			return suite.store.Fail(t.Context(), "fence", owner, Failure{Reason: "test"})
		},
	}
	for name, operation := range operations {
		if err := operation("stale"); !errors.Is(err, ErrLeaseLost) {
			t.Fatalf("%s by a stale owner = %v, want ErrLeaseLost", name, err)
		}
	}
	if err := suite.store.Complete(t.Context(), "fence", "owner"); err != nil {
		t.Fatalf("complete by the owner: %v", err)
	}
	for name, operation := range operations {
		if err := operation("owner"); !errors.Is(err, ErrLeaseLost) {
			t.Fatalf("%s of a settled record = %v, want ErrLeaseLost", name, err)
		}
	}
}

func testStoreSettlement(t *testing.T, suite storeSuite) {
	suite.append(t, suiteRecord("done", "d"), suiteRecord("dead", "d"))
	for _, record := range suite.claim(t, "owner", 2, "d") {
		var err error
		if record.MessageId == "done" {
			err = suite.store.Complete(t.Context(), record.MessageId, "owner")
		} else {
			err = suite.store.Fail(t.Context(), record.MessageId, "owner", Failure{Reason: "test"})
		}
		if err != nil {
			t.Fatalf("settle %s: %v", record.MessageId, err)
		}
	}
	suite.advance(2 * suiteLease)
	if claimed := suite.claim(t, "later", 10, "d"); len(claimed) != 0 {
		t.Fatalf("settled records were claimed: %v", messageIds(claimed))
	}
}

func testStoreReplay(t *testing.T, suite storeSuite) {
	attributes := Attributes{"attempts": []byte("3"), "payload": []byte(`"p"`)}
	suite.append(t,
		NewRecord{MessageId: "completed", Destination: "d", Attributes: attributes},
		NewRecord{MessageId: "failed", Destination: "d", Attributes: attributes},
		suiteRecord("pending", "other"),
	)
	for _, record := range suite.claim(t, "owner", 2, "d") {
		var err error
		if record.MessageId == "completed" {
			err = suite.store.Complete(t.Context(), record.MessageId, "owner")
		} else {
			err = suite.store.Fail(t.Context(), record.MessageId, "owner", Failure{Reason: "test"})
		}
		if err != nil {
			t.Fatalf("settle %s: %v", record.MessageId, err)
		}
	}
	for _, id := range []MessageId{"completed", "failed", "pending"} {
		if err := suite.store.Replay(t.Context(), id); err != nil {
			t.Fatalf("replay %s: %v", id, err)
		}
	}
	if err := suite.store.Replay(t.Context(), "missing"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("replay of a missing record = %v, want ErrNotFound", err)
	}
	replayed := suite.claim(t, "again", 10, "d")
	if len(replayed) != 2 {
		t.Fatalf("claimed %v after the replay, want completed and failed", messageIds(replayed))
	}
	for _, record := range replayed {
		if record.Takeover || record.Attributes.Attempts() != 0 {
			t.Fatalf("replayed %s = %+v: want a free record without attempts", record.MessageId, record)
		}
		if payload, _ := record.Attributes.Payload(); !jsonEqual(payload, []byte(`"p"`)) {
			t.Fatalf("replayed %s lost its payload: %s", record.MessageId, payload)
		}
	}
	if got := messageIds(suite.claim(t, "other", 10, "other")); !slices.Equal(got, []MessageId{"pending"}) {
		t.Fatalf("replay changed a pending record: claimed %v", got)
	}
}

func testStorePurge(t *testing.T, suite storeSuite) {
	for index := range 3 {
		suite.append(t, suiteRecord(fmt.Sprintf("old-%d", index), "d"))
	}
	suite.append(t, suiteRecord("pending", "other"), suiteRecord("leased", "leased"))
	suite.claim(t, "leaser", 1, "leased")
	for _, record := range suite.claim(t, "owner", 3, "d") {
		if err := suite.store.Complete(t.Context(), record.MessageId, "owner"); err != nil {
			t.Fatalf("complete %s: %v", record.MessageId, err)
		}
	}
	suite.advance(time.Hour)
	suite.append(t, suiteRecord("recent", "d"))
	for _, record := range suite.claim(t, "owner", 1, "d") {
		if err := suite.store.Complete(t.Context(), record.MessageId, "owner"); err != nil {
			t.Fatalf("complete %s: %v", record.MessageId, err)
		}
	}
	suite.advance(time.Minute)
	purged, err := suite.store.Purge(t.Context(), 30*time.Minute, 2)
	if err != nil || purged != 2 {
		t.Fatalf("purge with limit 2 = %d, %v; want 2, nil", purged, err)
	}
	if purged, err = suite.store.Purge(t.Context(), 30*time.Minute, 10); err != nil || purged != 1 {
		t.Fatalf("second purge = %d, %v; want the last old record only", purged, err)
	}
	if purged, err = suite.store.Purge(t.Context(), 30*time.Minute, 10); err != nil || purged != 0 {
		t.Fatalf("third purge = %d, %v; want nothing more: pending, leased and recent records stay", purged, err)
	}
	if err = suite.store.Replay(t.Context(), "old-0"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("replay of a purged record = %v, want ErrNotFound", err)
	}
	if err = suite.store.Replay(t.Context(), "recent"); err != nil {
		t.Fatalf("replay of a recent record: %v", err)
	}
	if got := messageIds(suite.claim(t, "later", 10, "other")); !slices.Equal(got, []MessageId{"pending"}) {
		t.Fatalf("pending record after the purge: claimed %v", got)
	}
}
