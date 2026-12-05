package outbox

import (
	"context"
	"encoding/json"
	"errors"
	"maps"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/0x626f/author"
	"github.com/0x626f/gioc"
	"github.com/0x626f/react"
	"github.com/0x626f/react/application"
	"github.com/0x626f/react/application/config"
	"github.com/0x626f/react/application/runtime"
)

// fakeConfigurationStore is the test double of runtime.IConfigurationStore:
// react ships no memory store.
type fakeConfigurationStore struct {
	mu     sync.Mutex
	stored map[gioc.Token]config.IConfig
}

func (store *fakeConfigurationStore) Load(_ context.Context, key gioc.Token) (config.IConfig, error) {
	store.mu.Lock()
	defer store.mu.Unlock()
	return store.stored[key], nil
}

func (store *fakeConfigurationStore) Save(_ context.Context, key gioc.Token, value config.IConfig) error {
	store.mu.Lock()
	defer store.mu.Unlock()
	if store.stored == nil {
		store.stored = map[gioc.Token]config.IConfig{}
	}
	store.stored[key] = value
	return nil
}

// fakeSink is a programmable ISink.
type fakeSink struct {
	mu           sync.Mutex
	dependencies []gioc.Token
	destinations []string
	listErr      error
	deliver      func(ctx context.Context, record Record) error
	delivered    []Record
	deliveredAt  []time.Time
	// delivering is signalled when a delivery starts.
	delivering chan MessageId
}

func newFakeSink(destinations ...string) *fakeSink {
	return &fakeSink{destinations: destinations, delivering: make(chan MessageId, 64)}
}

func (sink *fakeSink) Dependencies() []gioc.Token { return sink.dependencies }

func (sink *fakeSink) Destinations(context.Context) ([]string, error) {
	sink.mu.Lock()
	defer sink.mu.Unlock()
	return sink.destinations, sink.listErr
}

func (sink *fakeSink) Deliver(ctx context.Context, record Record) error {
	sink.mu.Lock()
	sink.delivered = append(sink.delivered, record)
	sink.deliveredAt = append(sink.deliveredAt, time.Now())
	deliver := sink.deliver
	sink.mu.Unlock()
	sink.delivering <- record.MessageId
	if deliver == nil {
		return nil
	}
	return deliver(ctx, record)
}

func (sink *fakeSink) set(deliver func(context.Context, Record) error) {
	sink.mu.Lock()
	defer sink.mu.Unlock()
	sink.deliver = deliver
}

func (sink *fakeSink) deliveries() int {
	sink.mu.Lock()
	defer sink.mu.Unlock()
	return len(sink.delivered)
}

func (sink *fakeSink) times() []time.Time {
	sink.mu.Lock()
	defer sink.mu.Unlock()
	return append([]time.Time(nil), sink.deliveredAt...)
}

var _ ISink = (*fakeSink)(nil)

// serviceConfig is the config the service cases start from.
func serviceConfig() Config {
	return Config{
		Workers:         2,
		ClaimBatch:      10,
		LeaseDuration:   react.Duration(time.Minute),
		LeaseMargin:     react.Duration(time.Second),
		RenewInterval:   react.Duration(10 * time.Second),
		PollInterval:    react.Duration(time.Second),
		ShutdownTimeout: react.Duration(5 * time.Second),
		Retry: Retry{
			Delay:    react.Duration(10 * time.Second),
			MaxDelay: react.Duration(80 * time.Second),
			Budget:   3,
		},
	}
}

// fixture is one composed application with an outbox over test doubles. It
// lives inside a synctest bubble: time passes when every goroutine waits.
type fixture struct {
	t        *testing.T
	store    *memoryStore
	sink     *fakeSink
	configs  *fakeConfigurationStore
	services *runtime.ConfigurationService
	service  *Service[*memoryTx]
	process  *application.Process
}

// fixtureParts lets a case change what the fixture composes.
type fixtureParts struct {
	settings Config
	sink     *fakeSink
	// extra is added to the root module, for example a sink dependency.
	extra []gioc.IProvider
	// skipStore and skipSink leave a port out of the graph.
	skipStore, skipSink bool
	// store replaces the in-memory store as the port.
	store IStore[*memoryTx]
	// wrap, when set, wraps the in-memory store into the port.
	wrap func(*memoryStore) IStore[*memoryTx]
	// registrations is how many times Register is imported; one when zero.
	registrations int
}

func newFixtureParts(destinations ...string) fixtureParts {
	return fixtureParts{settings: serviceConfig(), sink: newFakeSink(destinations...)}
}

// compose builds the application, returning the error Setup reports.
func compose(parts fixtureParts) (*fixture, error) {
	store := newMemoryStore(time.Now)
	configs := &fakeConfigurationStore{}
	var port IStore[*memoryTx] = store
	switch {
	case parts.store != nil:
		port = parts.store
	case parts.wrap != nil:
		port = parts.wrap(store)
	}
	logger := author.New(author.Config{Level: author.FATAL})
	built := &fixture{store: store, sink: parts.sink, configs: configs}
	root := gioc.NewModule("OutboxTest").Global().
		Import(application.Register(nil), runtime.Register(nil)).
		Provide(
			application.ProvideConfig(application.Config().WithName("outbox-test")),
			runtime.ProvideConfig(runtime.Config()),
			runtime.ProvideConfigurationStore(configs),
			ProvideConfig(&parts.settings),
			gioc.ValueProvider(react.LoggerToken, react.ILogger(logger), true),
			gioc.FactoryProvider("OutboxTestCapture", gioc.NewFactory(gioc.Inject(runtime.ConfigurationServiceToken, ServiceToken), gioc.Singleton, func(values gioc.Injections) (*fixture, error) {
				values.Require(runtime.ConfigurationServiceToken, ServiceToken)
				built.services = runtime.ResolveConfigurationService(values)
				built.service = ResolveService[*memoryTx](values)
				return built, nil
			}), false),
		).Provide(parts.extra...)
	for range max(parts.registrations, 1) {
		root.Import(Register[*memoryTx]())
	}
	if !parts.skipStore {
		root.Provide(ProvideStore(port))
	}
	if !parts.skipSink {
		root.Provide(ProvideSink(parts.sink))
	}
	process, err := application.Setup(root)
	if err != nil {
		return nil, err
	}
	built.process = process
	return built, nil
}

// newFixture composes the application or fails the test.
func newFixture(t *testing.T, parts fixtureParts) *fixture {
	t.Helper()
	built, err := compose(parts)
	if err != nil {
		t.Fatalf("compose: %v", err)
	}
	built.t = t
	return built
}

// close stops the outbox and ends the application.
func (built *fixture) close() {
	built.t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	if err := built.services.Stop(ServiceToken, ctx); err != nil {
		built.t.Errorf("stop: %v", err)
	}
	if err := built.process.Shutdown(); err != nil {
		built.t.Errorf("shutdown: %v", err)
	}
	synctest.Wait()
}

// append commits records in one unit of work through the service.
func (built *fixture) append(records ...NewRecord) ([]AppendResult, error) {
	tx := built.store.begin()
	results, err := built.service.Append(context.Background(), tx, records...)
	if err != nil {
		return nil, err
	}
	tx.commit()
	return results, nil
}

func (built *fixture) mustAppend(records ...NewRecord) {
	built.t.Helper()
	if _, err := built.append(records...); err != nil {
		built.t.Fatalf("append: %v", err)
	}
}

// pass lets duration go by and every goroutine settle.
func (built *fixture) pass(duration time.Duration) {
	time.Sleep(duration)
	synctest.Wait()
}

// state returns the stored state of a record, "missing" when it is not stored.
func (built *fixture) state(messageId MessageId) string {
	if record := built.store.snapshot(messageId); record != nil {
		return record.state
	}
	return "missing"
}

// failOn makes the store fail operation with err for the next count calls, or
// for ever when count is negative.
func (built *fixture) failOn(operation string, count int, err error) {
	var mu sync.Mutex
	built.store.mu.Lock()
	defer built.store.mu.Unlock()
	built.store.fault = func(seen string) error {
		mu.Lock()
		defer mu.Unlock()
		if seen != operation || count == 0 {
			return nil
		}
		count--
		return err
	}
}

// blockUntilCancelled is a sink behavior that waits for its context.
func blockUntilCancelled(ctx context.Context, _ Record) error {
	<-ctx.Done()
	return context.Cause(ctx)
}

var errTarget = errors.New("target unavailable")

// memoryTx is the unit of work of memoryStore: appends become visible when it
// commits.
type memoryTx struct {
	store  *memoryStore
	staged []NewRecord
}

// memoryRecord is one stored record.
type memoryRecord struct {
	NewRecord
	state     string
	owner     string
	failure   string
	createdAt time.Time
	updatedAt time.Time
	retryAt   time.Time
}

const (
	statePending   = "pending"
	stateCompleted = "completed"
	stateFailed    = "failed"
)

// memoryStore is the in-memory test double of IStore. It follows
// the store contract and keeps its own clock, so tests move time without
// sleeping. The fault hooks let a test break one operation.
type memoryStore struct {
	mu      sync.Mutex
	now     func() time.Time
	records map[MessageId]*memoryRecord
	changed chan struct{}
	// fault returns an error that replaces the named operation ("claim",
	// "renew", "complete", "release", "fail", "purge"); nil lets it run.
	fault func(operation string) error
	// observed lists the operations the service ran, oldest first.
	observed []string
	// owners lists the owner of every claim, oldest first.
	owners []string
	// settlers lists the owner of every accepted complete, release and fail,
	// oldest first.
	settlers []string
}

func newMemoryStore(now func() time.Time) *memoryStore {
	return &memoryStore{now: now, records: map[MessageId]*memoryRecord{}, changed: make(chan struct{})}
}

var _ IStore[*memoryTx] = (*memoryStore)(nil)

// begin opens a unit of work.
func (store *memoryStore) begin() *memoryTx { return &memoryTx{store: store} }

// commit applies the staged appends.
func (tx *memoryTx) commit() {
	store := tx.store
	store.mu.Lock()
	defer store.mu.Unlock()
	now := store.now()
	for _, record := range tx.staged {
		if _, exists := store.records[record.MessageId]; exists {
			continue
		}
		store.records[record.MessageId] = &memoryRecord{
			NewRecord: cloneRecord(record),
			state:     statePending,
			createdAt: now,
			updatedAt: now,
		}
	}
	tx.staged = nil
	store.signalLocked()
}

func cloneRecord(record NewRecord) NewRecord {
	record.Attributes = maps.Clone(record.Attributes)
	return record
}

// signalLocked wakes the waiters of changes.
func (store *memoryStore) signalLocked() {
	close(store.changed)
	store.changed = make(chan struct{})
}

func (store *memoryStore) faultLocked(operation string) error {
	store.observed = append(store.observed, operation)
	if store.fault != nil {
		return store.fault(operation)
	}
	return nil
}

func (store *memoryStore) Append(_ context.Context, tx *memoryTx, records ...NewRecord) ([]AppendResult, error) {
	store.mu.Lock()
	defer store.mu.Unlock()
	results := make([]AppendResult, len(records))
	for index, record := range records {
		existing, duplicate := store.records[record.MessageId]
		var stored Attributes
		if duplicate {
			stored = existing.Attributes
		} else if position := slices.IndexFunc(tx.staged, func(staged NewRecord) bool { return staged.MessageId == record.MessageId }); position >= 0 {
			duplicate, stored = true, tx.staged[position].Attributes
		}
		if duplicate {
			storedDigest, storedHas := stored.Digest()
			newDigest, newHas := record.Attributes.Digest()
			if storedHas && newHas && storedDigest != newDigest {
				return nil, ErrConflict
			}
			results[index] = AppendResult{MessageId: record.MessageId, Duplicate: true}
			continue
		}
		tx.staged = append(tx.staged, cloneRecord(record))
		results[index] = AppendResult{MessageId: record.MessageId}
	}
	return results, nil
}

func (store *memoryStore) Claim(_ context.Context, request Claim) ([]Record, error) {
	store.mu.Lock()
	defer store.mu.Unlock()
	if err := store.faultLocked("claim"); err != nil {
		return nil, err
	}
	store.owners = append(store.owners, request.Owner)
	now := store.now()
	var candidates []*memoryRecord
	for _, record := range store.records {
		if record.state != statePending || !slices.Contains(request.Destinations, record.Destination) {
			continue
		}
		expired := record.owner != "" && !record.updatedAt.Add(request.LeaseDuration).After(now)
		free := record.owner == "" && !record.retryAt.After(now)
		if free || expired {
			candidates = append(candidates, record)
		}
	}
	slices.SortFunc(candidates, func(left, right *memoryRecord) int {
		if byTime := left.createdAt.Compare(right.createdAt); byTime != 0 {
			return byTime
		}
		return strings.Compare(string(left.MessageId), string(right.MessageId))
	})
	claimed := make([]Record, 0, min(len(candidates), request.Limit))
	for _, record := range candidates[:min(len(candidates), request.Limit)] {
		takeover := record.owner != ""
		record.owner, record.updatedAt, record.retryAt = request.Owner, now, time.Time{}
		claimed = append(claimed, Record{
			NewRecord: cloneRecord(record.NewRecord),
			Owner:     request.Owner,
			Takeover:  takeover,
			CreatedAt: record.createdAt,
			UpdatedAt: now,
		})
	}
	if len(claimed) > 0 {
		store.signalLocked()
	}
	return claimed, nil
}

// heldLocked returns the pending record owner holds, or ErrLeaseLost.
func (store *memoryStore) heldLocked(messageId MessageId, owner string) (*memoryRecord, error) {
	record := store.records[messageId]
	if record == nil || record.state != statePending || record.owner != owner {
		return nil, ErrLeaseLost
	}
	return record, nil
}

func (store *memoryStore) Renew(_ context.Context, messageId MessageId, owner string) error {
	return store.settle("renew", messageId, owner, func(record *memoryRecord, now time.Time) { record.updatedAt = now })
}

func (store *memoryStore) Complete(_ context.Context, messageId MessageId, owner string) error {
	return store.settle("complete", messageId, owner, func(record *memoryRecord, now time.Time) {
		record.state, record.owner, record.updatedAt = stateCompleted, "", now
	})
}

func (store *memoryStore) Release(_ context.Context, messageId MessageId, owner string, delay time.Duration, attributes Attributes) error {
	return store.settle("release", messageId, owner, func(record *memoryRecord, now time.Time) {
		record.owner, record.updatedAt, record.retryAt = "", now, now.Add(delay)
		record.Attributes = maps.Clone(attributes)
	})
}

func (store *memoryStore) Fail(_ context.Context, messageId MessageId, owner string, failure Failure) error {
	return store.settle("fail", messageId, owner, func(record *memoryRecord, now time.Time) {
		record.state, record.owner, record.updatedAt, record.failure = stateFailed, "", now, failure.Reason
	})
}

// settle applies change to the record owner holds, after the fault hook.
func (store *memoryStore) settle(operation string, messageId MessageId, owner string, change func(*memoryRecord, time.Time)) error {
	store.mu.Lock()
	defer store.mu.Unlock()
	if err := store.faultLocked(operation); err != nil {
		return err
	}
	record, err := store.heldLocked(messageId, owner)
	if err != nil {
		return err
	}
	change(record, store.now())
	if operation != "renew" {
		store.settlers = append(store.settlers, owner)
	}
	store.signalLocked()
	return nil
}

// settledBy reports whether owner settled a record.
func (store *memoryStore) settledBy(owner string) bool {
	store.mu.Lock()
	defer store.mu.Unlock()
	return slices.Contains(store.settlers, owner)
}

// claimOwner returns the owner of the index-th claim.
func (store *memoryStore) claimOwner(index int) string {
	store.mu.Lock()
	defer store.mu.Unlock()
	return store.owners[index]
}

func (store *memoryStore) Replay(_ context.Context, messageId MessageId) error {
	store.mu.Lock()
	defer store.mu.Unlock()
	record := store.records[messageId]
	switch {
	case record == nil:
		return ErrNotFound
	case record.state == statePending:
		return nil
	}
	attributes := maps.Clone(record.Attributes)
	delete(attributes, AttributeAttempts)
	record.Attributes = attributes
	record.state, record.owner, record.failure = statePending, "", ""
	record.retryAt, record.updatedAt = time.Time{}, store.now()
	store.signalLocked()
	return nil
}

func (store *memoryStore) Purge(_ context.Context, olderThan time.Duration, limit int) (int, error) {
	store.mu.Lock()
	defer store.mu.Unlock()
	if err := store.faultLocked("purge"); err != nil {
		return 0, err
	}
	horizon := store.now().Add(-olderThan)
	var expired []*memoryRecord
	for _, record := range store.records {
		if record.state != statePending && record.updatedAt.Before(horizon) {
			expired = append(expired, record)
		}
	}
	slices.SortFunc(expired, func(left, right *memoryRecord) int {
		return strings.Compare(string(left.MessageId), string(right.MessageId))
	})
	expired = expired[:min(len(expired), limit)]
	for _, record := range expired {
		delete(store.records, record.MessageId)
	}
	if len(expired) > 0 {
		store.signalLocked()
	}
	return len(expired), nil
}

// snapshot returns a copy of the record, nil when it does not exist.
func (store *memoryStore) snapshot(messageId MessageId) *memoryRecord {
	store.mu.Lock()
	defer store.mu.Unlock()
	record := store.records[messageId]
	if record == nil {
		return nil
	}
	copied := *record
	copied.Attributes = maps.Clone(record.Attributes)
	return &copied
}

// watch returns a channel that closes on the next change.
func (store *memoryStore) watch() <-chan struct{} {
	store.mu.Lock()
	defer store.mu.Unlock()
	return store.changed
}

// operations returns how many times the service ran operation.
func (store *memoryStore) operations(operation string) int {
	store.mu.Lock()
	defer store.mu.Unlock()
	count := 0
	for _, seen := range store.observed {
		if seen == operation {
			count++
		}
	}
	return count
}

// fakeClock is a clock tests move by hand.
type fakeClock struct {
	mu  sync.Mutex
	now time.Time
}

func newFakeClock() *fakeClock {
	return &fakeClock{now: time.Date(2026, time.December, 3, 12, 0, 0, 0, time.UTC)}
}

func (clock *fakeClock) Now() time.Time {
	clock.mu.Lock()
	defer clock.mu.Unlock()
	return clock.now
}

func (clock *fakeClock) Advance(duration time.Duration) {
	clock.mu.Lock()
	defer clock.mu.Unlock()
	clock.now = clock.now.Add(duration)
}

// jsonEqual reports whether two JSON texts hold the same value.
func jsonEqual(left, right []byte) bool {
	var leftValue, rightValue any
	if json.Unmarshal(left, &leftValue) != nil || json.Unmarshal(right, &rightValue) != nil {
		return false
	}
	leftCanonical, _ := json.Marshal(leftValue)
	rightCanonical, _ := json.Marshal(rightValue)
	return string(leftCanonical) == string(rightCanonical)
}
