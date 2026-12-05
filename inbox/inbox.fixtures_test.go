package inbox

import (
	"cmp"
	"context"
	"errors"
	"maps"
	"slices"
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

// fixtureParts lets a case change what the fixture composes.
type fixtureParts struct {
	settings Config
	// skipStore and skipConfig leave a token out of the graph.
	skipStore, skipConfig bool
	// store replaces the in-memory store as the port.
	store IStore[*memoryTx]
	// registrations is how many times Register is imported; one when zero.
	registrations int
}

// fixture is one composed application with an inbox over a test double. It
// lives inside a synctest bubble: time passes when every goroutine waits.
type fixture struct {
	t        *testing.T
	store    *memoryStore
	services *runtime.ConfigurationService
	service  *Service[*memoryTx]
	process  *application.Process
}

func newFixtureParts() fixtureParts {
	return fixtureParts{settings: Config{
		Window:        react.Duration(time.Hour),
		Margin:        react.Duration(time.Minute),
		PurgeInterval: react.Duration(time.Minute),
		PurgeBatch:    2,
	}}
}

// compose builds the application, returning the error Setup reports.
func compose(parts fixtureParts) (*fixture, error) {
	store := newMemoryStore(time.Now)
	var port IStore[*memoryTx] = store
	if parts.store != nil {
		port = parts.store
	}
	built := &fixture{store: store}
	logger := author.New(author.Config{Level: author.FATAL})
	root := gioc.NewModule("InboxTest").Global().
		Import(application.Register(nil), runtime.Register(nil)).
		Provide(
			application.ProvideConfig(application.Config().WithName("inbox-test")),
			runtime.ProvideConfig(runtime.Config()),
			runtime.ProvideConfigurationStore(&fakeConfigurationStore{}),
			gioc.ValueProvider(react.LoggerToken, react.ILogger(logger), true),
			gioc.FactoryProvider("InboxTestCapture", gioc.NewFactory(gioc.Inject(runtime.ConfigurationServiceToken, ServiceToken), gioc.Singleton, func(values gioc.Injections) (*fixture, error) {
				values.Require(runtime.ConfigurationServiceToken, ServiceToken)
				built.services = runtime.ResolveConfigurationService(values)
				built.service = ResolveService[*memoryTx](values)
				return built, nil
			}), false),
		)
	for range max(parts.registrations, 1) {
		root.Import(Register[*memoryTx]())
	}
	if !parts.skipStore {
		root.Provide(ProvideStore(port))
	}
	if !parts.skipConfig {
		root.Provide(ProvideConfig(&parts.settings))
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

// close stops the inbox and ends the application.
func (built *fixture) close() {
	built.t.Helper()
	if err := built.services.Stop(ServiceToken, context.Background()); err != nil {
		built.t.Errorf("stop: %v", err)
	}
	if err := built.process.Shutdown(); err != nil {
		built.t.Errorf("shutdown: %v", err)
	}
	synctest.Wait()
}

// pass lets duration go by and every goroutine settle.
func (built *fixture) pass(duration time.Duration) {
	time.Sleep(duration)
	synctest.Wait()
}

// accept accepts a message whose apply writes its id.
func (built *fixture) accept(owner, id string, producedAt time.Time) (Acceptance, error) {
	return built.service.Accept(context.Background(), Receipt{Owner: owner, MessageId: MessageId(id), ProducedAt: producedAt}, func(_ context.Context, tx *memoryTx) error {
		tx.writes = append(tx.writes, id)
		return nil
	})
}

// errBusy is the retryable error a concurrent accept of an uncertain key gets.
var errBusy = errors.New("inbox test: the first accept of this message is uncertain")

// memoryTx is the unit of work of memoryStore. Its writes become visible only
// when the accept commits.
type memoryTx struct {
	writes []string
}

type receiptKey struct {
	owner     string
	messageId MessageId
}

// memoryStore is the in-memory test double of IStore. It follows
// the store contract: accepts hold a read lock on the watermark that a purge
// excludes, and one key is accepted at a time.
type memoryStore struct {
	now func() time.Time
	// watermark guards mark: accepts read it, purges raise it.
	watermark sync.RWMutex
	mark      time.Time

	mu       sync.Mutex
	receipts map[receiptKey]StoredReceipt
	inflight map[receiptKey]bool
	written  []string
	// purges counts the Purge calls.
	purges int
	// onPurge is called with each purge's arguments, when set.
	onPurge func(olderThan time.Duration, limit int)
}

func newMemoryStore(now func() time.Time) *memoryStore {
	return &memoryStore{now: now, receipts: map[receiptKey]StoredReceipt{}, inflight: map[receiptKey]bool{}}
}

var _ IStore[*memoryTx] = (*memoryStore)(nil)

func (store *memoryStore) Accept(ctx context.Context, receipt Receipt, margin time.Duration, apply func(context.Context, *memoryTx) error) (Acceptance, error) {
	store.watermark.RLock()
	defer store.watermark.RUnlock()
	key := receiptKey{receipt.Owner, receipt.MessageId}
	store.mu.Lock()
	if existing, found := store.receipts[key]; found {
		store.mu.Unlock()
		return Acceptance{Duplicate: true, Existing: cloneReceipt(existing)}, nil
	}
	if !store.mark.IsZero() && !receipt.ProducedAt.IsZero() && receipt.ProducedAt.Before(store.mark.Add(margin)) {
		store.mu.Unlock()
		return Acceptance{}, ErrExpired
	}
	if store.inflight[key] {
		store.mu.Unlock()
		return Acceptance{}, errBusy
	}
	store.inflight[key] = true
	store.mu.Unlock()

	tx := &memoryTx{}
	err := apply(ctx, tx)

	store.mu.Lock()
	defer store.mu.Unlock()
	delete(store.inflight, key)
	if err != nil {
		return Acceptance{}, err
	}
	store.receipts[key] = StoredReceipt{
		Owner:      receipt.Owner,
		MessageId:  receipt.MessageId,
		Attributes: maps.Clone(receipt.Attributes),
		CreatedAt:  store.now(),
	}
	store.written = append(store.written, tx.writes...)
	return Acceptance{}, nil
}

func cloneReceipt(receipt StoredReceipt) *StoredReceipt {
	receipt.Attributes = maps.Clone(receipt.Attributes)
	return &receipt
}

func (store *memoryStore) Purge(_ context.Context, olderThan time.Duration, limit int) (int, error) {
	store.watermark.Lock()
	defer store.watermark.Unlock()
	store.mu.Lock()
	defer store.mu.Unlock()
	store.purges++
	if store.onPurge != nil {
		store.onPurge(olderThan, limit)
	}
	store.mark = latest(store.mark, store.now().Add(-olderThan))
	var expired []receiptKey
	for key, receipt := range store.receipts {
		if receipt.CreatedAt.Before(store.mark) {
			expired = append(expired, key)
		}
	}
	slices.SortFunc(expired, func(left, right receiptKey) int {
		return cmp.Or(
			store.receipts[left].CreatedAt.Compare(store.receipts[right].CreatedAt),
			cmp.Compare(left.owner, right.owner),
			cmp.Compare(left.messageId, right.messageId),
		)
	})
	expired = expired[:min(len(expired), limit)]
	for _, key := range expired {
		delete(store.receipts, key)
	}
	return len(expired), nil
}

func latest(left, right time.Time) time.Time {
	if left.After(right) {
		return left
	}
	return right
}

// writes returns the writes of committed accepts.
func (store *memoryStore) writes() []string {
	store.mu.Lock()
	defer store.mu.Unlock()
	return slices.Clone(store.written)
}

// receiptCount returns how many receipts are stored.
func (store *memoryStore) receiptCount() int {
	store.mu.Lock()
	defer store.mu.Unlock()
	return len(store.receipts)
}

// purgeCount returns how many Purge calls ran.
func (store *memoryStore) purgeCount() int {
	store.mu.Lock()
	defer store.mu.Unlock()
	return store.purges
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
