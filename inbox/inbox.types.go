package inbox

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/0x626f/react/outbox"
)

var (
	// ErrInvalid rejects an invalid receipt, config or port.
	ErrInvalid = errors.New("inbox: invalid argument")
	// ErrExpired reports a message older than the purge watermark plus the
	// margin. It means "possibly already applied, possibly never applied": the
	// caller must dead-letter the message for inspection and must never drop it
	// as accepted.
	ErrExpired = errors.New("inbox: message is older than the receipt window")
)

// MessageId is the identity of a message, the same type as outbox.MessageId.
type MessageId = outbox.MessageId

// Attributes is the JSON object of application metadata of a receipt, for
// example a digest for conflict checks. A nil value means {}.
type Attributes map[string]json.RawMessage

// Receipt is what a consumer hands to Service.Accept.
type Receipt struct {
	// Owner is the consuming identity. It is fixed, unlike the outbox owner,
	// which is a lease.
	Owner string
	// MessageId is usually the producer's outbox MessageId.
	MessageId  MessageId
	Attributes Attributes
	// ProducedAt is when the producer created the message, on the producer's
	// clock. It is required when Config.Window > 0, and is not stored.
	ProducedAt time.Time
}

// StoredReceipt is a receipt a store keeps. Its key is (Owner, MessageId).
type StoredReceipt struct {
	Owner      string
	MessageId  MessageId
	Attributes Attributes
	// CreatedAt is the store's time of acceptance, the retention anchor.
	CreatedAt time.Time
}

// Acceptance is the outcome of an accept.
type Acceptance struct {
	// Duplicate is true when a receipt already existed: apply did not run.
	Duplicate bool
	// Existing is the stored receipt when Duplicate is true.
	Existing *StoredReceipt
}

// IStore is the consumer's storage of receipts. Tx is the consumer's
// unit-of-work type. Each store also keeps one purge watermark: the latest
// now − olderThan any purge has used. It never moves back, and restarts do not
// reset it. The store's clock is the only clock for CreatedAt and the
// watermark.
type IStore[Tx any] interface {
	// Accept opens the unit of work and reads the purge watermark under a lock
	// that excludes a concurrent purge. A message produced before
	// watermark + margin is rejected with ErrExpired, without writing; a
	// receipt whose ProducedAt is zero skips this check, which the service
	// allows only while Window is zero. An
	// existing receipt returns Duplicate. Otherwise Accept records the receipt
	// with CreatedAt from the store's clock, calls apply and commits. A failed
	// apply leaves no receipt.
	Accept(ctx context.Context, receipt Receipt, margin time.Duration, apply func(context.Context, Tx) error) (Acceptance, error)
	// Purge advances the watermark to now − olderThan on the store's clock
	// (never backwards) and deletes at most limit receipts created before the
	// watermark, in one unit of work. It returns how many it deleted.
	Purge(ctx context.Context, olderThan time.Duration, limit int) (int, error)
}
