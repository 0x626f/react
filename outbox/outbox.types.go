package outbox

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/0x626f/gioc"
)

// TerminalError is returned by an ISink when the record must fail and
// never be retried.
type TerminalError struct {
	Err error
}

// Error returns the message of the wrapped error.
func (err *TerminalError) Error() string {
	if err == nil || err.Err == nil {
		return "outbox: terminal delivery failure"
	}
	return err.Err.Error()
}

// Unwrap returns the wrapped error.
func (err *TerminalError) Unwrap() error {
	if err == nil {
		return nil
	}
	return err.Err
}

// RetryAfterError is returned by an ISink when the delivery failed and the
// target named when to try again, for example a Retry-After header. It counts
// as a failed attempt like any other error; the record is released after the
// longer of the backoff and Delay.
type RetryAfterError struct {
	Err   error
	Delay time.Duration
}

// RetryAfter wraps err, which may be nil, as a failed attempt that is retried
// no sooner than delay from now.
func RetryAfter(err error, delay time.Duration) error {
	return &RetryAfterError{Err: err, Delay: delay}
}

// Error returns the message of the wrapped error.
func (err *RetryAfterError) Error() string {
	if err == nil || err.Err == nil {
		return "outbox: delivery failed, retry later"
	}
	return err.Err.Error()
}

// Unwrap returns the wrapped error.
func (err *RetryAfterError) Unwrap() error {
	if err == nil {
		return nil
	}
	return err.Err
}

// DeferredError is returned by an ISink that made no attempt: the record is
// released after Delay with its attempts unchanged, so the budget is not
// spent. It is for a transport that is switched off or not ready. Delay must
// be positive: a zero delay would be claimed and released again at once,
// forever and for free, so the service treats it as a failed attempt that
// wraps ErrInvalid.
type DeferredError struct {
	Delay time.Duration
}

// Defer returns the error that releases the record after delay, which must be
// positive, without counting an attempt.
func Defer(delay time.Duration) error { return &DeferredError{Delay: delay} }

// Error describes the deferral.
func (err *DeferredError) Error() string { return "outbox: delivery deferred" }

// MessageId is the internal identity of a message: the outbox record key, the
// message identity the sink sends, and the receiver's inbox key.
type MessageId string

// Reserved keys of Attributes. Every key is optional.
const (
	// AttributePayload is the body the sink sends. The producer writes it.
	AttributePayload = "payload"
	// AttributeDigest is written by Service.Append when
	// Config.Digest is true.
	AttributeDigest = "digest"
	// AttributeAttempts counts failed or lost delivery attempts. The
	// Service writes it when the retry policy tracks attempts.
	AttributeAttempts = "attempts"
)

// Attributes is the JSON object of a record's content and metadata. A
// nil value means {}. React reads only the digest and attempts keys.
type Attributes map[string]json.RawMessage

// NewRecord is a record a producer appends.
type NewRecord struct {
	MessageId   MessageId
	Destination string
	Attributes  Attributes
}

// Record is a claimed pending record.
type Record struct {
	NewRecord
	// Owner is the lease holder of the claim.
	Owner string
	// Takeover is true when the claim took over an expired lease.
	Takeover  bool
	CreatedAt time.Time
	UpdatedAt time.Time
}

// AppendResult is the outcome of appending one record.
type AppendResult struct {
	MessageId MessageId
	// Duplicate is true when the MessageId already existed and nothing was
	// written.
	Duplicate bool
}

// Claim asks a store for pending records.
type Claim struct {
	Owner         string
	Destinations  []string
	Limit         int
	LeaseDuration time.Duration
}

// Failure is the settlement of a record that is never retried.
type Failure struct {
	Reason string
}

// IStore is the consumer's storage of outbox records. Tx is the
// consumer's unit-of-work type. The store persists Attributes verbatim, and
// its clock is the only clock for CreatedAt, UpdatedAt, lease expiry, the
// retry gate and purge: the service passes durations, never absolute times.
// An operation called with an owner that no longer holds the record returns
// ErrLeaseLost.
type IStore[Tx any] interface {
	// Append writes pending records inside the consumer's unit of work tx.
	Append(ctx context.Context, tx Tx, records ...NewRecord) ([]AppendResult, error)
	// Claim returns pending records of the requested destinations that are
	// free with their retry gate passed, or whose lease expired, at most Limit
	// of them, ordered by CreatedAt then MessageId. It sets Owner and UpdatedAt.
	Claim(ctx context.Context, request Claim) ([]Record, error)
	// Renew moves the lease clock of a record the owner holds.
	Renew(ctx context.Context, messageId MessageId, owner string) error
	// Complete settles the record as completed.
	Complete(ctx context.Context, messageId MessageId, owner string) error
	// Release makes the record claimable again after delay, measured on the
	// store's clock, and stores attributes as given.
	Release(ctx context.Context, messageId MessageId, owner string, delay time.Duration, attributes Attributes) error
	// Fail settles the record as failed with the reason.
	Fail(ctx context.Context, messageId MessageId, owner string, failure Failure) error
	// Replay returns a settled record to pending: no owner, no retry gate, no
	// attempts attribute. It does nothing for a pending record and returns
	// ErrNotFound for a missing one.
	Replay(ctx context.Context, messageId MessageId) error
	// Purge deletes at most limit settled records whose UpdatedAt is older
	// than olderThan on the store's clock, and returns how many. It never
	// deletes a pending record.
	Purge(ctx context.Context, olderThan time.Duration, limit int) (int, error)
}

// ISink is the consumer's delivery port. There is one sink per
// application. Routing a destination to a transport, reading the payload or
// building the body from the consumer's data, mapping attributes to transport
// metadata and confirming acceptance are the sink's business.
type ISink interface {
	// Dependencies returns the runtime.ConfigurationService keys of the
	// services the sink delivers through, for example a producer endpoint. It
	// is called once, when the outbox registers. Every key must belong to a
	// service the sink injects, so that the service is constructed, and
	// registered, before the outbox. An empty result means no dependency.
	Dependencies() []gioc.Token
	// Destinations lists the destinations the sink delivers. It is called at
	// each start.
	Destinations(ctx context.Context) ([]string, error)
	// Deliver returns nil once the target durably accepted the record, a
	// *TerminalError if it never will, Defer(delay) if it made no attempt,
	// RetryAfter(err, delay) to retry no sooner than delay, and any other error
	// to retry by the backoff. It returns promptly when ctx is cancelled.
	Deliver(ctx context.Context, record Record) error
}

// validate checks a record a producer appends: the MessageId, the destination
// and the attributes, which must be JSON and must not set the keys React owns.
func (record NewRecord) validate() error {
	if err := record.MessageId.Validate(); err != nil {
		return fmt.Errorf("%w: %w", ErrInvalid, err)
	}
	if record.Destination == "" {
		return fmt.Errorf("%w: record %s has no destination", ErrInvalid, record.MessageId)
	}
	for key, value := range record.Attributes {
		switch {
		case key == AttributeDigest || key == AttributeAttempts:
			return fmt.Errorf("%w: record %s sets the reserved attribute %q", ErrInvalid, record.MessageId, key)
		case !json.Valid(value):
			return fmt.Errorf("%w: record %s attribute %q is not JSON", ErrInvalid, record.MessageId, key)
		}
	}
	return nil
}

// marshalString is the JSON encoding of text.
func marshalString(text string) (json.RawMessage, error) {
	return json.Marshal(text)
}
