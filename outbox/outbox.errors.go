package outbox

import "errors"

var (
	// ErrInvalid rejects an invalid record, attributes, config or port.
	ErrInvalid = errors.New("outbox: invalid argument")
	// ErrInvalidMessageId rejects a part or a base that JoinMessageId or
	// DeriveMessageId cannot use.
	ErrInvalidMessageId = errors.New("outbox: invalid message id")
	// ErrConflict reports an append of an existing MessageId with a different
	// digest.
	ErrConflict = errors.New("outbox: message id exists with a different digest")
	// ErrLeaseLost reports that the caller no longer owns the record, or that
	// the record is settled.
	ErrLeaseLost = errors.New("outbox: lease lost")
	// ErrNotFound reports a replay of a record that was never appended or has
	// been purged.
	ErrNotFound = errors.New("outbox: record not found")
)
