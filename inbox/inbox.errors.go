package inbox

import "errors"

var (
	// ErrInvalid rejects an invalid receipt, config or port.
	ErrInvalid = errors.New("inbox: invalid argument")
	// ErrExpired reports a message older than the purge watermark plus the
	// margin. It means "possibly already applied, possibly never applied": the
	// caller must dead-letter the message for inspection and must never drop it
	// as accepted.
	ErrExpired = errors.New("inbox: message is older than the receipt window")
)
