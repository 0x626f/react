package observability

import "errors"

var (
	// ErrNoLogger reports a Service whose logger was never set.
	ErrNoLogger = errors.New("observability: logger is not set")
	// ErrLoggerSet rejects setting the logger of a Service a second time.
	ErrLoggerSet = errors.New("observability: logger is already set")
	// ErrUnsupportedLogger rejects a logger that cannot write JSON records:
	// the service writes through an *author.Logger only.
	ErrUnsupportedLogger = errors.New("observability: logger must be an *author.Logger")
)
