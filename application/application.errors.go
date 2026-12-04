package application

import "errors"

var (
	// ErrBootstrap rejects an invalid application configuration.
	ErrBootstrap = errors.New("application: invalid configuration")
	// ErrRan rejects a second Run of a Process.
	ErrRan = errors.New("application: already ran")
	// ErrShutdownTimeout reports shutdown hooks that had not finished when the
	// shutdown timeout passed; the error names them.
	ErrShutdownTimeout = errors.New("application: shutdown timed out")
)
