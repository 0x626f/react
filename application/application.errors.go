package application

import "errors"

var (
	// ErrBootstrap rejects an invalid application configuration.
	ErrBootstrap = errors.New("application: invalid configuration")
	// ErrRan rejects a second Run of a Process.
	ErrRan = errors.New("application: already ran")
)
