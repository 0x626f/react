package config

import "errors"

var (
	// ErrProvider indicates that a configuration projection has no target token.
	ErrProvider = errors.New("config: provider token is required")
	// ErrDuplicate indicates that two providers of one module share a token,
	// or that a projection reuses the token of the configuration itself.
	ErrDuplicate = errors.New("config: duplicate provider token")
	// ErrType indicates that a registered configuration type is neither a
	// struct nor a pointer to one.
	ErrType = errors.New("config: type is not a struct")
	// ErrFormat rejects an unsupported file extension.
	ErrFormat = errors.New("config: unsupported file format")
	// ErrDecode reports environment, dotenv or structured file input that does
	// not decode; its message never quotes the value.
	ErrDecode = errors.New("config: invalid input")
)
