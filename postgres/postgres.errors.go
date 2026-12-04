package postgres

import "errors"

var (
	// ErrConfig rejects an invalid PostgreSQL configuration; the error is a
	// *react.FieldError naming the field.
	ErrConfig = errors.New("postgres: invalid configuration")
	// ErrInvalid rejects the options of Register: a repository declared without a
	// token or constructor, or a token registered twice.
	ErrInvalid = errors.New("postgres: invalid registration")
)
