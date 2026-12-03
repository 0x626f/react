package postgres

import "errors"

// ErrConfig rejects an invalid PostgreSQL configuration; the error is a
// *react.FieldError naming the field.
var ErrConfig = errors.New("postgres: invalid configuration")

// ErrInvalid rejects the options of Register: a repository declared without a
// token or constructor, or a token registered twice.
var ErrInvalid = errors.New("postgres: invalid registration")
