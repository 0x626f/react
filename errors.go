package react

import "fmt"

// FieldError rejects one configuration field. Err is the package's sentinel
// (for example postgres.ErrConfig), so errors.Is matches it; Field is the
// field's path and Reason says what it must be. Neither contains a value.
type FieldError struct {
	Field  string
	Reason string
	Err    error
}

func (err *FieldError) Error() string {
	if err.Err == nil {
		return fmt.Sprintf("%s: %s", err.Field, err.Reason)
	}
	return fmt.Sprintf("%v: %s: %s", err.Err, err.Field, err.Reason)
}

func (err *FieldError) Unwrap() error { return err.Err }

// InvalidField returns a FieldError for field of the package config sentinel.
func InvalidField(sentinel error, field, reason string) error {
	return &FieldError{Field: field, Reason: reason, Err: sentinel}
}
