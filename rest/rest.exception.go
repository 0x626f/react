package rest

import (
	"cmp"
	"errors"
	"net/http"
)

// Exception is an error with the HTTP answer it stands for, as NestJS's
// HttpException: return one from any stage and the default filter writes its
// status and the JSON {"statusCode", "message", "details"}. The cause is never
// written; it is kept for errors.Is, errors.As and the filters.
type Exception struct {
	status  int
	message string
	details any
	cause   error
}

// NewException returns an Exception of status with message; an empty message
// is the status text. A status outside 100–599, such as an unset 0, is 500:
// HTTP has no such status, and the failure must not read as a success.
func NewException(status int, message string) *Exception {
	if status < 100 || status > 599 {
		status = http.StatusInternalServerError
	}
	return &Exception{status: status, message: cmp.Or(message, http.StatusText(status))}
}

// BadRequest is a 400 Exception.
func BadRequest(message string) *Exception { return NewException(http.StatusBadRequest, message) }

// Unauthorized is a 401 Exception.
func Unauthorized(message string) *Exception { return NewException(http.StatusUnauthorized, message) }

// Forbidden is a 403 Exception.
func Forbidden(message string) *Exception { return NewException(http.StatusForbidden, message) }

// NotFound is a 404 Exception.
func NotFound(message string) *Exception { return NewException(http.StatusNotFound, message) }

// Conflict is a 409 Exception.
func Conflict(message string) *Exception { return NewException(http.StatusConflict, message) }

// UnprocessableEntity is a 422 Exception.
func UnprocessableEntity(message string) *Exception {
	return NewException(http.StatusUnprocessableEntity, message)
}

// InternalServerError is a 500 Exception.
func InternalServerError(message string) *Exception {
	return NewException(http.StatusInternalServerError, message)
}

// WithDetails sets the details written beside the message, such as the
// invalid fields, and returns the exception.
func (exception *Exception) WithDetails(details any) *Exception {
	exception.details = details
	return exception
}

// WithCause sets the error the exception stands for, and returns the
// exception. The cause is not written to the client.
func (exception *Exception) WithCause(cause error) *Exception {
	exception.cause = cause
	return exception
}

// Status is the HTTP status the exception answers with.
func (exception *Exception) Status() int { return exception.status }

// Message is the message written to the client.
func (exception *Exception) Message() string { return exception.message }

// Details are written beside the message; nil writes none.
func (exception *Exception) Details() any { return exception.details }

func (exception *Exception) Error() string {
	if exception.cause == nil {
		return "rest: " + http.StatusText(exception.status) + ": " + exception.message
	}
	return "rest: " + http.StatusText(exception.status) + ": " + exception.message + ": " + exception.cause.Error()
}

// Unwrap is the cause; nil for a nil *Exception too, so that errors.Is and
// errors.AsType can walk past one.
func (exception *Exception) Unwrap() error {
	if exception == nil {
		return nil
	}
	return exception.cause
}

// Response is the JSON answer of the exception.
func (exception *Exception) Response() *Response {
	return Respond(exception.status, exceptionBody{
		StatusCode: exception.status,
		Message:    exception.message,
		Details:    exception.details,
	})
}

// exceptionBody is the JSON an Exception is written as.
type exceptionBody struct {
	StatusCode int    `json:"statusCode"`
	Message    string `json:"message"`
	Details    any    `json:"details,omitempty"`
}

// badRequest is err as an Exception: itself when it is a non-nil one,
// otherwise a 400 with its message.
func badRequest(err error) *Exception {
	if exception, ok := errors.AsType[*Exception](err); ok && exception != nil {
		return exception
	}
	return BadRequest(err.Error()).WithCause(err)
}
