package rest

import "errors"

var (
	// ErrConfig rejects an invalid server configuration; the error is a
	// *react.FieldError naming the field.
	ErrConfig = errors.New("rest: invalid configuration")
	// ErrRegistration rejects an invalid Register call: an empty, duplicate or
	// reserved token (the module's own, ServerToken, and ServerInjections), a
	// nil or zero provider, constructor or handler, a handler with an invalid
	// config, an empty injection, a constructor that returned nil, or an
	// invalid prefix.
	ErrRegistration = errors.New("rest: invalid registration")
	// ErrRoute rejects a controller's resources: none, a nil or repeated
	// resource, a malformed path or constraint arguments, no or a nil endpoint,
	// an unknown or a repeated method, a nil handler, a nil middleware, guard,
	// interceptor or filter, or two resources for one method whose paths are
	// equal but for parameter names, constraints, an optional mark or the
	// case of literal text. rest does not compare constraints, so such paths
	// conflict even when their constraints exclude each other
	// ({id:int} and {slug:alpha}).
	ErrRoute = errors.New("rest: invalid route")
	// ErrServer reports a server that cannot listen, or that stopped serving
	// (Server.Probe).
	ErrServer = errors.New("rest: server is not serving")
	// ErrAbandoned reports requests that kept running after a stop ended
	// their context and its abort wait (Config.AbortTimeout) ran out.
	ErrAbandoned = errors.New("rest: requests outlived the shutdown")
	// ErrPanic is wrapped by the *PanicError of a recovered panic. From a
	// pipeline stage, the exception filters receive it; from a handler, a
	// filter or the response's writing, the default answer, 500, is written.
	// The default answer logs the panic's stack.
	ErrPanic = errors.New("rest: request handler panicked")
)
