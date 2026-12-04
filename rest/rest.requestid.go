package rest

import (
	"context"
	"crypto/rand"
	"fmt"
	"strings"

	"github.com/0x626f/fiberext"
	"github.com/0x626f/react/observability"
)

// DefaultRequestIdHeader is the request ID header of a RequestIdConfig that
// sets none.
const DefaultRequestIdHeader = "X-Request-Id"

// DefaultMaxRequestIdLength bounds an inbound request ID when a
// RequestIdConfig sets no bound.
const DefaultMaxRequestIdLength = 128

// requestIdKey is the fiber local holding the requestId, which
// IRequest.RequestId, AccessLog and the panic answer read.
type requestIdKey struct{}

// requestId is a request's ID and the header that carries it.
type requestId struct {
	header string
	id     string
}

// requestIdOf is the ID the RequestId handler gave the request of native, or
// "".
func requestIdOf(native fiberext.Context) string {
	held, _ := native.Locals(requestIdKey{}).(requestId)
	return held.id
}

// restoreRequestId sets the request ID header again, after the response was
// reset.
func restoreRequestId(native fiberext.Context) {
	if held, ok := native.Locals(requestIdKey{}).(requestId); ok {
		native.Set(held.header, held.id)
	}
}

// RequestIdConfig describes the handler RequestId builds. Create it with
// NewRequestIdConfig and configure it with the With methods; each returns the
// config for chaining and replaces the value set before. RequestId reads the
// config when it is called.
type RequestIdConfig struct {
	header     string
	contextKey any
	maxLength  int
	generate   func() string
}

// NewRequestIdConfig returns an empty RequestIdConfig. Defaults: the
// X-Request-Id header, the context key observability.RequestIdCtxKey (so
// records an observability.Service writes carry the ID), inbound IDs up to
// 128 characters, and generated IDs from crypto/rand.Text (26 characters).
func NewRequestIdConfig() *RequestIdConfig {
	return &RequestIdConfig{}
}

// WithHeader sets the header that carries the request ID in and out; the
// default is X-Request-Id. Header names are case-insensitive.
func (config *RequestIdConfig) WithHeader(header string) *RequestIdConfig {
	config.header = header
	return config
}

// WithContextKey sets the key under which the request's ctx holds the ID, a
// string; the default is observability.RequestIdCtxKey. The key must be
// comparable and should be of an unexported type or a typed string, as
// context.WithValue requires.
func (config *RequestIdConfig) WithContextKey(key any) *RequestIdConfig {
	config.contextKey = key
	return config
}

// WithMaxLength bounds an inbound request ID, which may also hold only
// letters, digits and "-_.:"; a longer or other one is replaced by a
// generated ID. The default is 128; it must be positive.
func (config *RequestIdConfig) WithMaxLength(length int) *RequestIdConfig {
	config.maxLength = length
	return config
}

// WithGenerator sets the function that makes the ID of a request without a
// valid inbound one; the default is crypto/rand.Text. It runs concurrently
// and must return unique, non-empty IDs of letters, digits and "-_.:" (the
// length bound does not apply to them); another one is replaced by
// crypto/rand.Text.
func (config *RequestIdConfig) WithGenerator(generate func() string) *RequestIdConfig {
	config.generate = generate
	return config
}

// requestIdHandler is a built RequestId handler.
type requestIdHandler struct {
	header     string
	contextKey any
	maxLength  int
	generate   func() string
}

// RequestId builds the request ID handler from config, for
// RegisterOptions.WithHandlers. For each request it keeps the inbound ID
// header when it holds a valid ID, else generates one; answers with it in the
// same header; and puts it in the request's ctx under the context key, which
// every later handler, middleware, guard, interceptor and controller derives
// from. IRequest.RequestId returns it. A nil config is NewRequestIdConfig().
// An invalid config (a malformed header name, an incomparable context key, a
// negative length) fails composition with ErrRegistration.
//
// Mount it before the handlers that should see the ID in their ctx; AccessLog
// reads it after the request, so their order does not matter to it.
func RequestId(config *RequestIdConfig) *Handler {
	if config == nil {
		config = NewRequestIdConfig()
	}
	built := &requestIdHandler{
		header:     config.header,
		contextKey: config.contextKey,
		maxLength:  config.maxLength,
		generate:   config.generate,
	}
	if built.header == "" {
		built.header = DefaultRequestIdHeader
	}
	if built.contextKey == nil {
		built.contextKey = observability.RequestIdCtxKey
	}
	if built.maxLength == 0 {
		built.maxLength = DefaultMaxRequestIdLength
	}
	if built.generate == nil {
		built.generate = rand.Text
	}
	switch {
	case !headerName(built.header):
		return &Handler{err: fmt.Errorf("%w: RequestId: header %q is not an HTTP header name", ErrRegistration, built.header)}
	case built.maxLength < 0:
		return &Handler{err: fmt.Errorf("%w: RequestId: max length %d is negative", ErrRegistration, built.maxLength)}
	}
	return buildHandler("RequestId", func() *Handler {
		// context.WithValue panics on an incomparable key: find out now.
		_ = context.WithValue(context.Background(), built.contextKey, "")
		return fixedHandler(built.handle)
	})
}

// handle is the fiber handler.
func (handler *requestIdHandler) handle(native fiberext.Context) error {
	id := native.Get(handler.header)
	if !handler.valid(id) {
		// A generated ID goes into the header and the logs: it holds the
		// characters of an inbound one. The length bound is for untrusted
		// input only.
		if id = handler.generate(); !wellFormed(id) {
			id = rand.Text()
		}
	}
	native.Set(handler.header, id)
	native.Locals(requestIdKey{}, requestId{header: handler.header, id: id})
	native.SetContext(context.WithValue(native.Context(), handler.contextKey, id))
	return native.Next()
}

// valid reports whether id is a well-formed request ID within the length
// bound.
func (handler *requestIdHandler) valid(id string) bool {
	return len(id) <= handler.maxLength && wellFormed(id)
}

// wellFormed reports whether id is non-empty and holds only letters, digits
// and "-_.:".
func wellFormed(id string) bool {
	return id != "" && !strings.ContainsFunc(id, func(char rune) bool {
		return !strings.ContainsRune("-_.:", char) && (char < 'a' || char > 'z') && (char < 'A' || char > 'Z') && (char < '0' || char > '9')
	})
}

// headerName reports whether name is an HTTP header name (an RFC 9110
// token).
func headerName(name string) bool {
	return name != "" && !strings.ContainsFunc(name, func(char rune) bool {
		return char <= ' ' || char >= 0x7f || strings.ContainsRune(`()<>@,;:\"/[]?={}`, char)
	})
}

// requestIdSuffix is " (requestId=id)" for a log line, or "" without an ID.
func requestIdSuffix(id string) string {
	if id == "" {
		return ""
	}
	return " (requestId=" + id + ")"
}
