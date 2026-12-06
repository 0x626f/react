package rest

import (
	"fmt"

	"github.com/0x626f/fiberext"
)

// Handler is a fiber handler the module runs for every request, before
// routing, in the order RegisterOptions.WithHandlers gives (one registered
// earlier wraps the ones after it). Create it with RequestId, AccessLog,
// CORS, Helmet or NewHandler. A handler that could not be built holds the
// reason, and Register fails composition with it.
type Handler struct {
	// mount returns the fiber handler for the serving instance that runs it.
	mount func(server *instance) fiberext.Handler
	err   error
}

// NewHandler wraps a fiberext handler, such as one of fiber's middlewares,
// for RegisterOptions.WithHandlers. A nil handler fails composition.
func NewHandler(handler fiberext.Handler) *Handler {
	if handler == nil {
		return &Handler{err: fmt.Errorf("%w: a nil fiber handler", ErrRegistration)}
	}
	return fixedHandler(handler)
}

// fixedHandler is a Handler that mounts handler on any server.
func fixedHandler(handler fiberext.Handler) *Handler {
	return &Handler{mount: func(*instance) fiberext.Handler { return handler }}
}

// buildHandler builds the handler named name with build. fiber's middleware
// constructors panic on an invalid configuration; the panic becomes the
// handler's error, so that Register reports it.
func buildHandler(name string, build func() *Handler) (built *Handler) {
	defer func() {
		if recovered := recover(); recovered != nil {
			built = &Handler{err: fmt.Errorf("%w: %s: %v", ErrRegistration, name, recovered)}
		}
	}()
	return build()
}

// valid is why the handler cannot be mounted; neither a nil Handler nor one
// that none of the constructors built can.
func (handler *Handler) valid() error {
	switch {
	case handler == nil:
		return fmt.Errorf("%w: a nil handler", ErrRegistration)
	case handler.err != nil:
		return handler.err
	case handler.mount == nil:
		return fmt.Errorf("%w: a handler not built by RequestId, AccessLog, CORS, Helmet or NewHandler", ErrRegistration)
	}
	return nil
}
