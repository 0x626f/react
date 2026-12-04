package rest

import (
	"fmt"
	"time"

	"github.com/0x626f/author"
	"github.com/0x626f/fiberext"
	"github.com/0x626f/react/observability"
)

// routeKey is the fiber local under which a pipeline leaves its route
// pattern for the access log.
type routeKey struct{}

// AccessLogConfig describes the handler AccessLog builds. Create it with
// NewAccessLogConfig and configure it with the With methods; each returns the
// config for chaining and replaces the value set before. AccessLog reads the
// config when it is called.
type AccessLogConfig struct {
	level  author.LogLevel
	header string
	// levelSet tells a level the caller set from the unset one: author.FATAL
	// is the zero level.
	levelSet bool
}

// NewAccessLogConfig returns an empty AccessLogConfig. Defaults: records at
// info level, and no response time header.
func NewAccessLogConfig() *AccessLogConfig {
	return &AccessLogConfig{}
}

// WithLevel sets the level of the records: author.TRACE, DEBUG, INFO (the
// default), WARNING or ERROR; author.NONE writes none, leaving only the
// response time header. author.FATAL is not a level of records: AccessLog
// fails composition with ErrRegistration for it.
func (config *AccessLogConfig) WithLevel(level author.LogLevel) *AccessLogConfig {
	config.level, config.levelSet = level, true
	return config
}

// WithResponseTimeHeader sets a response header, such as "X-Response-Time",
// that carries the request's duration in milliseconds ("12.345"); the default
// is none. It covers the work up to the header's writing, which is the
// handler's and pipeline's, not the network transfer.
func (config *AccessLogConfig) WithResponseTimeHeader(header string) *AccessLogConfig {
	config.header = header
	return config
}

// AccessLog builds the request timing handler from config, for
// RegisterOptions.WithHandlers. It measures every request, from the handler
// to the answer, and writes one record through the application logger. That
// includes fiber's own errors, such as a body over the limit (413), for which
// fiber runs the handlers again, and the 503 refusals while the server stops,
// which are answered before the handlers and timed from the request's start:
//
//	HTTP GET /api/users/{id} 200 0.412ms (requestId=01J…)
//
// with the method, the route pattern (empty when no route matched; never the
// path, which may carry identifiers or keys), the status, the duration and,
// with the RequestId handler mounted, the request ID. Mount it first to time
// the other handlers too. A nil config is NewAccessLogConfig(). An invalid
// config (an unknown level, a malformed header name) fails composition with
// ErrRegistration.
func AccessLog(config *AccessLogConfig) *Handler {
	if config == nil {
		config = NewAccessLogConfig()
	}
	level, header := config.level, config.header
	if !config.levelSet {
		// An AccessLogConfig{} records at the default level.
		level = author.INFO
	}
	switch {
	case level == author.FATAL || level > author.NONE:
		return &Handler{err: fmt.Errorf("%w: AccessLog: level %d is not trace, debug, info, warning, error or none", ErrRegistration, level)}
	case header != "" && !headerName(header):
		return &Handler{err: fmt.Errorf("%w: AccessLog: header %q is not an HTTP header name", ErrRegistration, header)}
	}
	return &Handler{mount: func(server *Server) fiberext.Handler {
		record := func(native fiberext.Context, started time.Time) {
			elapsed := observability.Millis(time.Since(started))
			if header != "" {
				native.Set(header, elapsed)
			}
			if level == author.NONE {
				return
			}
			route, _ := native.Locals(routeKey{}).(string)
			server.logAt(level, "HTTP %s %s %d %sms%s", native.Method(), route, native.Response().StatusCode(), elapsed, requestIdSuffix(requestIdOf(native)))
		}
		server.accessLogs = append(server.accessLogs, record)
		return func(native fiberext.Context) error {
			started := time.Now()
			// Answer an error or a panic here, as enter would after it, so
			// the record has the status the client gets.
			if err := proceed(native); err != nil {
				if err = server.handleError(native, err); err != nil {
					return err
				}
			}
			record(native, started)
			return nil
		}
	}}
}

// logAt writes message through the server's logger at level.
func (server *Server) logAt(level author.LogLevel, message string, args ...any) {
	switch level {
	case author.TRACE:
		server.logger.Trace(message, args...)
	case author.DEBUG:
		server.logger.Debug(message, args...)
	case author.WARNING:
		server.logger.Warning(message, args...)
	case author.ERROR:
		server.logger.Error(message, args...)
	default:
		server.logger.Info(message, args...)
	}
}
