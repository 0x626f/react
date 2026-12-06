package rest

import (
	"context"
	"errors"
	"net/http"
	"regexp"
	"strings"
	"testing"

	"github.com/0x626f/author"
	"github.com/0x626f/fiberext"
)

func TestAccessLogRecordsMethodRouteStatusDurationAndRequestId(t *testing.T) {
	harness := mustCompose(t, Options().WithPrefix("/api").
		WithHandlers(AccessLog(nil), RequestId(nil)).
		WithControllers(static("User", MethodGet, NewResource("/users/{id}"), func(context.Context, IRequest) (IResponse, error) { return OK("ada"), nil })))

	harness.call(t, http.MethodGet, "/api/users/7", "", "X-Request-Id", "req-1").expect(t, http.StatusOK, "ada")
	harness.call(t, http.MethodGet, "/api/missing", "", "X-Request-Id", "req-2")
	infos := harness.logger.at("INFO")
	want := []*regexp.Regexp{
		regexp.MustCompile(`^HTTP GET /api/users/\{id\} 200 \d+\.\d{3}ms \(requestId=req-1\)$`),
		regexp.MustCompile(`^HTTP GET  404 \d+\.\d{3}ms \(requestId=req-2\)$`),
	}
	if len(infos) != len(want) {
		t.Fatalf("info logs = %q, want %d records", infos, len(want))
	}
	for index, pattern := range want {
		if !pattern.MatchString(infos[index]) {
			t.Fatalf("record %q, want %s", infos[index], pattern)
		}
	}
}

func TestAccessLogLevelHeaderAndNone(t *testing.T) {
	ping := static("Ping", MethodGet, NewResource("/ping"), func(context.Context, IRequest) (IResponse, error) { return OK("pong"), nil })
	debug := mustCompose(t, Options().WithHandlers(AccessLog(NewAccessLogConfig().WithLevel(author.DEBUG))).WithControllers(ping))
	debug.call(t, http.MethodGet, "/ping", "").expect(t, http.StatusOK, "pong")
	if records := debug.logger.at("DEBUG"); len(records) != 1 || !strings.HasPrefix(records[0], "HTTP GET /ping 200 ") || strings.Contains(records[0], "requestId") {
		t.Fatalf("debug logs = %q, want one record without a request ID", records)
	}

	silent := mustCompose(t, Options().
		WithHandlers(AccessLog(NewAccessLogConfig().WithLevel(author.NONE).WithResponseTimeHeader("X-Response-Time"))).
		WithControllers(static("Ping", MethodGet, NewResource("/ping"), func(context.Context, IRequest) (IResponse, error) { return OK("pong"), nil })))
	reply := silent.call(t, http.MethodGet, "/ping", "")
	if !regexp.MustCompile(`^\d+\.\d{3}$`).MatchString(reply.header.Get("X-Response-Time")) {
		t.Fatalf("X-Response-Time = %q, want milliseconds", reply.header.Get("X-Response-Time"))
	}
	if entries := silent.logger.all(); len(entries) != 0 {
		t.Fatalf("logs = %q, want none at level NONE", entries)
	}
}

func TestWithoutAccessLogNothingIsRecorded(t *testing.T) {
	harness := mustCompose(t, Options().WithControllers(
		static("Ping", MethodGet, NewResource("/ping"), func(context.Context, IRequest) (IResponse, error) { return OK("pong"), nil }),
	))

	harness.call(t, http.MethodGet, "/ping", "").expect(t, http.StatusOK, "pong")
	if infos := harness.logger.at("INFO"); len(infos) != 0 {
		t.Fatalf("info logs = %q, want none without the handler", infos)
	}
}

func TestAccessLogRejectsInvalidConfigs(t *testing.T) {
	for name, config := range map[string]*AccessLogConfig{
		"unknown level": NewAccessLogConfig().WithLevel(author.NONE + 1),
		"fatal level":   NewAccessLogConfig().WithLevel(author.FATAL),
		"header":        NewAccessLogConfig().WithResponseTimeHeader("X Time"),
	} {
		t.Run(name, func(t *testing.T) {
			if err := AccessLog(config).valid(); !errors.Is(err, ErrRegistration) {
				t.Fatalf("AccessLog(%s) = %v, want ErrRegistration", name, err)
			}
		})
	}
}

func TestAccessLogRecordsRequestsThatPanicOutsideThePipeline(t *testing.T) {
	harness := mustCompose(t, Options().
		WithHandlers(AccessLog(nil), NewHandler(func(native fiberext.Context) error {
			if native.Path() == "/boom" {
				panic("handler bug")
			}
			return native.Next()
		})).
		WithControllers(static("Encode", MethodGet, NewResource("/encode"), func(context.Context, IRequest) (IResponse, error) {
			return OK(panicking{}), nil
		})))

	for _, path := range []string{"/boom", "/encode"} {
		harness.call(t, http.MethodGet, path, "").expect(t, http.StatusInternalServerError, `{"statusCode":500,"message":"Internal Server Error"}`)
	}
	infos := harness.logger.at("INFO")
	if len(infos) != 2 || !strings.HasPrefix(infos[0], "HTTP GET  500 ") || !strings.HasPrefix(infos[1], "HTTP GET /encode 500 ") {
		t.Fatalf("info logs = %q, want a 500 record for each panic", infos)
	}
}

func TestZeroAccessLogConfigRecordsAtInfo(t *testing.T) {
	harness := mustCompose(t, Options().
		WithHandlers(AccessLog(&AccessLogConfig{})).
		WithControllers(static("Ping", MethodGet, NewResource("/ping"), func(context.Context, IRequest) (IResponse, error) { return OK("pong"), nil })))

	harness.call(t, http.MethodGet, "/ping", "").expect(t, http.StatusOK, "pong")
	if infos := harness.logger.at("INFO"); len(infos) != 1 {
		t.Fatalf("info logs = %q, want one record", infos)
	}
}

func TestAccessLogRecordsAnswersGivenBeforeTheHandlers(t *testing.T) {
	config := localConfig()
	config.BodyLimit = 8
	harness, err := compose(t, config, Register(Options().
		WithHandlers(AccessLog(NewAccessLogConfig().WithResponseTimeHeader("X-Response-Time"))).
		WithControllers(static("Echo", MethodPost, NewResource("/echo"), func(context.Context, IRequest) (IResponse, error) { return NoContent(), nil }))))
	if err != nil {
		t.Fatalf("compose: %v", err)
	}

	if reply := harness.call(t, http.MethodPost, "/echo", "a body over the limit"); reply.status != http.StatusRequestEntityTooLarge {
		t.Fatalf("oversized body = %d, want 413", reply.status)
	}
	harness.server.running().stopping.Store(true)
	reply := harness.call(t, http.MethodPost, "/echo", "")
	reply.expect(t, http.StatusServiceUnavailable, `{"statusCode":503,"message":"Server is shutting down"}`)
	if !regexp.MustCompile(`^\d+\.\d{3}$`).MatchString(reply.header.Get("X-Response-Time")) {
		t.Fatalf("X-Response-Time of the refusal = %q, want milliseconds", reply.header.Get("X-Response-Time"))
	}
	infos := harness.logger.at("INFO")
	if len(infos) != 2 || !strings.HasPrefix(infos[0], "HTTP POST  413 ") || !strings.HasPrefix(infos[1], "HTTP POST  503 ") {
		t.Fatalf("info logs = %q, want the 413 and the 503", infos)
	}
}
