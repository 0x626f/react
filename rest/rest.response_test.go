package rest

import (
	"context"
	"net/http"
	"slices"
	"strings"
	"testing"

	"github.com/0x626f/fiberext"
)

func TestResponsesAreWrittenByBodyType(t *testing.T) {
	answers := map[string]IResponse{
		"/json":      OK(map[string]int{"count": 2}),
		"/text":      Accepted("queued"),
		"/bytes":     OK([]byte("raw")).WithHeader("Content-Type", "application/octet-stream"),
		"/html":      OK("<p>hi</p>").WithHeader("Content-Type", "text/html"),
		"/empty":     NoContent(),
		"/zero":      &Response{header: http.Header{}},
		"/headers":   Created(nil).WithHeader("Location", "/users/7").WithHeader("Vary", "A").WithHeader("Vary", "B"),
		"/exception": Conflict("taken").WithDetails([]string{"email"}).Response(),
	}
	options := Options()
	for path, answer := range answers {
		options.WithControllers(static("Answer"+path, MethodGet, NewResource(path), func(context.Context, IRequest) (IResponse, error) { return answer, nil }))
	}
	harness := mustCompose(t, options)

	cases := []struct {
		path        string
		status      int
		body        string
		contentType string
	}{
		{"/json", http.StatusOK, `{"count":2}`, "application/json; charset=utf-8"},
		{"/text", http.StatusAccepted, "queued", "text/plain; charset=utf-8"},
		{"/bytes", http.StatusOK, "raw", "application/octet-stream"},
		{"/html", http.StatusOK, "<p>hi</p>", "text/html"},
		{"/empty", http.StatusNoContent, "", ""},
		{"/zero", http.StatusOK, "", ""},
		{"/exception", http.StatusConflict, `{"statusCode":409,"message":"taken","details":["email"]}`, "application/json; charset=utf-8"},
	}
	for _, test := range cases {
		t.Run(test.path, func(t *testing.T) {
			reply := harness.call(t, http.MethodGet, test.path, "")
			reply.expect(t, test.status, test.body)
			if test.contentType != "" && reply.header.Get("Content-Type") != test.contentType {
				t.Fatalf("Content-Type = %q, want %q", reply.header.Get("Content-Type"), test.contentType)
			}
		})
	}

	reply := harness.call(t, http.MethodGet, "/headers", "")
	reply.expect(t, http.StatusCreated, "")
	if location, vary := reply.header.Get("Location"), reply.header.Get("Vary"); location != "/users/7" || vary != "A, B" {
		t.Fatalf("Location = %q, Vary = %q, want /users/7 and A, B", location, vary)
	}
}

func TestExceptionDefaultsToTheStatusTextAndKeepsItsCause(t *testing.T) {
	cause := context.DeadlineExceeded
	exception := NewException(http.StatusGatewayTimeout, "").WithCause(cause)
	if exception.Message() != "Gateway Timeout" || exception.Status() != http.StatusGatewayTimeout {
		t.Fatalf("exception = %d %q, want 504 Gateway Timeout", exception.Status(), exception.Message())
	}
	if exception.Unwrap() != cause {
		t.Fatalf("cause = %v, want %v", exception.Unwrap(), cause)
	}
	if body := exception.Response().Body().(exceptionBody); body.StatusCode != http.StatusGatewayTimeout || body.Details != nil {
		t.Fatalf("body = %+v, want status 504 without details", body)
	}
}

func TestExceptionsOutsideTheHTTPStatusRangeAre500(t *testing.T) {
	for _, status := range []int{0, 99, 600, -1} {
		exception := NewException(status, "")
		if exception.Status() != http.StatusInternalServerError || exception.Message() != "Internal Server Error" {
			t.Fatalf("NewException(%d) = %d %q, want 500 Internal Server Error", status, exception.Status(), exception.Message())
		}
	}
	for _, status := range []int{100, 599} {
		if exception := NewException(status, "kept"); exception.Status() != status {
			t.Fatalf("NewException(%d).Status() = %d, want %d", status, exception.Status(), status)
		}
	}
}

// panicking panics when encoded.
type panicking struct{}

func (panicking) MarshalJSON() ([]byte, error) { panic("encoder bug") }

func TestJSONResponsesKeepTheirContentType(t *testing.T) {
	harness := mustCompose(t, Options().WithControllers(
		static("Problem", MethodGet, NewResource("/problem"), func(context.Context, IRequest) (IResponse, error) {
			return Respond(http.StatusUnprocessableEntity, map[string]string{"title": "invalid"}).WithHeader("Content-Type", "application/problem+json"), nil
		}),
	))

	reply := harness.call(t, http.MethodGet, "/problem", "")
	reply.expect(t, http.StatusUnprocessableEntity, `{"title":"invalid"}`)
	if got := reply.header.Get("Content-Type"); got != "application/problem+json" {
		t.Fatalf("Content-Type = %q, want application/problem+json", got)
	}
}

func TestBodiesThatFailToEncodeAnswer500WithoutTheResponseHeaders(t *testing.T) {
	harness := mustCompose(t, Options().WithControllers(
		static("Create", MethodPost, NewResource("/users"), func(context.Context, IRequest) (IResponse, error) {
			return Created(map[string]any{"events": make(chan int)}).WithHeader("Location", "/users/7"), nil
		}),
	))

	reply := harness.call(t, http.MethodPost, "/users", "")
	reply.expect(t, http.StatusInternalServerError, `{"statusCode":500,"message":"Internal Server Error"}`)
	if reply.header.Get("Location") != "" {
		t.Fatalf("Location = %q, want none on the error answer", reply.header.Get("Location"))
	}
	if logged := harness.logger.logged(); len(logged) != 1 || !strings.HasPrefix(logged[0], "REST request POST /users failed") {
		t.Fatalf("errors = %q, want the failure with its route", logged)
	}
}

func TestPanicsOutsideThePipelineStagesAnswer500(t *testing.T) {
	harness := mustCompose(t, Options().
		WithHandlers(RequestId(nil), NewHandler(func(native fiberext.Context) error {
			if native.Path() == "/boom" {
				native.Set("X-Partial", "yes")
				panic("handler bug")
			}
			return native.Next()
		})).
		WithControllers(static("Encode", MethodGet, NewResource("/encode"), func(context.Context, IRequest) (IResponse, error) {
			return OK(panicking{}), nil
		})))

	for _, path := range []string{"/encode", "/boom"} {
		reply := harness.call(t, http.MethodGet, path, "", "X-Request-Id", "req-1")
		reply.expect(t, http.StatusInternalServerError, `{"statusCode":500,"message":"Internal Server Error"}`)
		if reply.header.Get("X-Request-Id") != "req-1" || reply.header.Get("X-Partial") != "" {
			t.Fatalf("%s headers = %v, want the request ID and nothing the panicking code set", path, reply.header)
		}
	}
	if logged := harness.logger.logged(); len(logged) != 2 || !strings.Contains(logged[0], "encoder bug") || !strings.Contains(logged[1], "handler bug") {
		t.Fatalf("errors = %q, want both panics logged", logged)
	}
}

func TestRepeatedHeadersAreWrittenAsSeparateLines(t *testing.T) {
	harness := mustCompose(t, Options().WithControllers(static("Cookies", MethodGet, NewResource("/cookies"), func(context.Context, IRequest) (IResponse, error) {
		return OK("set").
			WithHeader("Set-Cookie", "session=1; Path=/").
			WithHeader("Set-Cookie", "theme=dark; Path=/").
			WithHeader("X-Trace", "one").
			WithHeader("X-Trace", "two"), nil
	})))

	reply := harness.call(t, http.MethodGet, "/cookies", "")
	reply.expect(t, http.StatusOK, "set")
	if cookies := reply.header.Values("Set-Cookie"); !slices.Equal(cookies, []string{"session=1; Path=/", "theme=dark; Path=/"}) {
		t.Fatalf("Set-Cookie = %q, want both cookies on lines of their own", cookies)
	}
	if traces := reply.header.Values("X-Trace"); !slices.Equal(traces, []string{"one", "two"}) {
		t.Fatalf("X-Trace = %q, want [one two]", traces)
	}
}

func TestResponsesAddToTheVaryOfTheHandlers(t *testing.T) {
	harness := mustCompose(t, Options().
		WithHandlers(CORS(NewCORSConfig().WithAllowOrigins("https://shop.example"))).
		WithControllers(static("Ping", MethodGet, NewResource("/ping"), func(context.Context, IRequest) (IResponse, error) {
			return OK("pong").WithHeader("Vary", "Accept-Encoding, Origin"), nil
		})))

	reply := harness.call(t, http.MethodGet, "/ping", "", "Origin", "https://shop.example")
	if vary := strings.Join(reply.header.Values("Vary"), ", "); vary != "Origin, Accept-Encoding" {
		t.Fatalf("Vary = %q, want CORS's Origin kept and Accept-Encoding added once", vary)
	}
}

func TestPanicsInThePipelineKeepOnlyTheHandlersHeaders(t *testing.T) {
	harness := mustCompose(t, Options().
		WithHandlers(RequestId(nil), Helmet(nil), CORS(NewCORSConfig().WithAllowOrigins("https://shop.example"))).
		WithControllers(static("Export", MethodGet, NewResource("/export"), func(_ context.Context, request IRequest) (IResponse, error) {
			request.Native().Set("Content-Disposition", "attachment")
			panic("controller bug")
		})))

	reply := harness.call(t, http.MethodGet, "/export", "", "Origin", "https://shop.example", "X-Request-Id", "req-1")
	reply.expect(t, http.StatusInternalServerError, `{"statusCode":500,"message":"Internal Server Error"}`)
	for header, want := range map[string]string{
		"X-Request-Id":                "req-1",
		"X-Content-Type-Options":      "nosniff",
		"Access-Control-Allow-Origin": "https://shop.example",
		"Content-Disposition":         "",
	} {
		if got := reply.header.Get(header); got != want {
			t.Fatalf("%s = %q, want %q", header, got, want)
		}
	}
}

func TestZeroResponsesTakeHeaders(t *testing.T) {
	response := (&Response{}).WithHeader("X-Trace", "one")
	response.Header().Add("X-Trace", "two")
	if traces := response.Header().Values("X-Trace"); !slices.Equal(traces, []string{"one", "two"}) {
		t.Fatalf("X-Trace = %q, want [one two]", traces)
	}
}
