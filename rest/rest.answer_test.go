package rest

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"testing"

	"github.com/0x626f/gioc"
)

// shape is the answer of the tests' DefaultAnswer: a body of its own for each
// error, so that the tests can tell it from the built-in one.
func shape(_ context.Context, request IRequest, err error) IResponse {
	status, problem := http.StatusInternalServerError, err.Error()
	if exception, ok := errors.AsType[*Exception](err); ok {
		status, problem = exception.Status(), exception.Message()
	}
	return Respond(status, map[string]any{"error": map[string]any{"route": request.Route(), "problem": problem}})
}

func TestDefaultAnswerRendersTheErrorsNoRouteAndNoFilterAnswer(t *testing.T) {
	harness := mustCompose(t, Options().WithDefaultAnswer(shape).WithControllers(
		static("Ping", MethodGet, NewResource("/ping"), func(context.Context, IRequest) (IResponse, error) {
			return nil, NotFound("no such ping")
		}),
		static("Boom", MethodGet, NewResource("/boom"), func(context.Context, IRequest) (IResponse, error) {
			return nil, errors.New("the database is down")
		}),
		static("Panic", MethodGet, NewResource("/panic"), func(context.Context, IRequest) (IResponse, error) {
			panic("handler panicked")
		}),
	))
	for _, item := range []struct {
		method, path string
		status       int
		contains     string
	}{
		{http.MethodGet, "/missing", http.StatusNotFound, `"problem":"Not Found"`},
		{http.MethodPost, "/ping", http.StatusMethodNotAllowed, `"problem":"Method Not Allowed"`},
		{http.MethodGet, "/ping", http.StatusNotFound, `"problem":"no such ping"`},
		{http.MethodGet, "/boom", http.StatusInternalServerError, `"problem":"the database is down"`},
		{http.MethodGet, "/panic", http.StatusInternalServerError, `"problem":"`},
	} {
		got := harness.call(t, item.method, item.path, "")
		if got.status != item.status || !strings.Contains(got.body, item.contains) {
			t.Errorf("%s %s = %d %q, want %d containing %q", item.method, item.path, got.status, got.body, item.status, item.contains)
		}
	}
	// The server still logs what is a failure, before the answer renders it.
	logged := strings.Join(harness.logger.logged(), "\n")
	if !strings.Contains(logged, "the database is down") || !strings.Contains(logged, "handler panicked") {
		t.Fatalf("logged %q, want the failed request and the panic", logged)
	}
}

func TestDefaultAnswerRendersABodyOverTheLimit(t *testing.T) {
	config := localConfig()
	config.BodyLimit = 16
	harness, err := compose(t, config, Register(Options().WithDefaultAnswer(shape).WithControllers(
		static("Echo", MethodPost, NewResource("/echo"), func(context.Context, IRequest) (IResponse, error) { return OK("ok"), nil }))))
	if err != nil {
		t.Fatal(err)
	}
	got := harness.call(t, http.MethodPost, "/echo", strings.Repeat("x", 64))
	if got.status != http.StatusRequestEntityTooLarge || !strings.Contains(got.body, `"error"`) {
		t.Fatalf("oversized body = %d %q, want 413 in the answer's shape", got.status, got.body)
	}
}

func TestFilterAnswersBeforeTheDefaultAnswer(t *testing.T) {
	filter := FilterFunc(func(_ context.Context, _ IRequest, err error) IResponse {
		if strings.Contains(err.Error(), "filtered") {
			return Respond(http.StatusTeapot, "from the filter")
		}
		return nil
	})
	harness := mustCompose(t, Options().WithDefaultAnswer(shape).WithControllers(
		Controller("Filtered", nil, func(gioc.Injections) (IController, error) {
			return &controller{resources: []*Resource{
				NewResource("/filtered").WithFilters(filter).WithEndpoint(Get(func(context.Context, IRequest) (IResponse, error) { return nil, errors.New("filtered") })),
				NewResource("/other").WithFilters(filter).WithEndpoint(Get(func(context.Context, IRequest) (IResponse, error) { return nil, errors.New("other") })),
			}}, nil
		})))
	harness.call(t, http.MethodGet, "/filtered", "").expect(t, http.StatusTeapot, "from the filter")
	if got := harness.call(t, http.MethodGet, "/other", ""); got.status != http.StatusInternalServerError || !strings.Contains(got.body, `"problem":"other"`) {
		t.Fatalf("a filter that passes = %d %q, want the default answer", got.status, got.body)
	}
}

func TestDefaultAnswerThatReturnsNilOrPanicsKeepsTheBuiltInAnswer(t *testing.T) {
	for name, answer := range map[string]DefaultAnswer{
		"nil":   func(context.Context, IRequest, error) IResponse { return nil },
		"panic": func(context.Context, IRequest, error) IResponse { panic("answer panicked") },
	} {
		t.Run(name, func(t *testing.T) {
			harness := mustCompose(t, Options().WithDefaultAnswer(answer).WithControllers(
				static("Ping", MethodGet, NewResource("/ping"), func(context.Context, IRequest) (IResponse, error) { return nil, NotFound("gone") })))
			harness.call(t, http.MethodGet, "/ping", "").expect(t, http.StatusNotFound, `{"statusCode":404,"message":"gone"}`)
			harness.call(t, http.MethodGet, "/missing", "").expect(t, http.StatusNotFound, `{"statusCode":404,"message":"Not Found"}`)
		})
	}
}
