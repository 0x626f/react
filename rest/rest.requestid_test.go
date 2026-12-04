package rest

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/0x626f/react/observability"
)

// whoami answers the request ID IRequest gives and checks it against the one
// the ctx holds under key.
func whoami(t *testing.T, key any) *Provider[IController] {
	return static("Whoami", MethodGet, NewResource("/whoami"), func(ctx context.Context, request IRequest) (IResponse, error) {
		if held, _ := ctx.Value(key).(string); held != request.RequestId() {
			t.Errorf("ctx holds request ID %q, IRequest gives %q", held, request.RequestId())
		}
		return OK(request.RequestId()), nil
	})
}

func TestRequestIdKeepsValidInboundIdsAndGeneratesOthers(t *testing.T) {
	harness := mustCompose(t, Options().WithHandlers(RequestId(nil)).WithControllers(whoami(t, observability.RequestIdCtxKey)))

	generated := harness.call(t, http.MethodGet, "/whoami", "")
	if generated.status != http.StatusOK || len(generated.body) != 26 || generated.header.Get("X-Request-Id") != generated.body {
		t.Fatalf("generated reply = %d %q with header %q, want a 26-character ID in both", generated.status, generated.body, generated.header.Get("X-Request-Id"))
	}
	if again := harness.call(t, http.MethodGet, "/whoami", ""); again.body == generated.body {
		t.Fatalf("two requests share the ID %q", again.body)
	}
	harness.call(t, http.MethodGet, "/whoami", "", "x-request-id", "edge-42:a.b_c").expect(t, http.StatusOK, "edge-42:a.b_c")
	for _, invalid := range []string{"has space", "semi;colon", strings.Repeat("x", DefaultMaxRequestIdLength+1)} {
		if reply := harness.call(t, http.MethodGet, "/whoami", "", "X-Request-Id", invalid); reply.body == invalid || len(reply.body) != 26 {
			t.Fatalf("inbound ID %q answered %q, want a generated one", invalid, reply.body)
		}
	}
	if reply := harness.call(t, http.MethodGet, "/missing", ""); reply.header.Get("X-Request-Id") == "" {
		t.Fatal("an unmatched request has no request ID")
	}
}

func TestRequestIdConfigSetsHeaderContextKeyLengthAndGenerator(t *testing.T) {
	type key string
	var issued atomic.Int64
	config := NewRequestIdConfig().
		WithHeader("X-Correlation").
		WithContextKey(key("correlation")).
		WithMaxLength(4).
		WithGenerator(func() string { return "gen-" + string(rune('0'+issued.Add(1))) })
	harness := mustCompose(t, Options().WithHandlers(RequestId(config)).WithControllers(whoami(t, key("correlation"))))

	reply := harness.call(t, http.MethodGet, "/whoami", "", "X-Correlation", "abcd")
	if reply.body != "abcd" || reply.header.Get("X-Correlation") != "abcd" || reply.header.Get("X-Request-Id") != "" {
		t.Fatalf("reply = %q with headers %v, want abcd in X-Correlation only", reply.body, reply.header)
	}
	harness.call(t, http.MethodGet, "/whoami", "", "X-Correlation", "abcde").expect(t, http.StatusOK, "gen-1")
}

func TestWithoutRequestIdRequestsHaveNoId(t *testing.T) {
	harness := mustCompose(t, Options().WithControllers(whoami(t, observability.RequestIdCtxKey)))

	reply := harness.call(t, http.MethodGet, "/whoami", "", "X-Request-Id", "edge-1")
	reply.expect(t, http.StatusOK, "")
	if reply.header.Get("X-Request-Id") != "" {
		t.Fatalf("X-Request-Id = %q, want none without the handler", reply.header.Get("X-Request-Id"))
	}
}

func TestFailuresAreLoggedWithTheRequestId(t *testing.T) {
	harness := mustCompose(t, Options().WithHandlers(RequestId(nil)).WithControllers(
		static("Broken", MethodGet, NewResource("/broken"), func(context.Context, IRequest) (IResponse, error) { return nil, errors.New("database down") }),
	))

	harness.call(t, http.MethodGet, "/broken", "", "X-Request-Id", "req-2").expect(t, http.StatusInternalServerError, `{"statusCode":500,"message":"Internal Server Error"}`)
	if logged := harness.logger.logged(); len(logged) != 1 || logged[0] != "REST request GET /broken failed (requestId=req-2): database down" {
		t.Fatalf("errors = %q, want the failure with its request ID", logged)
	}
}

func TestRequestIdRejectsInvalidConfigs(t *testing.T) {
	for name, config := range map[string]*RequestIdConfig{
		"header":       NewRequestIdConfig().WithHeader("X Request"),
		"length":       NewRequestIdConfig().WithMaxLength(-1),
		"incomparable": NewRequestIdConfig().WithContextKey([]string{"key"}),
	} {
		t.Run(name, func(t *testing.T) {
			if err := RequestId(config).valid(); !errors.Is(err, ErrRegistration) {
				t.Fatalf("RequestId(%s) = %v, want ErrRegistration", name, err)
			}
		})
	}
}

func TestInvalidGeneratedRequestIdsAreReplaced(t *testing.T) {
	for name, generated := range map[string]string{"empty": "", "invalid characters": "a b", "line break": "a\r\nSet-Cookie: x=1"} {
		t.Run(name, func(t *testing.T) {
			harness := mustCompose(t, Options().
				WithHandlers(RequestId(NewRequestIdConfig().WithGenerator(func() string { return generated }))).
				WithControllers(static("Id", MethodGet, NewResource("/id"), func(_ context.Context, request IRequest) (IResponse, error) {
					return OK(request.RequestId()), nil
				})))

			reply := harness.call(t, http.MethodGet, "/id", "")
			if len(reply.body) != 26 || reply.header.Get("X-Request-Id") != reply.body {
				t.Fatalf("reply %q with header %q, want a 26-character crypto/rand ID in both", reply.body, reply.header.Get("X-Request-Id"))
			}
		})
	}
}
