package rest

import (
	"context"
	"errors"
	"net/http"
	"testing"

	"github.com/0x626f/fiberext"
)

func TestNewHandlerRunsFiberHandlersBeforeRouting(t *testing.T) {
	tag := NewHandler(func(native fiberext.Context) error {
		native.Set("X-Edge", "yes")
		return native.Next()
	})
	harness := mustCompose(t, Options().WithHandlers(tag).WithControllers(
		static("Ping", MethodGet, NewResource("/ping"), func(context.Context, IRequest) (IResponse, error) { return OK("pong"), nil }),
	))

	for _, path := range []string{"/ping", "/missing"} {
		if got := harness.call(t, http.MethodGet, path, "").header.Get("X-Edge"); got != "yes" {
			t.Fatalf("X-Edge of %s = %q, want yes", path, got)
		}
	}
}

func TestHandlerErrorsNameWhatFailed(t *testing.T) {
	if err := (*Handler)(nil).valid(); !errors.Is(err, ErrRegistration) {
		t.Fatalf("nil handler = %v, want ErrRegistration", err)
	}
	err := CORS(NewCORSConfig().WithAllowCredentials(true)).valid()
	if !errors.Is(err, ErrRegistration) {
		t.Fatalf("CORS with credentials and every origin = %v, want ErrRegistration", err)
	}
}
