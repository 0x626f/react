package rest

import (
	"context"
	"net/http"
	"testing"
	"time"
)

func TestCORSAnswersPreflightsAndGrantsConfiguredOrigins(t *testing.T) {
	config := NewCORSConfig().
		WithAllowOrigins("https://shop.example").
		WithAllowOriginsFunc(func(origin string) bool { return origin == "https://partner.example" }).
		WithAllowMethods(http.MethodGet, http.MethodPost).
		WithAllowHeaders("Authorization").
		WithExposeHeaders("X-Request-Id").
		WithMaxAge(90 * time.Second).
		WithAllowCredentials(true)
	handler := CORS(config)
	config.WithAllowOrigins("https://later.example")
	harness := mustCompose(t, Options().
		WithHandlers(RequestId(nil), handler).
		WithControllers(static("Ping", MethodGet, NewResource("/ping"), func(context.Context, IRequest) (IResponse, error) { return OK("pong"), nil })))

	preflight := harness.call(t, http.MethodOptions, "/ping", "",
		"Origin", "https://shop.example", "Access-Control-Request-Method", http.MethodPost)
	for header, want := range map[string]string{
		"Access-Control-Allow-Origin":      "https://shop.example",
		"Access-Control-Allow-Methods":     "GET, POST",
		"Access-Control-Allow-Headers":     "Authorization",
		"Access-Control-Allow-Credentials": "true",
		"Access-Control-Max-Age":           "90",
	} {
		if got := preflight.header.Get(header); got != want {
			t.Fatalf("preflight %s = %q, want %q (status %d)", header, got, want, preflight.status)
		}
	}
	if preflight.status != http.StatusNoContent || preflight.header.Get("X-Request-Id") == "" {
		t.Fatalf("preflight = %d with request ID %q, want 204 with one", preflight.status, preflight.header.Get("X-Request-Id"))
	}

	partner := harness.call(t, http.MethodGet, "/ping", "", "Origin", "https://partner.example")
	if partner.header.Get("Access-Control-Allow-Origin") != "https://partner.example" || partner.header.Get("Access-Control-Expose-Headers") != "X-Request-Id" {
		t.Fatalf("partner headers = %v, want the origin granted and X-Request-Id exposed", partner.header)
	}
	for _, origin := range []string{"https://other.example", "https://later.example"} {
		if reply := harness.call(t, http.MethodGet, "/ping", "", "Origin", origin); reply.header.Get("Access-Control-Allow-Origin") != "" {
			t.Fatalf("origin %s was granted, want refused", origin)
		}
	}
}

func TestCORSWithoutConfigAllowsEveryOrigin(t *testing.T) {
	harness := mustCompose(t, Options().
		WithHandlers(CORS(nil)).
		WithControllers(static("Ping", MethodGet, NewResource("/ping"), func(context.Context, IRequest) (IResponse, error) { return OK("pong"), nil })))

	if reply := harness.call(t, http.MethodGet, "/ping", "", "Origin", "https://any.example"); reply.header.Get("Access-Control-Allow-Origin") != "*" {
		t.Fatalf("Access-Control-Allow-Origin = %q, want *", reply.header.Get("Access-Control-Allow-Origin"))
	}
}

func TestCORSConfigBuildersReturnTheConfig(t *testing.T) {
	config := NewCORSConfig()
	origins := []string{"https://shop.example"}
	chained := config.WithAllowOrigins(origins...).WithAllowMethods(http.MethodGet).WithAllowHeaders("A").
		WithExposeHeaders("B").WithMaxAge(time.Second).WithAllowCredentials(true).WithAllowPrivateNetwork(true).
		WithAllowOriginsFunc(func(string) bool { return false })
	origins[0] = "https://changed.example"

	if chained != config {
		t.Fatal("the With methods returned another config")
	}
	settings := config.fiber()
	if settings.AllowOrigins[0] != "https://shop.example" || !settings.AllowCredentials || !settings.AllowPrivateNetwork || settings.MaxAge != 1 {
		t.Fatalf("settings = %+v, want the values given, copied", settings)
	}
	if NewCORSConfig().WithMaxAge(-time.Second).fiber().MaxAge != -1 || NewCORSConfig().WithMaxAge(time.Millisecond).fiber().MaxAge != 1 {
		t.Fatal("max age: want -1 for a negative duration and at least one second otherwise")
	}
}
