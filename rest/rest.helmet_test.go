package rest

import (
	"context"
	"net/http"
	"testing"
	"time"
)

func TestHelmetSetsDefaultAndConfiguredHeaders(t *testing.T) {
	ping := func(context.Context, IRequest) (IResponse, error) { return OK("pong"), nil }
	defaults := mustCompose(t, Options().WithHandlers(Helmet(nil)).WithControllers(static("Ping", MethodGet, NewResource("/ping"), ping)))
	for header, want := range map[string]string{
		"X-Content-Type-Options":       "nosniff",
		"X-Frame-Options":              "SAMEORIGIN",
		"Referrer-Policy":              "no-referrer",
		"Cross-Origin-Resource-Policy": "same-origin",
		"Content-Security-Policy":      "",
	} {
		if got := defaults.call(t, http.MethodGet, "/ping", "").header.Get(header); got != want {
			t.Fatalf("default %s = %q, want %q", header, got, want)
		}
	}

	config := NewHelmetConfig().
		WithXFrameOptions("DENY").
		WithContentSecurityPolicy("default-src 'self'", false).
		WithPermissionsPolicy("camera=()").
		WithCrossOriginResourcePolicy("cross-origin").
		WithStrictTransportSecurity(time.Hour, false, true)
	handler := Helmet(config)
	config.WithXFrameOptions("SAMEORIGIN")
	configured := mustCompose(t, Options().WithHandlers(handler).WithControllers(static("Ping", MethodGet, NewResource("/ping"), ping)))
	reply := configured.call(t, http.MethodGet, "/ping", "")
	for header, want := range map[string]string{
		"X-Frame-Options":              "DENY",
		"Content-Security-Policy":      "default-src 'self'",
		"Permissions-Policy":           "camera=()",
		"Cross-Origin-Resource-Policy": "cross-origin",
		"X-Content-Type-Options":       "nosniff",
	} {
		if got := reply.header.Get(header); got != want {
			t.Fatalf("configured %s = %q, want %q", header, got, want)
		}
	}
	if settings := config.fiber(); settings.HSTSMaxAge != 3600 || !settings.HSTSPreloadEnabled {
		t.Fatalf("HSTS settings = %d preload %v, want 3600 with preload", settings.HSTSMaxAge, settings.HSTSPreloadEnabled)
	}
}

func TestHelmetConfigBuildersReturnTheConfig(t *testing.T) {
	config := NewHelmetConfig()
	chained := config.WithXSSProtection("1").WithContentTypeNosniff("nosniff").WithXFrameOptions("DENY").
		WithContentSecurityPolicy("default-src 'none'", true).WithReferrerPolicy("same-origin").WithPermissionsPolicy("").
		WithCrossOriginEmbedderPolicy("credentialless").WithCrossOriginOpenerPolicy("unsafe-none").
		WithCrossOriginResourcePolicy("same-site").WithOriginAgentCluster("?0").WithDNSPrefetchControl("on").
		WithDownloadOptions("noopen").WithPermittedCrossDomainPolicies("master-only").
		WithStrictTransportSecurity(0, true, false)
	if chained != config {
		t.Fatal("the With methods returned another config")
	}
	settings := config.fiber()
	if settings.XSSProtection != "1" || !settings.CSPReportOnly || settings.CrossOriginEmbedderPolicy != "credentialless" ||
		settings.XPermittedCrossDomain != "master-only" || settings.HSTSMaxAge != 0 || !settings.HSTSExcludeSubdomains {
		t.Fatalf("settings = %+v, want the values given", settings)
	}
}
