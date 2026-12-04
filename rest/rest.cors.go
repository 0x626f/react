package rest

import (
	"slices"
	"time"

	"github.com/gofiber/fiber/v3/middleware/cors"
)

// CORSConfig describes the Cross-Origin Resource Sharing handler CORS
// builds. Create it with NewCORSConfig and configure it with the With
// methods; each returns the config for chaining. CORS reads the config when it
// is called: changing it afterwards does not change the handler.
type CORSConfig struct {
	origins        []string
	originsFunc    func(origin string) bool
	methods        []string
	headers        []string
	exposed        []string
	maxAge         time.Duration
	credentials    bool
	privateNetwork bool
}

// NewCORSConfig returns an empty CORSConfig. Defaults: every origin is
// allowed; preflight answers allow GET, POST, HEAD, PUT, DELETE, PATCH and
// QUERY, and no extra request header; no response header is exposed;
// browsers cache preflight answers for their default (5 seconds); credentials
// and private-network access are not allowed.
func NewCORSConfig() *CORSConfig {
	return &CORSConfig{}
}

// WithAllowOrigins sets the origins allowed to read responses, replacing any
// set before: "https://shop.example", "https://*.shop.example" for every
// subdomain, or "*" for all. The default, with none, is all.
func (config *CORSConfig) WithAllowOrigins(origins ...string) *CORSConfig {
	config.origins = slices.Clone(origins)
	return config
}

// WithAllowOriginsFunc sets a function that allows the origins
// WithAllowOrigins does not list, replacing any set before. With it, an empty
// WithAllowOrigins allows no other origin. The default is none. With both
// set, fiber writes a warning through its own logger, not the application's,
// when CORS builds the handler; the two still apply together.
func (config *CORSConfig) WithAllowOriginsFunc(allow func(origin string) bool) *CORSConfig {
	config.originsFunc = allow
	return config
}

// WithAllowMethods sets the methods a preflight answer allows, replacing any
// set before. The default is GET, POST, HEAD, PUT, DELETE, PATCH and QUERY.
func (config *CORSConfig) WithAllowMethods(methods ...string) *CORSConfig {
	config.methods = slices.Clone(methods)
	return config
}

// WithAllowHeaders sets the request headers a preflight answer allows,
// replacing any set before. The default is none beyond the CORS-safelisted
// ones.
func (config *CORSConfig) WithAllowHeaders(headers ...string) *CORSConfig {
	config.headers = slices.Clone(headers)
	return config
}

// WithExposeHeaders sets the response headers scripts may read, replacing any
// set before, such as "X-Request-Id". The default is none.
func (config *CORSConfig) WithExposeHeaders(headers ...string) *CORSConfig {
	config.exposed = slices.Clone(headers)
	return config
}

// WithMaxAge sets how long browsers may cache a preflight answer, in whole
// seconds: zero (the default) leaves it to the browser, a negative duration
// disables caching.
func (config *CORSConfig) WithMaxAge(maxAge time.Duration) *CORSConfig {
	config.maxAge = maxAge
	return config
}

// WithAllowCredentials sets whether responses to credentialed requests
// (cookies, Authorization) may be read. The default is false; true requires
// explicit origins, or CORS fails composition.
func (config *CORSConfig) WithAllowCredentials(allowed bool) *CORSConfig {
	config.credentials = allowed
	return config
}

// WithAllowPrivateNetwork sets whether preflight answers allow requests from
// public sites to this private-network server. The default is false.
func (config *CORSConfig) WithAllowPrivateNetwork(allowed bool) *CORSConfig {
	config.privateNetwork = allowed
	return config
}

// fiber is the config as fiber's cors.Config; empty values keep fiber's
// defaults.
func (config *CORSConfig) fiber() cors.Config {
	maxAge := 0
	switch {
	case config.maxAge < 0:
		maxAge = -1
	case config.maxAge > 0:
		maxAge = max(1, int(config.maxAge/time.Second))
	}
	return cors.Config{
		AllowOrigins:        slices.Clone(config.origins),
		AllowOriginsFunc:    config.originsFunc,
		AllowMethods:        slices.Clone(config.methods),
		AllowHeaders:        slices.Clone(config.headers),
		ExposeHeaders:       slices.Clone(config.exposed),
		MaxAge:              maxAge,
		AllowCredentials:    config.credentials,
		AllowPrivateNetwork: config.privateNetwork,
	}
}

// CORS builds fiber's Cross-Origin Resource Sharing handler from config, for
// RegisterOptions.WithHandlers: it answers preflight requests itself and adds
// the CORS headers to the others. A nil config is NewCORSConfig(). An invalid
// config (a malformed origin, credentials with every origin allowed) fails
// composition with ErrRegistration.
func CORS(config *CORSConfig) *Handler {
	if config == nil {
		config = NewCORSConfig()
	}
	settings := config.fiber()
	return buildHandler("CORS", func() *Handler { return fixedHandler(cors.New(settings)) })
}
