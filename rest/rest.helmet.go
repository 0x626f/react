package rest

import (
	"time"

	"github.com/gofiber/fiber/v3/middleware/helmet"
)

// HelmetConfig describes the security headers handler Helmet builds. Create
// it with NewHelmetConfig and configure it with the With methods; each
// returns the config for chaining and replaces the value set before. An empty
// header value keeps its default. Helmet reads the config when it is called:
// changing it afterwards does not change the handler.
type HelmetConfig struct {
	config helmet.Config
	hsts   time.Duration
}

// NewHelmetConfig returns an empty HelmetConfig. Defaults:
// X-XSS-Protection "0", X-Content-Type-Options "nosniff", X-Frame-Options
// "SAMEORIGIN", Referrer-Policy "no-referrer", Cross-Origin-Embedder-Policy
// "require-corp", Cross-Origin-Opener-Policy and Cross-Origin-Resource-Policy
// "same-origin", Origin-Agent-Cluster "?1", X-DNS-Prefetch-Control "off",
// X-Download-Options "noopen", X-Permitted-Cross-Domain-Policies "none"; no
// Content-Security-Policy, Permissions-Policy or Strict-Transport-Security.
func NewHelmetConfig() *HelmetConfig {
	return &HelmetConfig{}
}

// WithXSSProtection sets X-XSS-Protection; the default is "0".
func (config *HelmetConfig) WithXSSProtection(value string) *HelmetConfig {
	config.config.XSSProtection = value
	return config
}

// WithContentTypeNosniff sets X-Content-Type-Options; the default is
// "nosniff".
func (config *HelmetConfig) WithContentTypeNosniff(value string) *HelmetConfig {
	config.config.ContentTypeNosniff = value
	return config
}

// WithXFrameOptions sets X-Frame-Options: "SAMEORIGIN" (the default) or
// "DENY".
func (config *HelmetConfig) WithXFrameOptions(value string) *HelmetConfig {
	config.config.XFrameOptions = value
	return config
}

// WithContentSecurityPolicy sets Content-Security-Policy, or with reportOnly
// Content-Security-Policy-Report-Only. The default is none.
func (config *HelmetConfig) WithContentSecurityPolicy(policy string, reportOnly bool) *HelmetConfig {
	config.config.ContentSecurityPolicy, config.config.CSPReportOnly = policy, reportOnly
	return config
}

// WithReferrerPolicy sets Referrer-Policy; the default is "no-referrer".
func (config *HelmetConfig) WithReferrerPolicy(value string) *HelmetConfig {
	config.config.ReferrerPolicy = value
	return config
}

// WithPermissionsPolicy sets Permissions-Policy; the default is none.
func (config *HelmetConfig) WithPermissionsPolicy(value string) *HelmetConfig {
	config.config.PermissionPolicy = value
	return config
}

// WithCrossOriginEmbedderPolicy sets Cross-Origin-Embedder-Policy; the
// default is "require-corp".
func (config *HelmetConfig) WithCrossOriginEmbedderPolicy(value string) *HelmetConfig {
	config.config.CrossOriginEmbedderPolicy = value
	return config
}

// WithCrossOriginOpenerPolicy sets Cross-Origin-Opener-Policy; the default is
// "same-origin".
func (config *HelmetConfig) WithCrossOriginOpenerPolicy(value string) *HelmetConfig {
	config.config.CrossOriginOpenerPolicy = value
	return config
}

// WithCrossOriginResourcePolicy sets Cross-Origin-Resource-Policy; the
// default is "same-origin". An API read by other sites sets "cross-origin".
func (config *HelmetConfig) WithCrossOriginResourcePolicy(value string) *HelmetConfig {
	config.config.CrossOriginResourcePolicy = value
	return config
}

// WithOriginAgentCluster sets Origin-Agent-Cluster; the default is "?1".
func (config *HelmetConfig) WithOriginAgentCluster(value string) *HelmetConfig {
	config.config.OriginAgentCluster = value
	return config
}

// WithDNSPrefetchControl sets X-DNS-Prefetch-Control; the default is "off".
func (config *HelmetConfig) WithDNSPrefetchControl(value string) *HelmetConfig {
	config.config.XDNSPrefetchControl = value
	return config
}

// WithDownloadOptions sets X-Download-Options; the default is "noopen".
func (config *HelmetConfig) WithDownloadOptions(value string) *HelmetConfig {
	config.config.XDownloadOptions = value
	return config
}

// WithPermittedCrossDomainPolicies sets X-Permitted-Cross-Domain-Policies;
// the default is "none".
func (config *HelmetConfig) WithPermittedCrossDomainPolicies(value string) *HelmetConfig {
	config.config.XPermittedCrossDomain = value
	return config
}

// WithStrictTransportSecurity sets Strict-Transport-Security on TLS
// responses: max-age in whole seconds, includeSubDomains unless
// excludeSubdomains, and preload. Zero maxAge (the default) sends none; a
// negative one, or preload with excludeSubdomains, fails composition.
func (config *HelmetConfig) WithStrictTransportSecurity(maxAge time.Duration, excludeSubdomains, preload bool) *HelmetConfig {
	config.hsts = maxAge
	config.config.HSTSExcludeSubdomains, config.config.HSTSPreloadEnabled = excludeSubdomains, preload
	return config
}

// fiber is the config as fiber's helmet.Config.
func (config *HelmetConfig) fiber() helmet.Config {
	settings := config.config
	switch {
	case config.hsts < 0:
		settings.HSTSMaxAge = -1
	case config.hsts > 0:
		settings.HSTSMaxAge = max(1, int(config.hsts/time.Second))
	}
	return settings
}

// Helmet builds fiber's Helmet handler from config, for
// RegisterOptions.WithHandlers: it sets the security headers on every
// response. A nil config is NewHelmetConfig(). An invalid config fails
// composition with ErrRegistration.
func Helmet(config *HelmetConfig) *Handler {
	if config == nil {
		config = NewHelmetConfig()
	}
	settings := config.fiber()
	return buildHandler("Helmet", func() *Handler { return fixedHandler(helmet.New(settings)) })
}
