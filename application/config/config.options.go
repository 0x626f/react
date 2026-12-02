package config

import "github.com/0x626f/gioc"

// Options describe the module Register builds. Create them with NewOptions
// and configure them with the With methods; each returns the options for
// chaining.
type Options[T IConfig] struct {
	token       gioc.Token
	resources   []Resource
	fileOnly    bool
	projections []Projection[T]
}

// NewOptions returns empty Options. Defaults: the configuration is provided as
// react.ApplicationConfigToken, no sources are read, the process environment
// and dotenv files apply, and no projection is provided.
func NewOptions[T IConfig]() *Options[T] {
	return &Options[T]{}
}

// WithToken names the loaded T. The default is react.ApplicationConfigToken.
func (options *Options[T]) WithToken(token gioc.Token) *Options[T] {
	options.token = token
	return options
}

// WithSources appends the dotenv and structured files to overlay, in order.
func (options *Options[T]) WithSources(resources ...Resource) *Options[T] {
	options.resources = append(options.resources, resources...)
	return options
}

// WithFileOnly ignores the process environment and listed dotenv files when
// true. The default is false.
func (options *Options[T]) WithFileOnly(fileOnly bool) *Options[T] {
	options.fileOnly = fileOnly
	return options
}

// WithProviders appends projections that derive other tokens from the loaded
// T.
func (options *Options[T]) WithProviders(projections ...Projection[T]) *Options[T] {
	options.projections = append(options.projections, projections...)
	return options
}
