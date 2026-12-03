package config

import "github.com/0x626f/gioc"

// RegisterOptions describe the module Register builds. Create them with Options
// and configure them with the With methods; each returns the options for
// chaining.
type RegisterOptions[T IConfig] struct {
	token       gioc.Token
	resources   []Resource
	fileOnly    bool
	projections []Projection[T]
}

// Options returns empty RegisterOptions. Defaults: the configuration is provided as
// react.ApplicationConfigToken, no sources are read, the process environment
// and dotenv files apply, and no projection is provided.
func Options[T IConfig]() *RegisterOptions[T] {
	return &RegisterOptions[T]{}
}

// WithToken names the loaded T. The default is react.ApplicationConfigToken.
func (options *RegisterOptions[T]) WithToken(token gioc.Token) *RegisterOptions[T] {
	options.token = token
	return options
}

// WithSources appends the dotenv and structured files to overlay, in order.
func (options *RegisterOptions[T]) WithSources(resources ...Resource) *RegisterOptions[T] {
	options.resources = append(options.resources, resources...)
	return options
}

// WithFileOnly ignores the process environment and listed dotenv files when
// true. The default is false.
func (options *RegisterOptions[T]) WithFileOnly(fileOnly bool) *RegisterOptions[T] {
	options.fileOnly = fileOnly
	return options
}

// WithProviders appends projections that derive other tokens from the loaded
// T.
func (options *RegisterOptions[T]) WithProviders(projections ...Projection[T]) *RegisterOptions[T] {
	options.projections = append(options.projections, projections...)
	return options
}
