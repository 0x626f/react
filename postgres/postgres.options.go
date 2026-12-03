package postgres

import "slices"

// RegisterOptions describe the module Register builds. Create them with Options
// and configure them with the With methods; each returns the options for
// chaining. Register reads the options when it is called: changing them
// afterwards does not change the module.
type RegisterOptions struct {
	repositories []RepositoryConstructor
}

// Options returns empty RegisterOptions. Defaults: no repository is
// registered, so Register provides only the data source and its pool.
func Options() *RegisterOptions {
	return &RegisterOptions{}
}

// WithRepositories appends repositories (see Repository and WithRepository),
// registered in the order given.
func (options *RegisterOptions) WithRepositories(repositories ...RepositoryConstructor) *RegisterOptions {
	options.repositories = slices.Concat(options.repositories, repositories)
	return options
}
