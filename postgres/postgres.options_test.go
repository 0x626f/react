package postgres

import (
	"errors"
	"testing"

	"github.com/0x626f/gioc"
	"github.com/0x626f/pgxext"
	"github.com/0x626f/react"
	"github.com/0x626f/react/application"
)

func TestOptionsAppendRepositoriesInOrder(t *testing.T) {
	type repository struct{}
	build := func(*pgxext.DataSource) *repository { return &repository{} }
	options := Options()
	if len(options.repositories) != 0 {
		t.Fatalf("default repositories = %d, want none", len(options.repositories))
	}
	if options.WithRepositories(Repository("first", build)) != options {
		t.Fatal("WithRepositories did not return the same options")
	}
	options.WithRepositories(Repository("second", build), Repository("third", build))
	var tokens []gioc.Token
	for _, declared := range options.repositories {
		tokens = append(tokens, declared.token)
	}
	if len(tokens) != 3 || tokens[0] != "first" || tokens[1] != "second" || tokens[2] != "third" {
		t.Fatalf("repository tokens = %v, want [first second third]", tokens)
	}
}

func TestRegisterFailsCompositionForInvalidRepositories(t *testing.T) {
	type repository struct{}
	build := func(*pgxext.DataSource) *repository { return &repository{} }
	for name, options := range map[string]*RegisterOptions{
		"empty token":      Options().WithRepositories(Repository("", build)),
		"nil constructor":  Options().WithRepositories(Repository[repository]("nil-constructor", nil)),
		"nil factory":      Options().WithRepositories(WithRepository[*repository]("nil-factory", nil)),
		"duplicate token":  Options().WithRepositories(Repository("twice", build), Repository("twice", build)),
		"zero constructor": Options().WithRepositories(RepositoryConstructor{}),
	} {
		t.Run(name, func(t *testing.T) {
			values := gioc.NewModule("PostgresTestConfig").Global().Provide(
				ProvideConfig(nil),
				gioc.ValueProvider[react.ILogger](react.LoggerToken, &recordingLogger{}, true),
				application.ProvideConfig(application.Config().WithName("test")),
			)
			container := gioc.NewContainer()
			err := container.AddModules(values, application.Register(nil), Register(options))
			if err == nil {
				err = container.Run()
			}
			if !errors.Is(err, ErrInvalid) {
				t.Fatalf("composition error = %v, want ErrInvalid", err)
			}
		})
	}
}

func TestRegisterDoesNotAliasItsOptions(t *testing.T) {
	type repository struct{}
	options := Options().WithRepositories(Repository("kept", func(*pgxext.DataSource) *repository { return &repository{} }))
	module := Register(options)
	options.WithRepositories(Repository("", func(*pgxext.DataSource) *repository { return nil }))
	values := gioc.NewModule("PostgresTestConfig").Global().Provide(
		ProvideConfig(nil),
		gioc.ValueProvider[react.ILogger](react.LoggerToken, &recordingLogger{}, true),
		application.ProvideConfig(application.Config().WithName("test")),
	)
	container := gioc.NewContainer()
	if err := container.AddModules(values, application.Register(nil), module); err != nil {
		t.Fatal(err)
	}
	if err := container.Run(); err != nil {
		t.Fatalf("the module followed the options changed after Register: %v", err)
	}
}
