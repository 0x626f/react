package application

import (
	"path/filepath"
	"reflect"
	goruntime "runtime"

	"github.com/0x626f/gioc"
	"github.com/0x626f/react"
	"github.com/0x626f/react/application/config"
)

// ConfigOptions configure Register.
type ConfigOptions[T any] struct {
	// Token is where the loaded *T is provided; react.ApplicationConfigToken
	// when empty.
	Token gioc.Token
	// Entries are the .env, .json, .yaml, .yml and .toml files to load, in
	// order (see package config).
	Entries []config.ConfigEntry
	// Providers derive further configurations from the loaded one.
	Providers []ConfigProvider[T]
}

// ConfigProvider derives the value provided as Token from the loaded
// configuration, for example a module's own config.
type ConfigProvider[T any] struct {
	Token    gioc.Token
	Provider func(*T) (any, error)
}

// Register provides the application's configuration as the global module
// Config[<T>]: a *T loaded once from the environment and the entries, and the
// configurations its providers derive. A *T that implements Validate() error
// is validated; a load or validation failure fails the container. Relative
// entries are resolved against the directory of the file that calls Register.
func Register[T any](options ConfigOptions[T]) *gioc.Module {
	base := ""
	if _, file, _, ok := goruntime.Caller(1); ok {
		base = filepath.Dir(file)
	}
	token := options.Token
	if token == "" {
		token = react.ApplicationConfigToken
	}
	entries := append([]config.ConfigEntry(nil), options.Entries...)
	providers := []gioc.IProvider{
		gioc.FactoryProvider(token, gioc.NewFactory(nil, gioc.Singleton, func(gioc.Injections) (*T, error) {
			loaded, err := config.Load[T](base, entries...)
			if err != nil {
				return nil, err
			}
			if validator, ok := any(loaded).(interface{ Validate() error }); ok {
				if err = validator.Validate(); err != nil {
					return nil, err
				}
			}
			return loaded, nil
		}), true),
	}
	for _, derivation := range options.Providers {
		providers = append(providers, DeriveConfig(token, derivation.Token, derivation.Provider))
	}
	return gioc.NewModule(gioc.NewToken("Config[" + typeName[T]() + "]")).Global().Provide(providers...)
}

// DeriveConfig provides targetToken as provider's result for the value under
// originToken, once.
func DeriveConfig[T any, R any](originToken, targetToken gioc.Token, provider func(T) (R, error)) gioc.IProvider {
	return gioc.FactoryProvider(
		targetToken,
		gioc.Factory[R]{
			Injects: []gioc.Token{originToken},
			Constructor: func(injections gioc.Injections) (R, error) {
				gioc.Require(injections, originToken)
				origin := gioc.MustResolve[T](originToken, injections)
				return provider(origin)
			},
			ValueScope: gioc.Singleton,
		},
		true,
	)
}

func typeName[T any]() string {
	kind := reflect.TypeFor[T]()
	if kind.Name() != "" {
		return kind.Name()
	}
	return kind.String()
}
