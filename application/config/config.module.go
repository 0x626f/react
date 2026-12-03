package config

import (
	"cmp"
	"fmt"
	"reflect"
	"slices"

	"github.com/0x626f/gioc"
	"github.com/0x626f/react"
)

// Register builds a global Config[<T>] module. T is a struct or a pointer to
// one. The container decodes the environment and the sources into a new value,
// validates it once and only then provides it, and every projection, under its
// token. An unsupported T, an empty, duplicate or root-colliding projection
// token, or a validation error fails composition. Nil options register the
// defaults of Options.
//
// The module provides T itself: Register[*AppConfig] provides an *AppConfig.
func Register[T IConfig](options *RegisterOptions[T]) *gioc.Module {
	if options == nil {
		options = Options[T]()
	}
	token := cmp.Or(options.token, react.ApplicationConfigToken)
	resources := slices.Clone(options.resources)
	fileOnly := options.fileOnly
	kind := reflect.TypeFor[T]()
	structKind := kind
	if kind.Kind() == reflect.Pointer {
		structKind = kind.Elem()
	}
	module := gioc.NewModule("ConfigModule[" + cmp.Or(structKind.Name(), kind.String()) + ":" + string(token) + "]").Global()

	setup := checkType(kind, structKind)
	projections := make([]Projection[T], 0, len(options.projections))
	tokens := map[gioc.Token]bool{token: true}
	for index, projection := range options.projections {
		switch {
		case projection.token == "":
			setup = cmp.Or(setup, fmt.Errorf("%w: projection %d", ErrProvider, index))
		case tokens[projection.token]:
			setup = cmp.Or(setup, fmt.Errorf("%w: %s", ErrDuplicate, projection.token))
		default:
			tokens[projection.token] = true
			projections = append(projections, projection)
		}
	}

	module.Provide(gioc.FactoryProvider(token, gioc.NewFactory(nil, gioc.Singleton, func(gioc.Injections) (T, error) {
		var zero T
		if setup != nil {
			return zero, setup
		}
		target := reflect.New(structKind)
		if err := load(target.Interface(), fileOnly, resources); err != nil {
			return zero, err
		}
		loaded := loadedValue[T](kind, target)
		if err := loaded.Validate(); err != nil {
			return zero, fmt.Errorf("config: validate %s: %w", token, err)
		}
		return loaded, nil
	}), true))
	for _, projection := range projections {
		module.Provide(deriveConfig(token, projection))
	}
	return module
}

// checkType rejects a T that cannot be decoded into.
func checkType(kind, structKind reflect.Type) error {
	if structKind.Kind() != reflect.Struct {
		return fmt.Errorf("%w: %s", ErrType, kind)
	}
	return nil
}

// loadedValue converts the decoded pointer target to T.
func loadedValue[T IConfig](kind reflect.Type, target reflect.Value) T {
	if kind.Kind() == reflect.Pointer {
		return target.Interface().(T)
	}
	return target.Elem().Interface().(T)
}

func deriveConfig[T IConfig](root gioc.Token, projection Projection[T]) gioc.IProvider {
	injections := gioc.Inject(root)
	var constructor gioc.Constructor[any]
	if projection.project != nil {
		constructor = func(values gioc.Injections) (any, error) {
			values.Require(injections...)
			return projection.project(gioc.MustResolve[T](root, values))
		}
	}
	return gioc.FactoryProvider(projection.token, gioc.NewFactory(injections, gioc.Singleton, constructor), true)
}

// ResolveConfig returns the T provided as react.ApplicationConfigToken. A
// module registered with Options().WithToken, and every projection, resolves
// by its own token instead. It panics when the token is not provided.
func ResolveConfig[T IConfig](injections gioc.Injections) T {
	return gioc.MustResolve[T](react.ApplicationConfigToken, injections)
}
