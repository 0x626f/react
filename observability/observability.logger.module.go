package observability

import (
	"github.com/0x626f/author"
	"github.com/0x626f/gioc"
	"github.com/0x626f/react"
)

// LoggerConfig configures the application logger (react.LoggerConfigToken).
type LoggerConfig struct {
	Level author.LogLevel `env:"LOG_LEVEL"`
}

// Logger provides a logger built from config as react.LoggerToken.
func Logger(config author.Config) gioc.IProvider {
	return gioc.FactoryProvider(
		react.LoggerToken,
		gioc.Factory[react.ILogger]{
			ValueScope: gioc.Prototype,
			Constructor: func(injections gioc.Injections) (react.ILogger, error) {
				return author.New(config), nil
			},
		},
		true,
	)
}

// LoggerModule provides the application logger (react.LoggerToken) at the
// level of the *LoggerConfig resolved by react.LoggerConfigToken.
func LoggerModule() *gioc.Module {
	module := gioc.NewModule("LoggerModule").Global()

	return module.
		Provide(
			gioc.FactoryProvider(
				react.LoggerToken,
				gioc.Factory[react.ILogger]{
					Injects:    []gioc.Token{react.LoggerConfigToken},
					ValueScope: gioc.Prototype,
					Constructor: func(injections gioc.Injections) (react.ILogger, error) {
						injections.Require(react.LoggerConfigToken)
						config := ResolveLoggerConfig(injections)

						return author.New(author.Config{
							Level:           config.Level,
							Timestamp:       true,
							TimestampFormat: "2006-01-02 15:04:05.000",
						}), nil
					},
				},
				true,
			),
		)
}

// ResolveLogger returns the react.ILogger provided as react.LoggerToken. It
// panics when the token is not provided.
func ResolveLogger(injections gioc.Injections) react.ILogger {
	return gioc.MustResolve[react.ILogger](react.LoggerToken, injections)
}

// ResolveLoggerConfig returns the *LoggerConfig provided as
// react.LoggerConfigToken. It panics when the token is not provided.
func ResolveLoggerConfig(injections gioc.Injections) *LoggerConfig {
	return gioc.MustResolve[*LoggerConfig](react.LoggerConfigToken, injections)
}
