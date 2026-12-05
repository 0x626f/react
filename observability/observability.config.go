package observability

import (
	"cmp"
	"errors"
	"strings"

	"github.com/0x626f/author"
	"github.com/0x626f/gioc"
	"github.com/0x626f/react"
)

const (
	// ConfigToken resolves the logger's *Configuration. The application
	// provides it, with ProvideConfig or a config.Provider projection of its
	// loaded configuration; Register fails composition without it.
	ConfigToken gioc.Token = "ObservabilityConfiguration" // #nosec G101 -- a container token, not a credential.
	// DefaultLevel is the logger's level when Configuration.Level is empty.
	DefaultLevel = "INFO"
	// DefaultTimestampFormat is the layout of the records' timestamp when
	// Configuration.TimestampFormat is empty.
	DefaultTimestampFormat = "2006-01-02 15:04:05.000"
)

// levels are the level names Configuration.Level accepts, in any case.
var levels = map[string]author.LogLevel{
	"FATAL":   author.FATAL,
	"ERROR":   author.ERROR,
	"WARNING": author.WARNING,
	"INFO":    author.INFO,
	"DEBUG":   author.DEBUG,
	"TRACE":   author.TRACE,
	"NONE":    author.NONE,
}

// ProvideConfig provides config under ConfigToken, exported. Use it for a
// configuration built in code; project a loaded one with
// config.Provider(ConfigToken, …) instead.
func ProvideConfig(config *Configuration) gioc.IProvider {
	return gioc.ValueProvider(ConfigToken, config, true)
}

// Configuration is the application logger: the values a deployment tunes.
// Provide it under ConfigToken: load it with application/config, as a field
// of the application's configuration projected with config.Provider, or
// build it with Config and the With methods and provide it with
// ProvideConfig. Every zero field has the meaning documented on it. It
// implements config.IConfig.
type Configuration struct {
	// Level is the lowest level written: FATAL, ERROR, WARNING, INFO, DEBUG
	// or TRACE, or NONE to write nothing, in any case; DefaultLevel when
	// empty.
	Level string `env:"LOG_LEVEL" json:"level,omitempty" yaml:"level,omitempty" toml:"level,omitempty"`
	// NoTimestamp leaves the timestamp out of the records; they carry one
	// when false, the default.
	NoTimestamp bool `env:"LOG_NO_TIMESTAMP" json:"noTimestamp,omitempty" yaml:"noTimestamp,omitempty" toml:"noTimestamp,omitempty"`
	// TimestampFormat is the time.Format layout of the records' timestamp;
	// DefaultTimestampFormat when empty.
	TimestampFormat string `env:"LOG_TIMESTAMP_FORMAT" json:"timestampFormat,omitempty" yaml:"timestampFormat,omitempty" toml:"timestampFormat,omitempty"`
}

// Config returns the default Configuration: DefaultLevel, a timestamp on
// every record, in DefaultTimestampFormat. Override a value with the With
// methods.
func Config() *Configuration {
	return &Configuration{Level: DefaultLevel, TimestampFormat: DefaultTimestampFormat}
}

// WithLevel sets the lowest level written, replacing any set before.
func (config *Configuration) WithLevel(level author.LogLevel) *Configuration {
	config.Level = cmp.Or(level.String(), "NONE") // author names every level but NONE
	return config
}

// WithTimestamp chooses whether the records carry a timestamp. The default is
// true.
func (config *Configuration) WithTimestamp(enabled bool) *Configuration {
	config.NoTimestamp = !enabled
	return config
}

// WithTimestampFormat sets the time.Format layout of the timestamp, replacing
// any set before.
func (config *Configuration) WithTimestampFormat(layout string) *Configuration {
	config.TimestampFormat = layout
	return config
}

// Validate checks the level; the error is a *react.FieldError naming the
// field, wrapping ErrInvalid. A nil Configuration is invalid.
func (config *Configuration) Validate() error {
	if config == nil {
		return react.InvalidField(ErrInvalid, "observability", "configuration is required")
	}
	var failures []error
	if _, ok := levels[strings.ToUpper(cmp.Or(config.Level, DefaultLevel))]; !ok {
		failures = append(failures, react.InvalidField(ErrInvalid, "level", "must be FATAL, ERROR, WARNING, INFO, DEBUG, TRACE or NONE"))
	}
	return errors.Join(failures...)
}

// logger returns the author configuration of a valid Configuration.
func (config *Configuration) logger() author.Config {
	return author.Config{
		Level:           levels[strings.ToUpper(cmp.Or(config.Level, DefaultLevel))],
		Timestamp:       !config.NoTimestamp,
		TimestampFormat: cmp.Or(config.TimestampFormat, DefaultTimestampFormat),
	}
}
