# observability

The application logger and structured JSON logging that carries the
application's identity and the telemetry values of a request's context.

`observability.Register()` builds a global module. It has no options and
provides, exported:

- the application logger (`react.LoggerToken`), a new `*author.Logger` for
  every resolution, written as the `*observability.Configuration` under
  `observability.ConfigToken` says;
- a new `*observability.Service`, without a logger, for every resolution of
  `react.ObservabilityServiceToken`. It needs the application's name,
  instance ID and tag (`react.ApplicationNameToken`, `react.ApplicationIdToken`,
  `react.ApplicationTagToken`), which `application.Register` provides.

```go
container := gioc.NewContainer()
err := container.AddModules(
	gioc.NewModule("Settings").Global().Provide(
		application.ProvideConfig(application.Config().WithName("pricing")),
		observability.ProvideConfig(observability.Config().WithLevel(author.DEBUG)),
	),
	application.Register(nil),
	observability.Register(),
)
```

## Configure

The application provides the `*observability.Configuration` under the fixed,
required `observability.ConfigToken`: build it in code with
`observability.Config()` and the `With` methods and provide it with
`observability.ProvideConfig`, or load it as a section of the application's
configuration and project it with `config.Provider`:

```go
type AppConfig struct {
	Application application.Configuration   `json:"application" yaml:"application" toml:"application"`
	Log         observability.Configuration `json:"log" yaml:"log" toml:"log"`
}

config.Register(config.Options[*AppConfig]().
	WithSources(config.Source("config/application.yaml", true)).
	WithProviders(
		config.Provider(application.ConfigToken, func(loaded *AppConfig) (any, error) { return &loaded.Application, nil }),
		config.Provider(observability.ConfigToken, func(loaded *AppConfig) (any, error) { return &loaded.Log, nil }),
	))
```

```yaml
log:
  level: debug
  timestampFormat: "15:04:05.000"
```

| Field | YAML / env | Default | `With` method |
| --- | --- | --- | --- |
| `Level` | `level` / `LOG_LEVEL` | `INFO` | `WithLevel(author.LogLevel)` |
| `NoTimestamp` | `noTimestamp` / `LOG_NO_TIMESTAMP` | `false`: records carry a timestamp | `WithTimestamp(bool)` |
| `TimestampFormat` | `timestampFormat` / `LOG_TIMESTAMP_FORMAT` | `2006-01-02 15:04:05.000` | `WithTimestampFormat(string)` |

The level is `FATAL`, `ERROR`, `WARNING`, `INFO`, `DEBUG`, `TRACE` or `NONE`
(writes nothing), in any case. A missing `ConfigToken` fails composition with
`gioc.ErrMissingDependency`; a nil configuration or an unknown level fails it
with `observability.ErrInvalid`, as a `*react.FieldError` naming the field.

## Write records

A `Service` writes through the `*author.Logger` set once with `SetLogger`.
`application.BaseService` does it in `Bootstrap`, so a service that embeds it
gets a ready one. Every method takes the context first and returns an error:
`ErrNoLogger` before `SetLogger`, `ErrLoggerSet` on a second call and
`ErrUnsupportedLogger` for a logger that is not an `*author.Logger`.

```go
ctx = observability.WithTraceId(ctx, traceID)
ctx = observability.WithSpanId(ctx, spanID)
ctx = observability.WithCorrelationId(ctx, orderID)
ctx = observability.WithAttribute(ctx, "pair", pair)

service := observability.ResolveService(values)
_ = service.SetLogger(observability.ResolveLogger(values))
service.WithAttribute("venue", venue)
_ = service.Info(ctx, "quote %s computed in %sms", pair, observability.Millis(elapsed))
if record, err := service.Record(ctx); err == nil {
	record.String("step", "fetch").Debug("quote step")
}
service.Strict(ctx).String("step", "price").Debug("quote step")
```

```json
{"service":{"name":"pricing","instance":{"id":"pricing-7"}},"traceId":"…","spanId":"…","correlationId":"…","attributes":{"pair":"BTC","venue":"kraken"},"level":"INFO","message":"quote BTC computed in 1.500ms"}
```

| Method | Writes |
| --- | --- |
| `Trace`, `Debug`, `Info`, `Warning`, `Error` | a record at that level |
| `Log` | a record at the logger's unconditional level |
| `Fatal`, `Panic` | a record, then the logger ends the process or panics |
| `Record(ctx)` | returns the record (`observability.JsonLogRecord`) to add fields before writing it at a level |
| `Strict(ctx)` | `Record(ctx)`, panicking with its error (`ErrNoLogger` before `SetLogger`) instead of returning it |
| `WithAttribute(key, value)` | nothing: sets a fixed attribute every later record of the service writes, and returns the service |

Every record starts with the `"service"` object: `{"name", "instance": {"id"},
"tag"}`, each when set (the OpenTelemetry resource attributes `service.name`
and `service.instance.id`, plus the deployment tag).

`service.WithAttribute(key, value)` adds a fixed attribute to the service's
`"attributes"` object, replacing an earlier value for the same key; it can be
chained. Each consumer resolves its own `Service`, so the attributes belong
to that consumer's records only. An attribute of the record's context with
the same key takes precedence over a fixed one.

## Context values

| Function | Record field |
| --- | --- |
| `WithTraceId`, `WithSpanId`, `WithParentSpanId`, `WithTraceFlags`, `WithTraceState` | `traceId`, `spanId`, `parentSpanId`, `traceFlags`, `traceState` (OpenTelemetry names) |
| `WithCorrelationId`, `WithRequestId` | `correlationId`, `requestId` |
| `WithAttribute(ctx, key, value)` | a key of the `"attributes"` object |
| `WithValue(ctx, key, value)` | the field of any `ContextKey` |

`WithAttribute` copies the existing attributes and appends, so a parent
context keeps its own. Records write them with sorted keys; strings, numbers,
booleans, string slices, errors, `fmt.Stringer` values and nested
`observability.Attributes` keep their type. `Value`, `Fields` and
`ContextAttributes` read the values back; `ContextKeys` lists the telemetry
keys.

## Tokens

| Token | Value |
| --- | --- |
| `observability.ConfigToken` | `*observability.Configuration`, provided by the application |
| `react.LoggerToken` | `react.ILogger` (`*author.Logger`), a new one per resolution |
| `react.ObservabilityServiceToken` | a new `*observability.Service` per resolution |

`ResolveLogger(values)` and `ResolveService(values)` read them in a factory.
