# Application configuration

Package `github.com/0x626f/react/application/config` loads typed startup
configuration and exposes it to GIOC. `T` implements `IConfig`
(`Validate() error`) and is a struct or a pointer to one. `Register(Options[T]()…)`
creates a global config module. During composition, it decodes one `T`,
validates the merged value once, and only then makes it available under
`react.ApplicationConfigToken` or the `WithToken` token. Projections added with
`WithProviders` derive singleton values from the validated configuration. A `T`
that is not a struct, and an empty, duplicate or root-colliding projection
token, fail composition with the token named. When `Validate` has a pointer
receiver, register the pointer type (`Options[*ProcessConfig]()`); projection
functions then take that `T`.

| Builder method | Default |
| --- | --- |
| `WithToken(token)` | `react.ApplicationConfigToken` |
| `WithSources(resources...)` | No sources; appended in call order |
| `WithFileOnly(bool)` | `false`: the process environment and dotenv files apply |
| `WithProviders(projections...)` | No projections; appended in call order |

## Sources and precedence

From lowest to highest precedence:

| Order | Source | Behavior |
| --- | --- | --- |
| 1 | `default` tags of `env` fields | Apply when no variable is set, or it is set to an empty value; a structured file still replaces them. |
| 2 | Listed JSON, YAML and TOML files | Files overlay the result in declaration order. A missing structured file fails the load. |
| 3 | Listed `.env` files | Later files win over earlier ones. Missing dotenv files are skipped. |
| 4 | Process environment | A variable the process inherited wins over every file, even when it is set to an empty value, unless its field has a `default` tag. A value has no length limit. |

So an image that ships a `.env` or a config file never overrides the secrets
the platform injects into the environment (Kubernetes `env`, `envFrom`).

`gota/env` decodes the variables into fields tagged `env`, even when no source
is listed. Dotenv values are decoded straight into `T`: they never enter the
process environment, so they are not visible to `os.Getenv` or to child
processes. A required variable (`required:"true"`) must be set in the
environment or a dotenv file. A structured file that sets a nested struct
pointer to `null` keeps it nil, even when an environment variable of that
struct is set. `WithFileOnly(true)` loads only structured files.

`Source(path, true)` resolves a relative path against the directory of the
running executable. Unmarked relative paths use the working directory, and
absolute paths are used as given.

Each structured file is decoded with the gota codec of its format, straight
into `T`:

| Format | Codec | Keys match |
| --- | --- | --- |
| JSON | `gota/json` (sonic) | `json` tags |
| YAML | `gota/yaml` (yaml.v3) | `yaml` tags, else the lowercased field name |
| TOML | `gota/toml` (go-toml v2) | `toml` tags, else the field name |

Tag every file field with `json`, `yaml` and `toml`, as the infrastructure
configs do. Keys that match no field are ignored. YAML decodes an unquoted
scalar into a string field as written (`password: 12345` loads `"12345"`),
and a YAML file is read up to its first document. TOML is typed: a string
field takes a TOML string. `react.Duration` takes text (`"5s"`) in every
format, and an integer number of nanoseconds in JSON and TOML.

Decode failures wrap `ErrDecode` and never quote a value, because a value may
be a secret. An environment failure names the variables that are required and
unset or do not decode. A structured file failure names the file and, where the
decoder reports them, the line and column, the field and the Go type it
expected (`config: decode app.yaml: line 2: a value does not decode into int`),
never the decoder's own message, which quotes the input. Define
application-specific value checks in `Validate() error`, which
the registration module calls once after applying all sources. Use duration
strings such as `"5s"` and `"250ms"` for `react.Duration`.

## Register a configuration module

The reporting service reads its request timeout from the environment and can
override it in `reports.yaml`. A provider publishes the timeout as a
`time.Duration` for the client constructor. The sample program resolves that
dependency directly to show the result.

```go
package main

import (
	"errors"
	"fmt"
	"log"
	"time"

	"github.com/0x626f/gioc"
	"github.com/0x626f/react"
	"github.com/0x626f/react/application/config"
)

const RequestTimeoutToken gioc.Token = "ReportsRequestTimeout"

type ProcessConfig struct {
	RequestTimeout react.Duration `env:"REPORTS_REQUEST_TIMEOUT" json:"requestTimeout" yaml:"requestTimeout" toml:"requestTimeout"`
}

func (config *ProcessConfig) Validate() error {
	if config.RequestTimeout <= 0 {
		return errors.New("reports: requestTimeout must be positive")
	}
	return nil
}

func processConfig() *gioc.Module {
	return config.Register(config.Options[*ProcessConfig]().
		WithSources(
			config.Source(".env", true),
			config.Source("reports.yaml", true),
		).
		WithProviders(
			config.Provider(RequestTimeoutToken, func(config *ProcessConfig) (any, error) {
				return config.RequestTimeout.Value(), nil
			}),
		))
}

func main() {
	container := gioc.NewContainer()
	if err := container.AddModules(processConfig()); err != nil {
		log.Fatal(err)
	}
	if err := container.Run(); err != nil {
		log.Fatal(err)
	}
	timeout, err := gioc.Get[time.Duration](container, RequestTimeoutToken)
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println(timeout)
}
```

Save this as `main.go` in a Go module using this React checkout, build it with
`go build -o reports .` and place `reports.yaml` beside the `reports` binary.
`go run` builds into a temporary directory, so use absolute paths there.

```yaml
requestTimeout: "5s"
```

Running `./reports` prints `5s`. Setting `REPORTS_REQUEST_TIMEOUT=2s` prints
`2s`, because the environment wins over the file.

In a composed service, import `processConfig()` in the root module next to `application.Register`
and declare `RequestTimeoutToken` in the
consumer's injection list. Gota allocates nested struct pointers during
environment decoding. For optional infrastructure, a provider can check
the connection settings and return a typed nil pointer when the connection
is disabled. [Application composition](../README.md#compose-and-run)

## Load without a container

`Load[T]` allocates a value and decodes the environment and sources. `Into`
overlays the same inputs onto an existing struct pointer. Both resolve
relative resources against the executable's directory. Use `DecodeFile` for one
structured file. These loader functions leave application validation to the
caller.

```go
func loadReports() (*ProcessConfig, error) {
	loaded, err := config.Load[ProcessConfig](config.Source("reports.yaml", true))
	if err != nil {
		return nil, err
	}
	if err := loaded.Validate(); err != nil {
		return nil, err
	}
	return loaded, nil
}
```
