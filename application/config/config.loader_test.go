package config

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/0x626f/react"
)

type nested struct {
	Level string `json:"level" yaml:"level" toml:"level"`
}

type settings struct {
	Name    string         `env:"CONFIG_TEST_NAME" json:"name" yaml:"name" toml:"name"`
	Port    int            `env:"CONFIG_TEST_PORT" json:"port" yaml:"port" toml:"port"`
	Timeout react.Duration `env:"CONFIG_TEST_TIMEOUT" json:"timeout" yaml:"timeout" toml:"timeout"`
	Nested  nested         `json:"nested" yaml:"nested" toml:"nested"`
	Tags    []string       `json:"tags" yaml:"tags" toml:"tags"`
}

// Validate accepts every settings value.
func (*settings) Validate() error { return nil }

func clearEnvironment(t *testing.T) {
	t.Helper()
	for _, name := range []string{"CONFIG_TEST_NAME", "CONFIG_TEST_PORT", "CONFIG_TEST_TIMEOUT"} {
		t.Setenv(name, "")
		_ = os.Unsetenv(name)
	}
}

func TestLoadLayersTheEnvironmentAndFilesInOrder(t *testing.T) {
	clearEnvironment(t)
	loaded, err := loadBase[settings]("testdata", Resource{FilePath: "override.toml", Relative: true},
		Resource{FilePath: "base.env", Relative: true},
		Resource{FilePath: "override.json", Relative: true},
		Resource{FilePath: "override.yaml", Relative: true},
	)
	if err != nil {
		t.Fatal(err)
	}
	// The files apply in order (TOML, JSON, YAML), then the dotenv values
	// over them.
	if loaded.Name != "from-env" || loaded.Port != 7000 || loaded.Timeout.Value() != 5*time.Second || loaded.Nested.Level != "yaml" || len(loaded.Tags) != 2 {
		t.Fatalf("loaded %+v", loaded)
	}
}

func TestLoadSkipsAMissingEnvFileButNotAMissingConfigFile(t *testing.T) {
	clearEnvironment(t)
	if _, err := loadBase[settings]("testdata", Resource{FilePath: "absent.env", Relative: true}); err != nil {
		t.Fatalf("missing .env: %v", err)
	}
	if _, err := loadBase[settings]("testdata", Resource{FilePath: "absent.yaml", Relative: true}); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("missing yaml: %v", err)
	}
	if _, err := loadBase[settings]("testdata", Resource{FilePath: "settings.ini", Relative: true}); !errors.Is(err, ErrFormat) {
		t.Fatalf("ini: %v", err)
	}
}

func TestResourcePathAndFormat(t *testing.T) {
	absolute := filepath.Join(t.TempDir(), "app.yml")
	if (Resource{FilePath: absolute, Relative: true}).Path("base") != absolute {
		t.Fatal("an absolute path was joined")
	}
	if (Resource{FilePath: "app.yml"}).Path("base") != "app.yml" || (Resource{FilePath: "app.yml", Relative: true}).Path("base") != filepath.Join("base", "app.yml") {
		t.Fatal("relative resolution")
	}
	for path, want := range map[string]string{".env": "env", "local.env": "env", "app.JSON": "json", "app.yml": "yaml", "app.yaml": "yaml", "app.toml": "toml"} {
		if got, err := (Resource{FilePath: path}).Format(); err != nil || got != want {
			t.Errorf("%s: %s %v", path, got, err)
		}
	}
}

func TestLoadNamesFailingEnvironmentVariablesWithoutTheirValues(t *testing.T) {
	type credentials struct {
		Token string `env:"CONFIG_TEST_TOKEN" required:"true"`
	}
	type failing struct {
		Port        int            `env:"CONFIG_TEST_PORT"`
		Timeout     react.Duration `env:"CONFIG_TEST_TIMEOUT"`
		Name        string         `env:"CONFIG_TEST_NAME"`
		Credentials credentials
	}
	clearEnvironment(t)
	t.Setenv("CONFIG_TEST_PORT", "secret-port")
	t.Setenv("CONFIG_TEST_TIMEOUT", "5s")
	t.Setenv("CONFIG_TEST_NAME", "named")
	t.Setenv("CONFIG_TEST_TOKEN", "")

	_, err := loadBase[failing](t.TempDir())
	if !errors.Is(err, ErrDecode) {
		t.Fatalf("load error = %v; want %v", err, ErrDecode)
	}
	want := "config: decode environment variables CONFIG_TEST_PORT, CONFIG_TEST_TOKEN: config: invalid input"
	if err.Error() != want {
		t.Fatalf("load error = %q; want %q", err, want)
	}
}

func TestLoadUsesEnvironmentWithNoSources(t *testing.T) {
	clearEnvironment(t)
	t.Setenv("CONFIG_TEST_NAME", "from-process")
	t.Setenv("CONFIG_TEST_TIMEOUT", "250ms")
	loaded, err := Load[settings]()
	if err != nil || loaded.Name != "from-process" || loaded.Timeout.Value() != 250*time.Millisecond {
		t.Fatalf("config = %+v, %v; want inherited name and duration", loaded, err)
	}
}

func TestTheProcessEnvironmentWinsOverDotenvWhichWinsOverFiles(t *testing.T) {
	clearEnvironment(t)
	t.Setenv("CONFIG_TEST_NAME", "process")
	base := t.TempDir()
	writeSource(t, base, "defaults.env", "CONFIG_TEST_NAME=defaults\nCONFIG_TEST_PORT=7000")
	writeSource(t, base, "override.env", "export CONFIG_TEST_TIMEOUT=\"5s\"")
	writeSource(t, base, "override.json", `{"name":"file","port":1,"timeout":"1m","tags":["file"]}`)

	loaded, err := loadBase[settings](base, Resource{FilePath: "defaults.env", Relative: true},
		Resource{FilePath: "override.json", Relative: true},
		Resource{FilePath: "override.env", Relative: true},
	)
	if err != nil || loaded.Name != "process" || loaded.Port != 7000 || loaded.Timeout.Value() != 5*time.Second || len(loaded.Tags) != 1 {
		t.Fatalf("config = %+v, %v; want the process name, the dotenv port and timeout, and the file tags", loaded, err)
	}
	if _, set := os.LookupEnv("CONFIG_TEST_PORT"); set {
		t.Fatal("a dotenv value entered the process environment")
	}
}

func TestAnEmptyProcessVariableStillWinsOverDotenv(t *testing.T) {
	clearEnvironment(t)
	t.Setenv("CONFIG_TEST_NAME", "")
	base := t.TempDir()
	writeSource(t, base, "app.env", "CONFIG_TEST_NAME=dotenv")
	loaded, err := loadBase[settings](base, Resource{FilePath: "app.env", Relative: true})
	if err != nil || loaded.Name != "" {
		t.Fatalf("config = %+v, %v; want the empty process value", loaded, err)
	}
}

func TestAFileReplacesAnEnvDefaultButNotASetVariable(t *testing.T) {
	type defaulted struct {
		Port  int    `env:"CONFIG_TEST_PORT" default:"9000" json:"port"`
		Name  string `env:"CONFIG_TEST_NAME" default:"fallback" json:"name"`
		Level string `env:"CONFIG_TEST_LEVEL" default:"info" json:"level"`
	}
	clearEnvironment(t)
	t.Setenv("CONFIG_TEST_NAME", "process")
	base := t.TempDir()
	writeSource(t, base, "app.json", `{"port":1234,"name":"file"}`)
	loaded, err := loadBase[defaulted](base, Resource{FilePath: "app.json", Relative: true})
	if err != nil || loaded.Port != 1234 || loaded.Name != "process" || loaded.Level != "info" {
		t.Fatalf("config = %+v, %v; want the file port, the process name and the default level", loaded, err)
	}
}

func TestAnEmptyVariableWithADefaultLeavesTheFileValue(t *testing.T) {
	type defaulted struct {
		Name string `env:"CONFIG_TEST_NAME" default:"fallback" json:"name"`
	}
	clearEnvironment(t)
	t.Setenv("CONFIG_TEST_NAME", "")
	base := t.TempDir()
	writeSource(t, base, "app.json", `{"name":"file"}`)
	loaded, err := loadBase[defaulted](base, Resource{FilePath: "app.json", Relative: true})
	if err != nil || loaded.Name != "file" {
		t.Fatalf("config = %+v, %v; want the file name", loaded, err)
	}
	loaded, err = loadBase[defaulted](base)
	if err != nil || loaded.Name != "fallback" {
		t.Fatalf("config without files = %+v, %v; want the default name", loaded, err)
	}
}

func TestAProcessVariableOverTheDotenvLineLimitLoads(t *testing.T) {
	clearEnvironment(t)
	large := strings.Repeat("x", 70_000)
	t.Setenv("CONFIG_TEST_NAME", large)
	t.Setenv("CONFIG_TEST_PORT", "7000")
	base := t.TempDir()
	writeSource(t, base, "app.json", `{"name":"file","port":1}`)
	for _, resources := range [][]Resource{nil, {{FilePath: "app.json", Relative: true}}} {
		loaded, err := loadBase[settings](base, resources...)
		if err != nil {
			t.Fatalf("load with %d files: %v", len(resources), err)
		}
		if len(loaded.Name) != len(large) || loaded.Port != 7000 {
			t.Fatalf("load with %d files: name length %d, port %d; want %d and 7000", len(resources), len(loaded.Name), loaded.Port, len(large))
		}
	}
}

func TestAnEnvironmentVariableThatDoesNotDecodeOverAFileIsNamedWithoutItsValue(t *testing.T) {
	clearEnvironment(t)
	t.Setenv("CONFIG_TEST_PORT", "secret-port")
	base := t.TempDir()
	writeSource(t, base, "app.json", `{"port":1}`)
	_, err := loadBase[settings](base, Resource{FilePath: "app.json", Relative: true})
	if !errors.Is(err, ErrDecode) || !strings.Contains(err.Error(), "CONFIG_TEST_PORT") || strings.Contains(err.Error(), "secret") {
		t.Fatalf("error = %v; want ErrDecode naming CONFIG_TEST_PORT without its value", err)
	}
}

func TestDecodeFileNeverQuotesTheValueThatFailed(t *testing.T) {
	const secret = "hunter2-very-secret"
	base := t.TempDir()
	for file, contents := range map[string]string{
		"type.json":   "{\n\"port\": \"" + secret + "\"}",
		"syntax.json": `{"port": ` + secret + `}`,
		"type.yaml":   "name: x\nport: " + secret + "\n",
		"syntax.yaml": "port: \"" + secret + "\n  x: [\n",
		"type.toml":   `port = "` + secret + `"`,
		"syntax.toml": "port = " + secret,
	} {
		writeSource(t, base, file, contents)
		err := DecodeFile(filepath.Join(base, file), &settings{})
		if !errors.Is(err, ErrDecode) || strings.Contains(err.Error(), "hunter") || !strings.Contains(err.Error(), file) {
			t.Errorf("%s: error = %v; want ErrDecode naming the file without the value", file, err)
		}
	}
	for file, want := range map[string]string{
		"type.json": "line 2, column 9; a value does not decode into int",
		"type.yaml": "line 2: a value does not decode into int",
		"type.toml": "line 1, column 8; field config.settings.Port takes int",
	} {
		if err := DecodeFile(filepath.Join(base, file), &settings{}); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%s: error = %v; want it to contain %q", file, err, want)
		}
	}
}

func TestLoadDecodesNestedEnvironmentFieldsAndStructuredNullClearsThem(t *testing.T) {
	type appConfig struct {
		Redis *struct {
			Port int `env:"CONFIG_TEST_PORT" json:"port" yaml:"port"`
		} `json:"redis" yaml:"redis"`
	}
	clearEnvironment(t)
	t.Setenv("CONFIG_TEST_PORT", "6379")
	explicit, err := Load[appConfig]()
	if err != nil || explicit.Redis == nil || explicit.Redis.Port != 6379 {
		t.Fatalf("explicit config = %+v, %v; want Redis with port 6379", explicit, err)
	}

	base := t.TempDir()
	writeSource(t, base, "app.yaml", "redis: null")
	removed, err := loadBase[appConfig](base, Resource{FilePath: "app.yaml", Relative: true})
	if err != nil || removed.Redis != nil {
		t.Fatalf("overlaid config = %+v, %v; want nil Redis", removed, err)
	}
}

func TestLoadOverlaysLaterFilesUsingGota(t *testing.T) {
	clearEnvironment(t)
	base := t.TempDir()
	writeSource(t, base, "defaults.yaml", "port: 1234")
	writeSource(t, base, "app.json", `{"port":0,"timeout":"250ms"}`)
	defaults := Resource{FilePath: "defaults.yaml", Relative: true}
	app := Resource{FilePath: "app.json", Relative: true}

	loaded, err := loadBase[settings](base, defaults, app)
	if err != nil || loaded.Port != 0 || loaded.Timeout.Value() != 250*time.Millisecond {
		t.Fatalf("config = %+v, %v; want final port and duration", loaded, err)
	}
}

func TestStructuredFilesDecodeDurationTextAndJSONOrTOMLIntegerNanoseconds(t *testing.T) {
	base := t.TempDir()
	writeSource(t, base, "integer.json", `{"timeout":1500000000}`)
	writeSource(t, base, "integer.toml", "timeout = 250000000")
	writeSource(t, base, "text.json", `{"timeout":"2s"}`)
	writeSource(t, base, "text.yaml", "timeout: 1m30s")
	writeSource(t, base, "text.toml", `timeout = "5ms"`)
	for file, want := range map[string]time.Duration{
		"integer.json": 1500 * time.Millisecond,
		"integer.toml": 250 * time.Millisecond,
		"text.json":    2 * time.Second,
		"text.yaml":    90 * time.Second,
		"text.toml":    5 * time.Millisecond,
	} {
		loaded := &settings{}
		if err := DecodeFile(filepath.Join(base, file), loaded); err != nil || loaded.Timeout.Value() != want {
			t.Errorf("%s timeout = %v, %v; want %v", file, loaded.Timeout.Value(), err, want)
		}
	}
	for file, contents := range map[string]string{
		"fraction.json": `{"timeout":1.5}`,
		"integer.yaml":  "timeout: 2000000000",
	} {
		writeSource(t, base, file, contents)
		if err := DecodeFile(filepath.Join(base, file), &settings{}); !errors.Is(err, ErrDecode) {
			t.Errorf("%s error = %v; want %v", file, err, ErrDecode)
		}
	}
}

func TestDecodeFileMatchesEachFormatsTagsAndIgnoresUnknownKeys(t *testing.T) {
	type scalars struct {
		Password string `json:"password" yaml:"password" toml:"password"`
		Version  string `json:"version" yaml:"version" toml:"version"`
		Date     string `json:"date" yaml:"date" toml:"date"`
	}
	base := t.TempDir()
	writeSource(t, base, "scalars.json", `{"password":"12345","version":"1.10","date":"2024-01-01","legacy":true}`)
	writeSource(t, base, "scalars.yaml", "password: 12345\nversion: 1.10\ndate: 2024-01-01\nlegacy: true\n")
	writeSource(t, base, "scalars.toml", "password = \"12345\"\nversion = \"1.10\"\ndate = \"2024-01-01\"\nlegacy = true\n")
	want := scalars{Password: "12345", Version: "1.10", Date: "2024-01-01"}
	for _, file := range []string{"scalars.json", "scalars.yaml", "scalars.toml"} {
		var got scalars
		if err := DecodeFile(filepath.Join(base, file), &got); err != nil || got != want {
			t.Errorf("%s = %+v, %v; want %+v", file, got, err, want)
		}
	}
}

func loadBase[T any](base string, resources ...Resource) (*T, error) {
	target := new(T)
	return target, loadInto(target, base, false, resources)
}

func TestLoadResolvesRelativeResourcesAgainstTheExecutableDirectory(t *testing.T) {
	clearEnvironment(t)
	directory := t.TempDir()
	writeSource(t, directory, "app.yaml", "name: beside-the-binary\nport: 4000")
	t.Chdir(t.TempDir())
	previous := executable
	executable = func() (string, error) { return filepath.Join(directory, "service"), nil }
	t.Cleanup(func() { executable = previous })

	loaded, err := Load[settings](Source("app.yaml", true))
	if err != nil || loaded.Name != "beside-the-binary" || loaded.Port != 4000 {
		t.Fatalf("config = %+v, %v; want the file beside the executable", loaded, err)
	}
	if _, err := Load[settings](Source("app.yaml", false)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("unmarked path error = %v; want a working-directory miss", err)
	}
}

func TestLoadReportsAnExecutableThatCannotBeLocated(t *testing.T) {
	clearEnvironment(t)
	want := errors.New("no executable")
	previous := executable
	executable = func() (string, error) { return "", want }
	t.Cleanup(func() { executable = previous })

	if _, err := Load[settings](Source("app.yaml", true)); !errors.Is(err, want) {
		t.Fatalf("error = %v; want %v", err, want)
	}
	if _, err := Load[settings](Source("app.yaml", false)); errors.Is(err, want) {
		t.Fatal("an unmarked path located the executable")
	}
}

func writeSource(t *testing.T, base, name, contents string) {
	t.Helper()
	if err := os.WriteFile(filepath.Join(base, name), []byte(contents), 0600); err != nil {
		t.Fatal(err)
	}
}
