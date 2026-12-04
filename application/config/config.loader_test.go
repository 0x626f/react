package config

import (
	"errors"
	"os"
	"path/filepath"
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
	// The environment comes first, then the files in order: TOML, JSON, YAML.
	if loaded.Name != "from-env" || loaded.Port != 8000 || loaded.Timeout.Value() != time.Minute || loaded.Nested.Level != "yaml" || len(loaded.Tags) != 2 {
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

func TestDotenvSetsProcessEnvironmentBeforeDecoding(t *testing.T) {
	clearEnvironment(t)
	t.Setenv("CONFIG_TEST_NAME", "process")
	t.Setenv("CONFIG_TEST_PORT", "5000")
	base := t.TempDir()
	writeSource(t, base, "defaults.env", "CONFIG_TEST_NAME=defaults\nCONFIG_TEST_PORT=7000")
	writeSource(t, base, "override.env", "export CONFIG_TEST_NAME=\"local name\"")
	writeSource(t, base, "override.json", `{"port":0}`)

	loaded, err := loadBase[settings](base, Resource{FilePath: "defaults.env", Relative: true},
		Resource{FilePath: "override.json", Relative: true},
		Resource{FilePath: "override.env", Relative: true},
	)
	if err != nil || loaded.Name != "local name" || loaded.Port != 0 {
		t.Fatalf("config = %+v, %v; want dotenv name and explicit zero", loaded, err)
	}
	if name, port := os.Getenv("CONFIG_TEST_NAME"), os.Getenv("CONFIG_TEST_PORT"); name != "local name" || port != "7000" {
		t.Fatalf("process environment = %q, %q; want dotenv values", name, port)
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
