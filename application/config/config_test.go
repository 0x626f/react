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

func clearEnvironment(t *testing.T) {
	t.Helper()
	for _, name := range []string{"CONFIG_TEST_NAME", "CONFIG_TEST_PORT", "CONFIG_TEST_TIMEOUT"} {
		t.Setenv(name, "")
		_ = os.Unsetenv(name)
	}
}

func TestLoadLayersTheEnvironmentAndFilesInOrder(t *testing.T) {
	clearEnvironment(t)
	loaded, err := Load[settings]("testdata",
		ConfigEntry{FilePath: "override.toml", Relative: true},
		ConfigEntry{FilePath: "base.env", Relative: true},
		ConfigEntry{FilePath: "override.json", Relative: true},
		ConfigEntry{FilePath: "override.yaml", Relative: true},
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
	if _, err := Load[settings]("testdata", ConfigEntry{FilePath: "absent.env", Relative: true}); err != nil {
		t.Fatalf("missing .env: %v", err)
	}
	if _, err := Load[settings]("testdata", ConfigEntry{FilePath: "absent.yaml", Relative: true}); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("missing yaml: %v", err)
	}
	if _, err := Load[settings]("testdata", ConfigEntry{FilePath: "settings.ini", Relative: true}); !errors.Is(err, ErrFormat) {
		t.Fatalf("ini: %v", err)
	}
}

func TestEntryPathAndFormat(t *testing.T) {
	absolute := filepath.Join(t.TempDir(), "app.yml")
	if (ConfigEntry{FilePath: absolute, Relative: true}).Path("base") != absolute {
		t.Fatal("an absolute path was joined")
	}
	if (ConfigEntry{FilePath: "app.yml"}).Path("base") != "app.yml" || (ConfigEntry{FilePath: "app.yml", Relative: true}).Path("base") != filepath.Join("base", "app.yml") {
		t.Fatal("relative resolution")
	}
	for path, want := range map[string]string{".env": "env", "local.env": "env", "app.JSON": "json", "app.yml": "yaml", "app.yaml": "yaml", "app.toml": "toml"} {
		if got, err := (ConfigEntry{FilePath: path}).Format(); err != nil || got != want {
			t.Errorf("%s: %s %v", path, got, err)
		}
	}
}
