// Package config loads an application's configuration from the process
// environment and from .env, .json, .yaml, .yml and .toml files.
//
// Loading runs in two passes. First every .env entry is loaded into the
// process environment, in order, and the environment is decoded into the
// configuration (fields tagged env:"NAME", with an optional default:"value").
// Then every JSON, YAML and TOML entry is decoded over it, in order: a later
// file overrides an earlier one, and files override the environment. A
// missing .env file is skipped, as dotenv tools do; a missing JSON, YAML or
// TOML file is an error.
package config

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/0x626f/gota/env"
	"github.com/0x626f/gota/json"
	"github.com/0x626f/gota/toml"
	"github.com/0x626f/gota/yaml"
)

// ErrFormat rejects a file whose extension is not .env, .json, .yaml, .yml or .toml.
var ErrFormat = errors.New("config: unsupported file format")

// ConfigEntry is one configuration file. A Relative path is resolved against
// the directory of the source file that registers the configuration;
// otherwise it is used as given (absolute, or relative to the working
// directory).
type ConfigEntry struct {
	FilePath string
	Relative bool
}

// Path is the entry's file path, with a Relative path joined to base.
func (entry ConfigEntry) Path(base string) string {
	if entry.Relative && !filepath.IsAbs(entry.FilePath) {
		return filepath.Join(base, entry.FilePath)
	}
	return entry.FilePath
}

// Format is the entry's file format by extension: env, json, yaml or toml.
func (entry ConfigEntry) Format() (string, error) {
	switch extension := strings.ToLower(filepath.Ext(entry.FilePath)); {
	case extension == ".env" || filepath.Base(entry.FilePath) == ".env":
		return "env", nil
	case extension == ".json":
		return "json", nil
	case extension == ".yaml" || extension == ".yml":
		return "yaml", nil
	case extension == ".toml":
		return "toml", nil
	default:
		return "", fmt.Errorf("%w: %s", ErrFormat, entry.FilePath)
	}
}

// Load builds a new T from the environment and entries; base resolves
// Relative entries.
func Load[T any](base string, entries ...ConfigEntry) (*T, error) {
	target := new(T)
	return target, Into(target, base, entries...)
}

// Into decodes the environment and entries into target, a pointer to a
// struct; base resolves Relative entries.
func Into(target any, base string, entries ...ConfigEntry) error {
	files := make([]ConfigEntry, 0, len(entries))
	for _, entry := range entries {
		format, err := entry.Format()
		if err != nil {
			return err
		}
		if format != "env" {
			files = append(files, entry)
			continue
		}
		path := entry.Path(base)
		if _, err := os.Stat(path); errors.Is(err, os.ErrNotExist) {
			continue
		}
		if err := env.Load(path); err != nil {
			return fmt.Errorf("config: load %s: %w", path, err)
		}
	}
	if err := env.Unmarshal(target); err != nil {
		return fmt.Errorf("config: decode environment: %w", err)
	}
	for _, entry := range files {
		if err := DecodeFile(entry.Path(base), target); err != nil {
			return err
		}
	}
	return nil
}

// DecodeFile decodes one JSON, YAML or TOML file into target by its extension.
func DecodeFile(path string, target any) error {
	format, err := ConfigEntry{FilePath: path}.Format()
	if err != nil {
		return err
	}
	data, err := os.ReadFile(path)
	if err != nil {
		return fmt.Errorf("config: read %s: %w", path, err)
	}
	switch format {
	case "json":
		err = json.Unmarshal(data, target)
	case "yaml":
		err = yaml.Unmarshal(data, target)
	case "toml":
		err = toml.Unmarshal(data, target)
	default:
		return fmt.Errorf("%w: %s", ErrFormat, path)
	}
	if err != nil {
		return fmt.Errorf("config: decode %s: %w", path, err)
	}
	return nil
}
