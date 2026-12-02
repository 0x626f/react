package config

import (
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"

	"github.com/0x626f/gota/env"
)

// environmentMu keeps each dotenv update and environment decode together.
var environmentMu sync.Mutex

// Load builds a new T from the environment and resources. Relative resources
// resolve against the directory of the running executable. Load does not
// validate T. It returns nil and the error when loading fails.
func Load[T any](resources ...Resource) (*T, error) {
	target := new(T)
	if err := Into(target, resources...); err != nil {
		return nil, err
	}
	return target, nil
}

// Into overlays the environment and resources on target, a pointer to a
// struct. Relative resources resolve against the directory of the running
// executable. Into does not validate target.
func Into(target any, resources ...Resource) error {
	return load(target, false, resources)
}

// executable locates the running executable; tests replace it.
var executable = os.Executable

// load resolves the base directory of relative resources, then loads them.
func load(target any, fileOnly bool, resources []Resource) error {
	base := ""
	if slices.ContainsFunc(resources, func(resource Resource) bool { return resource.Relative }) {
		path, err := executable()
		if err != nil {
			return fmt.Errorf("config: locate executable: %w", err)
		}
		base = filepath.Dir(path)
	}
	return loadInto(target, base, fileOnly, resources)
}

func loadInto(target any, base string, fileOnly bool, sources []Resource) error {
	files := make([]Resource, 0, len(sources))
	environment := make(map[string]string)
	for _, source := range sources {
		format, err := source.Format()
		if err != nil {
			return err
		}
		if format != "env" {
			files = append(files, source)
			continue
		}
		if fileOnly {
			continue
		}
		path := source.Path(base)
		data, err := os.ReadFile(path)
		if errors.Is(err, os.ErrNotExist) {
			continue
		}
		if err != nil {
			return fmt.Errorf("config: read %s: %w", path, err)
		}
		if err := env.Unmarshal(data, &environment); err != nil {
			return fmt.Errorf("config: decode %s: %w", path, ErrDecode)
		}
	}
	if !fileOnly {
		if err := loadEnvironment(target, environment); err != nil {
			return err
		}
	}
	for _, source := range files {
		if err := DecodeFile(source.Path(base), target); err != nil {
			return err
		}
	}
	return nil
}

func loadEnvironment(target any, values map[string]string) error {
	environmentMu.Lock()
	defer environmentMu.Unlock()

	names := slices.Sorted(maps.Keys(values))
	for _, name := range names {
		if strings.ContainsRune(name, 0) || strings.ContainsRune(values[name], 0) {
			return fmt.Errorf("config: invalid dotenv variable %q: %w", name, ErrDecode)
		}
	}
	for _, name := range names {
		if err := env.SetEnv(name, values[name]); err != nil {
			return fmt.Errorf("config: set environment variable %q: %w", name, ErrDecode)
		}
	}
	if err := env.Unmarshal(target); err != nil {
		return fmt.Errorf("config: decode environment: %w", ErrDecode)
	}
	return nil
}

// DecodeFile decodes one JSON, YAML or TOML file into target, a pointer to a
// struct, under the policy of decodeDocument: fields are matched by their json
// names; unknown fields and extra documents are rejected, and so are duplicate
// keys in YAML and TOML. A duplicate key in JSON is not: the last value wins.
func DecodeFile(path string, target any) error {
	format, err := (Resource{FilePath: path}).Format()
	if err != nil {
		return err
	}
	data, err := os.ReadFile(path)
	if err != nil {
		return fmt.Errorf("config: read %s: %w", path, err)
	}
	if err := decodeDocument(format, data, target); err != nil {
		return fmt.Errorf("config: decode %s: %w: %w", path, ErrDecode, err)
	}
	return nil
}
