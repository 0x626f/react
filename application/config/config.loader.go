package config

import (
	"cmp"
	"encoding"
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"sync"

	"github.com/0x626f/gota/env"
	"github.com/0x626f/gota/json"
	"github.com/0x626f/gota/toml"
	"github.com/0x626f/gota/yaml"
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
			return fmt.Errorf("config: decode %s: %w: %w", path, ErrDecode, err)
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
			return fmt.Errorf("config: set environment variable %q: %w: %w", name, ErrDecode, err)
		}
	}
	if err := env.Unmarshal(target); err != nil {
		if names := failedVariables(reflect.TypeOf(target)); len(names) > 0 {
			return fmt.Errorf("config: decode environment variables %s: %w", strings.Join(names, ", "), ErrDecode)
		}
		return fmt.Errorf("config: decode environment: %w", ErrDecode)
	}
	return nil
}

// failedVariables names, in field order, the environment variables of target
// that are required and unset or that do not decode into their field. The
// decoder's own error is not wrapped, because it quotes the value, and an
// environment value may be a secret. Each tagged field is decoded alone, the
// way env.Unmarshal walks target: nested structs are entered, text
// unmarshalers and other types are decoded as one value. A field without an
// env tag is named by its Go name.
func failedVariables(target reflect.Type) []string {
	for target.Kind() == reflect.Pointer {
		target = target.Elem()
	}
	if target.Kind() != reflect.Struct {
		return nil
	}
	var names []string
	for _, field := range reflect.VisibleFields(target) {
		if len(field.Index) > 1 || !field.IsExported() || field.Tag.Get("env") == "-" {
			continue
		}
		if nestedStruct(field.Type) {
			names = append(names, failedVariables(field.Type)...)
			continue
		}
		probe := reflect.StructOf([]reflect.StructField{{Name: "Value", Type: field.Type, Tag: field.Tag}})
		if env.Unmarshal(reflect.New(probe).Interface()) != nil {
			names = append(names, cmp.Or(field.Tag.Get("env"), field.Name))
		}
	}
	return names
}

// DecodeFile decodes one JSON, YAML or TOML file into target, a pointer to a
// struct, with the gota codec of its format: JSON keys match json tags, YAML
// keys yaml tags and TOML keys toml tags. Keys that match no field are
// ignored. Failures wrap ErrDecode.
func DecodeFile(path string, target any) error {
	format, err := (Resource{FilePath: path}).Format()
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
		return fmt.Errorf("config: decode %s: %w: %w", path, ErrDecode, err)
	}
	return nil
}

// nestedStruct reports whether env.Unmarshal enters a field of type field: a
// struct, or a pointer to one, that is not a text unmarshaler.
func nestedStruct(field reflect.Type) bool {
	structType := field
	if structType.Kind() == reflect.Pointer {
		structType = structType.Elem()
	}
	return structType.Kind() == reflect.Struct &&
		!field.Implements(textUnmarshalerType) &&
		!reflect.PointerTo(field).Implements(textUnmarshalerType)
}

var textUnmarshalerType = reflect.TypeFor[encoding.TextUnmarshaler]()
