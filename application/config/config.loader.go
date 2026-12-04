package config

import (
	"bytes"
	"cmp"
	"encoding"
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"reflect"
	"regexp"
	"slices"
	"strconv"
	"strings"

	"github.com/0x626f/gota/env"
	"github.com/0x626f/gota/json"
	"github.com/0x626f/gota/toml"
	"github.com/0x626f/gota/yaml"
)

// Load builds a new T from the environment and resources. Relative resources
// resolve against the directory of the running executable. The process
// environment wins over dotenv resources, which win over structured ones (see
// Into). Load does not validate T. It returns nil and the error when loading
// fails.
func Load[T any](resources ...Resource) (*T, error) {
	target := new(T)
	if err := Into(target, resources...); err != nil {
		return nil, err
	}
	return target, nil
}

// Into overlays the resources and the environment on target, a pointer to a
// struct: the structured files in order, then the dotenv files in order, then
// the process environment, which wins. Dotenv values never enter the process
// environment. Relative resources resolve against the directory of the
// running executable. Into does not validate target.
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

// loadInto applies, from lowest to highest precedence: the env tags' defaults,
// the structured files in order, the dotenv files in order, then the process
// environment. A variable set in the process environment, even to an empty
// value, is never replaced by a dotenv value, and dotenv values are decoded
// straight into target without entering the process environment.
func loadInto(target any, base string, fileOnly bool, sources []Resource) error {
	files := make([]Resource, 0, len(sources))
	dotenv := make(map[string]string)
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
		data, err := os.ReadFile(path) // #nosec G304 -- the application names its own configuration files.
		if errors.Is(err, os.ErrNotExist) {
			continue
		}
		if err != nil {
			return fmt.Errorf("config: read %s: %w", path, err)
		}
		if err := env.Unmarshal(data, &dotenv); err != nil {
			return fmt.Errorf("config: decode %s: %w", path, ErrDecode)
		}
	}
	var values map[string]string
	if !fileOnly {
		var err error
		if values, err = environment(reflect.TypeOf(target), dotenv); err != nil {
			return err
		}
		// The first pass applies the env tags' defaults and checks required
		// variables, so a structured file can still replace a default.
		if names := decodeEnvironment(reflect.ValueOf(target), values, false); len(names) > 0 {
			return fmt.Errorf("config: decode environment variables %s: %w", strings.Join(names, ", "), ErrDecode)
		}
	}
	for _, source := range files {
		if err := DecodeFile(source.Path(base), target); err != nil {
			return err
		}
	}
	if fileOnly || len(files) == 0 {
		return nil
	}
	if names := decodeEnvironment(reflect.ValueOf(target), values, true); len(names) > 0 {
		return fmt.Errorf("config: decode environment variables %s: %w", strings.Join(names, ", "), ErrDecode)
	}
	return nil
}

// environment returns the value of every variable target's env tags name that
// is set: from the process environment, else from dotenv.
func environment(target reflect.Type, dotenv map[string]string) (map[string]string, error) {
	values := make(map[string]string)
	for _, name := range variables(target) {
		if strings.ContainsAny(name, "= \t\r\n\x00") || strings.HasPrefix(name, "#") {
			return nil, fmt.Errorf("config: invalid environment variable name %q: %w", name, ErrDecode)
		}
		if value, set := os.LookupEnv(name); set {
			values[name] = value
		} else if value, set := dotenv[name]; set {
			values[name] = value
		}
	}
	return values, nil
}

// dotenvData encodes values as dotenv lines that gota/env decodes back to the
// same values: each value is a quoted Go string.
func dotenvData(values map[string]string) []byte {
	var data []byte
	for _, name := range slices.Sorted(maps.Keys(values)) {
		data = fmt.Appendf(data, "%s=%s\n", name, strconv.Quote(values[name]))
	}
	return data
}

// variables lists the env tag names of target's fields, walking it the way
// env.Unmarshal does.
func variables(target reflect.Type) []string {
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
			names = append(names, variables(field.Type)...)
		} else if name := field.Tag.Get("env"); name != "" {
			names = append(names, name)
		}
	}
	return names
}

// decodeEnvironment decodes values into target, a pointer to a struct, one
// field at a time, and returns, in field order, the names of the variables
// that are required and unset or that do not decode; a field without an env
// tag is named by its Go name. The decoder's own error is dropped, because it
// quotes the value, and an environment value may be a secret.
//
// The first pass (overlay false) walks target the way env.Unmarshal does: it
// enters nested structs, allocating nil struct pointers, applies the default
// tags of unset variables and checks the required ones. The overlay pass
// decodes only the set variables, over what the structured files put there,
// and does not enter a nested struct pointer a file set to null. In both, a
// variable set to an empty value counts as unset for a field with a default
// tag, as env.Unmarshal treats it, so a structured file still replaces the
// default.
func decodeEnvironment(target reflect.Value, values map[string]string, overlay bool) []string {
	for target.Kind() == reflect.Pointer {
		if target.IsNil() {
			return nil
		}
		target = target.Elem()
	}
	if target.Kind() != reflect.Struct {
		return nil
	}
	var failed []string
	for _, field := range reflect.VisibleFields(target.Type()) {
		if len(field.Index) > 1 || !field.IsExported() || field.Tag.Get("env") == "-" {
			continue
		}
		value := target.Field(field.Index[0])
		if nestedStruct(field.Type) {
			if value.Kind() != reflect.Pointer {
				value = value.Addr()
			} else if value.IsNil() && !overlay {
				value.Set(reflect.New(field.Type.Elem()))
			}
			failed = append(failed, decodeEnvironment(value, values, overlay)...)
			continue
		}
		name := field.Tag.Get("env")
		text, set := values[name]
		set = set && name != "" && (text != "" || field.Tag.Get("default") == "")
		if !set && (overlay || field.Tag.Get("default") == "" && field.Tag.Get("required") == "") {
			continue
		}
		decoded, err := decodeVariable(field, name, text, set)
		if err != nil {
			failed = append(failed, cmp.Or(name, field.Name))
			continue
		}
		value.Set(decoded)
	}
	return failed
}

// decodeVariable decodes one variable into a new value of field's type with
// env.Unmarshal, which applies the field's default and required tags. A value
// the process inherited is read through env.Unmarshal's own environment
// lookup rather than as dotenv data, whose line scanner rejects a value over
// 64 KiB, such as a certificate bundle.
func decodeVariable(field reflect.StructField, name, text string, set bool) (reflect.Value, error) {
	probe := reflect.New(reflect.StructOf([]reflect.StructField{{Name: "Value", Type: field.Type, Tag: field.Tag}}))
	var err error
	if inherited, ok := os.LookupEnv(name); set && ok && inherited == text {
		err = env.Unmarshal(probe.Interface())
	} else if set {
		err = env.Unmarshal(dotenvData(map[string]string{name: text}), probe.Interface())
	} else {
		err = env.Unmarshal([]byte{}, probe.Interface())
	}
	if err != nil {
		return reflect.Value{}, err
	}
	return probe.Elem().Field(0), nil
}

// DecodeFile decodes one JSON, YAML or TOML file into target, a pointer to a
// struct, with the gota codec of its format: JSON keys match json tags, YAML
// keys yaml tags and TOML keys toml tags. Keys that match no field are
// ignored. Failures wrap ErrDecode. A decode failure names the file and, where
// the decoder reports them, the line, column and Go type, but never the value
// or the decoder's message, which quote the input, and a configuration value
// may be a secret.
func DecodeFile(path string, target any) error {
	format, err := (Resource{FilePath: path}).Format()
	if err != nil {
		return err
	}
	data, err := os.ReadFile(path) // #nosec G304 -- the caller names its own configuration file.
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
	if err == nil {
		return nil
	}
	if details := describeFailure(data, err); details != "" {
		return fmt.Errorf("config: decode %s: %s: %w", path, details, ErrDecode)
	}
	return fmt.Errorf("config: decode %s: %w", path, ErrDecode)
}

// The parts of a decoder message that never contain input. sonic (JSON)
// reports a byte offset and the Go type; yaml.v3 the line and the Go type;
// go-toml the position (through Position), the field and its type.
var (
	offsetPattern   = regexp.MustCompile(`at index (\d+)`)
	mismatchPattern = regexp.MustCompile(`Mismatch type ([\w.*\[\]]+)`)
	yamlTypePattern = regexp.MustCompile(`(?m)line (\d+): cannot unmarshal .* into ([\w.*\[\]]+)$`)
	yamlLinePattern = regexp.MustCompile(`^yaml: line (\d+):`)
	fieldPattern    = regexp.MustCompile(`struct field ([\w.]+) of type ([\w.*\[\]]+)`)
)

// describeFailure reports where in data the decoder failed and the type it
// expected, from the parts of err that never contain input; empty when none
// is known.
func describeFailure(data []byte, err error) string {
	message := err.Error()
	var details []string
	if positioned, ok := errors.AsType[interface {
		error
		Position() (row, column int)
	}](err); ok {
		row, column := positioned.Position()
		details = append(details, fmt.Sprintf("line %d, column %d", row, column))
	} else if match := offsetPattern.FindStringSubmatch(message); match != nil {
		offset, _ := strconv.Atoi(match[1])
		offset = min(max(offset, 0), len(data))
		line := bytes.Count(data[:offset], []byte("\n")) + 1
		column := offset - bytes.LastIndexByte(data[:offset], '\n')
		details = append(details, fmt.Sprintf("line %d, column %d", line, column))
	}
	if matches := yamlTypePattern.FindAllStringSubmatch(message, -1); matches != nil {
		for _, match := range matches {
			details = append(details, fmt.Sprintf("line %s: a value does not decode into %s", match[1], match[2]))
		}
	} else if match := yamlLinePattern.FindStringSubmatch(message); match != nil {
		details = append(details, "line "+match[1])
	}
	if match := mismatchPattern.FindStringSubmatch(message); match != nil {
		details = append(details, "a value does not decode into "+match[1])
	}
	if match := fieldPattern.FindStringSubmatch(message); match != nil {
		details = append(details, fmt.Sprintf("field %s takes %s", match[1], match[2]))
	}
	return strings.Join(details, "; ")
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
