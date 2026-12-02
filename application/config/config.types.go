package config

import (
	"errors"
	"fmt"
	"path/filepath"
	"strings"

	"github.com/0x626f/gioc"
)

var (
	// ErrProvider indicates that a configuration projection has no target token.
	ErrProvider = errors.New("config: provider token is required")
	// ErrDuplicate indicates that two providers of one module share a token,
	// or that a projection reuses the token of the configuration itself.
	ErrDuplicate = errors.New("config: duplicate provider token")
	// ErrType indicates that a registered configuration type is neither a
	// struct nor a pointer to one.
	ErrType = errors.New("config: type is not a struct")
	// ErrFormat rejects an unsupported file extension.
	ErrFormat = errors.New("config: unsupported file format")
	// ErrDecode reports invalid environment input.
	ErrDecode = errors.New("config: invalid input")
)

// IConfig is the contract of a registered configuration type: a struct or a
// pointer to one. Validate runs once on the merged value, before any token is
// published, and its error fails composition.
type IConfig interface {
	Validate() error
}

// Projection derives the value of another token from the validated
// configuration. Create it with Provider.
type Projection[T IConfig] struct {
	token   gioc.Token
	project func(T) (any, error)
}

// Provider returns the Projection that provides project's result under token.
// project runs once, after the configuration is validated. A nil project fails
// composition with gioc.ErrMissingConstructor.
func Provider[T IConfig](token gioc.Token, project func(T) (any, error)) Projection[T] {
	return Projection[T]{token: token, project: project}
}

// Resource is one configuration file. Relative selects the directory of the
// running executable; absolute paths and unmarked relative paths are used as
// given, the latter against the working directory.
type Resource struct {
	FilePath string
	Relative bool
}

// Source returns the Resource at path. When relative is true, a path that is
// not absolute resolves against the directory of the running executable.
func Source(path string, relative bool) Resource {
	return Resource{FilePath: path, Relative: relative}
}

// Path joins base to a non-absolute path when Relative is set.
func (resource Resource) Path(base string) string {
	if resource.Relative && !filepath.IsAbs(resource.FilePath) {
		return filepath.Join(base, resource.FilePath)
	}
	return resource.FilePath
}

// Format reports the resource format by extension.
func (resource Resource) Format() (string, error) {
	switch strings.ToLower(filepath.Ext(resource.FilePath)) {
	case ".env":
		return "env", nil
	case ".json":
		return "json", nil
	case ".yaml", ".yml":
		return "yaml", nil
	case ".toml":
		return "toml", nil
	default:
		return "", fmt.Errorf("%w: %s", ErrFormat, resource.FilePath)
	}
}
