package config

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"

	toml "github.com/pelletier/go-toml/v2"
	"gopkg.in/yaml.v3"
)

// errDocument reports a structured file that is not exactly one document.
var errDocument = errors.New("config: file must hold one document")

// decodeDocument decodes one structured file into target under a single
// policy: the file is normalized to JSON, then decoded with unknown fields
// disallowed. A JSON file must hold exactly one document and is not empty.
// YAML and TOML reject duplicate keys while they are read; an empty YAML or
// TOML file changes nothing. Keys are matched against json field names, so a
// target tags its fields with json for every format.
func decodeDocument(format string, data []byte, target any) error {
	normalized, err := normalize(format, data)
	if err != nil {
		return err
	}
	decoder := json.NewDecoder(bytes.NewReader(normalized))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(target); err != nil {
		if errors.Is(err, io.EOF) {
			return errDocument
		}
		return err
	}
	if _, err := decoder.Token(); !errors.Is(err, io.EOF) {
		return errDocument
	}
	return nil
}

// normalize returns the JSON form of a structured file.
func normalize(format string, data []byte) ([]byte, error) {
	switch format {
	case "json":
		return data, nil
	case "yaml":
		return normalizeYAML(data)
	case "toml":
		var document map[string]any
		if err := toml.Unmarshal(data, &document); err != nil {
			return nil, err
		}
		return json.Marshal(document)
	default:
		return nil, ErrFormat
	}
}

func normalizeYAML(data []byte) ([]byte, error) {
	decoder := yaml.NewDecoder(bytes.NewReader(data))
	var document any
	if err := decoder.Decode(&document); err != nil {
		if errors.Is(err, io.EOF) {
			return []byte("null"), nil
		}
		return nil, err
	}
	var extra any
	if err := decoder.Decode(&extra); !errors.Is(err, io.EOF) {
		if err != nil {
			return nil, err
		}
		return nil, errDocument
	}
	return json.Marshal(document)
}
