package config

import (
	"errors"
	"path/filepath"
	"testing"
)

func TestDecodeFileAppliesOnePolicyToEveryFormat(t *testing.T) {
	base := t.TempDir()
	tests := []struct {
		name     string
		file     string
		contents string
		want     bool
	}{
		{name: "json ok", file: "ok.json", contents: `{"name":"a","port":1}`, want: true},
		{name: "yaml ok", file: "ok.yaml", contents: "name: a\nport: 1", want: true},
		{name: "toml ok", file: "ok.toml", contents: "name = \"a\"\nport = 1", want: true},
		{name: "yaml empty", file: "empty.yaml", want: true},
		{name: "toml empty", file: "empty.toml", want: true},
		{name: "json unknown field", file: "unknown.json", contents: `{"name":"a","legacy":true}`},
		{name: "yaml unknown field", file: "unknown.yaml", contents: "name: a\nlegacy: true"},
		{name: "toml unknown field", file: "unknown.toml", contents: "name = \"a\"\nlegacy = true"},
		{name: "yaml nested unknown field", file: "nested.yaml", contents: "nested:\n  level: a\n  deep: b"},
		{name: "json empty", file: "empty.json"},
		{name: "json two documents", file: "two.json", contents: `{"name":"a"}{"name":"b"}`},
		{name: "json trailing text", file: "trailing.json", contents: `{"name":"a"} x`},
		{name: "yaml two documents", file: "two.yaml", contents: "name: a\n---\nname: b"},
		{name: "yaml duplicate key", file: "dup.yaml", contents: "name: a\nname: b"},
		{name: "yaml nested duplicate key", file: "nesteddup.yaml", contents: "nested:\n  level: a\n  level: b"},
		{name: "toml duplicate key", file: "dup.toml", contents: "name = \"a\"\nname = \"b\""},
		{name: "toml duplicate table", file: "duptable.toml", contents: "[nested]\nlevel = \"a\"\n[nested]\nlevel = \"b\""},
		{name: "yaml wrong type", file: "type.yaml", contents: "port: many"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			writeSource(t, base, test.file, test.contents)
			err := DecodeFile(filepath.Join(base, test.file), &settings{})
			if test.want && err != nil {
				t.Fatalf("decode error = %v; want none", err)
			}
			if !test.want && !errors.Is(err, ErrDecode) {
				t.Fatalf("decode error = %v; want %v", err, ErrDecode)
			}
		})
	}
}
