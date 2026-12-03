package outbox

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"slices"
	"strconv"
	"strings"
	"unicode/utf16"
)

// Digest returns the lowercase hex SHA-256 of the RFC 8785 (JCS) canonical
// JSON of {"destination": destination, "attributes": attributes}, where the
// attributes exclude the digest and attempts keys. It is the value Append
// writes under AttributeDigest when Config.Digest is true.
func Digest(destination string, attributes Attributes) (string, error) {
	content := make(map[string]json.RawMessage, len(attributes))
	for key, value := range attributes {
		if key != AttributeDigest && key != AttributeAttempts {
			content[key] = value
		}
	}
	encodedContent, err := json.Marshal(content)
	if err != nil {
		return "", fmt.Errorf("%w: attributes: %w", ErrInvalid, err)
	}
	encodedDestination, err := json.Marshal(destination)
	if err != nil {
		return "", fmt.Errorf("%w: destination: %w", ErrInvalid, err)
	}
	canonical, err := canonicalJSON(fmt.Appendf(nil, `{"destination":%s,"attributes":%s}`, encodedDestination, encodedContent))
	if err != nil {
		return "", fmt.Errorf("%w: attributes: %w", ErrInvalid, err)
	}
	sum := sha256.Sum256(canonical)
	return hex.EncodeToString(sum[:]), nil
}

// canonicalJSON returns the RFC 8785 serialization of the JSON text.
func canonicalJSON(text []byte) ([]byte, error) {
	decoder := json.NewDecoder(bytes.NewReader(text))
	decoder.UseNumber()
	var value any
	if err := decoder.Decode(&value); err != nil {
		return nil, err
	}
	if _, err := decoder.Token(); !errors.Is(err, io.EOF) {
		return nil, errors.New("trailing data after the JSON value")
	}
	var out bytes.Buffer
	if err := writeCanonical(&out, value); err != nil {
		return nil, err
	}
	return out.Bytes(), nil
}

func writeCanonical(out *bytes.Buffer, value any) error {
	switch typed := value.(type) {
	case nil:
		out.WriteString("null")
	case bool:
		out.WriteString(strconv.FormatBool(typed))
	case json.Number:
		number, err := canonicalNumber(typed)
		if err != nil {
			return err
		}
		out.WriteString(number)
	case string:
		writeCanonicalString(out, typed)
	case []any:
		out.WriteByte('[')
		for index, element := range typed {
			if index > 0 {
				out.WriteByte(',')
			}
			if err := writeCanonical(out, element); err != nil {
				return err
			}
		}
		out.WriteByte(']')
	case map[string]any:
		keys := slices.SortedFunc(maps.Keys(typed), compareUTF16)
		out.WriteByte('{')
		for index, key := range keys {
			if index > 0 {
				out.WriteByte(',')
			}
			writeCanonicalString(out, key)
			out.WriteByte(':')
			if err := writeCanonical(out, typed[key]); err != nil {
				return err
			}
		}
		out.WriteByte('}')
	default:
		return fmt.Errorf("unsupported JSON value %T", value)
	}
	return nil
}

// compareUTF16 orders strings by UTF-16 code units, as RFC 8785 sorts keys.
func compareUTF16(left, right string) int {
	return slices.Compare(utf16.Encode([]rune(left)), utf16.Encode([]rune(right)))
}

// writeCanonicalString writes text as a JSON string with the escapes RFC 8785
// allows: the two-character forms for backspace, tab, line feed, form feed,
// carriage return, quote and backslash, \u00xx for other control characters,
// and everything else as is.
func writeCanonicalString(out *bytes.Buffer, text string) {
	out.WriteByte('"')
	for _, character := range text {
		switch character {
		case '"':
			out.WriteString(`\"`)
		case '\\':
			out.WriteString(`\\`)
		case '\b':
			out.WriteString(`\b`)
		case '\t':
			out.WriteString(`\t`)
		case '\n':
			out.WriteString(`\n`)
		case '\f':
			out.WriteString(`\f`)
		case '\r':
			out.WriteString(`\r`)
		default:
			if character < 0x20 {
				fmt.Fprintf(out, `\u%04x`, character)
			} else {
				out.WriteRune(character)
			}
		}
	}
	out.WriteByte('"')
}

// canonicalNumber formats number as ECMAScript's Number-to-string conversion,
// as RFC 8785 requires.
func canonicalNumber(number json.Number) (string, error) {
	value, err := strconv.ParseFloat(string(number), 64)
	if err != nil {
		return "", fmt.Errorf("number %q is not representable: %w", number, err)
	}
	if value == 0 {
		return "0", nil
	}
	sign := ""
	if value < 0 {
		sign, value = "-", -value
	}
	// The shortest round-trip digits, as d.ddde±xx.
	mantissa, exponentText, _ := strings.Cut(strconv.FormatFloat(value, 'e', -1, 64), "e")
	exponent, err := strconv.Atoi(exponentText)
	if err != nil {
		return "", err
	}
	digits := strings.Replace(mantissa, ".", "", 1)
	count := len(digits)
	// The value is 0.digits × 10^position.
	position := exponent + 1
	switch {
	case count <= position && position <= 21:
		return sign + digits + strings.Repeat("0", position-count), nil
	case 0 < position && position <= 21:
		return sign + digits[:position] + "." + digits[position:], nil
	case -6 < position && position <= 0:
		return sign + "0." + strings.Repeat("0", -position) + digits, nil
	}
	exponentSign := "+"
	if position < 1 {
		exponentSign = "-"
	}
	magnitude := strconv.Itoa(max(position-1, 1-position))
	if count == 1 {
		return sign + digits + "e" + exponentSign + magnitude, nil
	}
	return sign + digits[:1] + "." + digits[1:] + "e" + exponentSign + magnitude, nil
}
