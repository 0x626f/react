package rest

import (
	"errors"
	"fmt"
	"regexp"
	"slices"
	"strconv"
	"strings"

	"github.com/gofiber/fiber/v3"
)

// constraints are the parameter constraints a resource path may use; they are
// fiber's route constraints.
var constraints = []string{
	fiber.ConstraintInt,
	fiber.ConstraintBool,
	fiber.ConstraintFloat,
	fiber.ConstraintAlpha,
	fiber.ConstraintGUID,
	fiber.ConstraintMinLen,
	fiber.ConstraintMaxLen,
	fiber.ConstraintLen,
	fiber.ConstraintBetweenLen,
	fiber.ConstraintMin,
	fiber.ConstraintMax,
	fiber.ConstraintRange,
	fiber.ConstraintDatetime,
	fiber.ConstraintRegex,
}

// Segment ranks order overlapping routes: at the first segment where two
// routes differ, the lower rank is the more specific and matches first.
const (
	literalRank = iota
	constrainedRank
	parameterRank
	wildcardRank
)

// pattern is a resource path compiled for fiber.
type pattern struct {
	// fiber is the path in fiber's syntax: "/users/:id<int>/files/*".
	fiber string
	// key is the path without parameter names, constraints and optional
	// marks, its literal text in lower case as fiber matches it, so that two
	// paths that overlap and are equally specific, which no order can tell
	// apart, have one key: "/users/{:}/files/{*}".
	key string
	// ranks is the rank of each segment; fiber gets the routes in their
	// order, so a more specific one matches first.
	ranks []int
	// wildcard is the name of the {*name} segment; empty without one.
	wildcard string
}

// compilePattern compiles a resource path. Each segment between slashes is
// literal text or one parameter:
//
//	{name}             one segment, request.Param("name")
//	{name?}            an optional last segment
//	{name:constraint}  a segment that matches the constraint, such as {id:int},
//	                   {code:regex(^\d{3}$)} or {age:min(18);max(120)}
//	{*name}            the rest of the path, slashes included, possibly empty;
//	                   last segment only
//
// Literal text holds none of the characters { } : * + ? \ that fiber
// reads as syntax. A parameter matches within one segment, so its
// constraint's arguments hold no slash; they hold no < or > either. The root
// path is "/"; other paths don't end with a slash.
func compilePattern(path string) (pattern, error) {
	remainder, ok := strings.CutPrefix(path, "/")
	if !ok {
		return pattern{}, fmt.Errorf("path %q does not start with a slash", path)
	}
	if remainder == "" {
		return pattern{fiber: "/", key: "/"}, nil
	}
	segments, balanced := splitOutside(remainder, '/', '{', '}')
	if !balanced {
		return pattern{}, fmt.Errorf("path %q has unbalanced braces", path)
	}
	var compiled pattern
	var fiberPath, key strings.Builder
	names := map[string]struct{}{}
	for index, segment := range segments {
		last := index == len(segments)-1
		fiberPath.WriteByte('/')
		key.WriteByte('/')
		inner, isParameter := strings.CutPrefix(segment, "{")
		if !isParameter {
			if segment == "" {
				return pattern{}, fmt.Errorf("path %q has an empty segment", path)
			}
			if strings.ContainsAny(segment, `{}:*+?\`) {
				return pattern{}, fmt.Errorf("path %q: segment %q mixes text and parameter syntax", path, segment)
			}
			fiberPath.WriteString(segment)
			key.WriteString(strings.ToLower(segment))
			compiled.ranks = append(compiled.ranks, literalRank)
			continue
		}
		inner, closed := strings.CutSuffix(inner, "}")
		if parts, _ := splitOutside(inner, '}', '{', '}'); !closed || len(parts) != 1 {
			return pattern{}, fmt.Errorf("path %q: segment %q is not one {parameter}", path, segment)
		}
		if strings.Contains(inner, "/") {
			return pattern{}, fmt.Errorf("path %q: parameter {%s} holds a slash, but a parameter matches one segment", path, inner)
		}
		if name, wildcard := strings.CutPrefix(inner, "*"); wildcard {
			if !last {
				return pattern{}, fmt.Errorf("path %q: wildcard {*%s} is not the last segment", path, name)
			}
			if err := claim(names, name); err != nil {
				return pattern{}, fmt.Errorf("path %q: %w", path, err)
			}
			compiled.wildcard = name
			fiberPath.WriteByte('*')
			key.WriteString("{*}")
			compiled.ranks = append(compiled.ranks, wildcardRank)
			continue
		}
		inner, optional := strings.CutSuffix(inner, "?")
		if optional && !last {
			return pattern{}, fmt.Errorf("path %q: optional {%s?} is not the last segment", path, inner)
		}
		name, constraint, constrained := strings.Cut(inner, ":")
		if err := claim(names, name); err != nil {
			return pattern{}, fmt.Errorf("path %q: %w", path, err)
		}
		fiberPath.WriteString(":" + name)
		key.WriteString("{")
		rank := parameterRank
		if constrained {
			escaped, err := checkConstraint(constraint)
			if err != nil {
				return pattern{}, fmt.Errorf("path %q: parameter %q: %w", path, name, err)
			}
			fiberPath.WriteString("<" + escaped + ">")
			key.WriteString(":")
			rank = constrainedRank
		}
		key.WriteString("}")
		if optional {
			fiberPath.WriteByte('?')
		}
		compiled.ranks = append(compiled.ranks, rank)
	}
	compiled.fiber, compiled.key = fiberPath.String(), key.String()
	return compiled, nil
}

// splitOutside splits text on separator where it is outside opening-closing
// pairs, skipping a character escaped with a backslash. balanced is false when
// a closing has no opening or an opening no closing.
func splitOutside(text string, separator, opening, closing byte) (parts []string, balanced bool) {
	depth, start := 0, 0
	for index := 0; index < len(text); index++ {
		switch char := text[index]; {
		case char == '\\':
			index++
		case char == opening:
			depth++
		case char == closing:
			if depth--; depth < 0 {
				return nil, false
			}
		case char == separator && depth == 0:
			parts = append(parts, text[start:index])
			start = index + 1
		}
	}
	return append(parts, text[start:]), depth == 0
}

// claim records name as a parameter of the path, which must be a new
// identifier.
func claim(names map[string]struct{}, name string) error {
	if !identifier(name) {
		return fmt.Errorf("parameter name %q is not an identifier", name)
	}
	if _, taken := names[name]; taken {
		return fmt.Errorf("parameter %q appears twice", name)
	}
	names[name] = struct{}{}
	return nil
}

// identifier reports whether name is ASCII letters, digits and underscores,
// not starting with a digit.
func identifier(name string) bool {
	invalid := func(char rune) bool {
		return char != '_' && (char < 'a' || char > 'z') && (char < 'A' || char > 'Z') && (char < '0' || char > '9')
	}
	return name != "" && (name[0] < '0' || name[0] > '9') && !strings.ContainsFunc(name, invalid)
}

// checkConstraint checks a ;-separated list of fiber constraints, each a name
// with optional (arguments), and returns it in fiber's syntax, which escapes a
// ; inside the arguments.
func checkConstraint(list string) (string, error) {
	constraintList, balanced := splitOutside(list, ';', '(', ')')
	if !balanced {
		return "", fmt.Errorf("constraint %q has unbalanced parentheses", list)
	}
	escaped := make([]string, 0, len(constraintList))
	for _, constraint := range constraintList {
		name, arguments, hasArguments := strings.Cut(constraint, "(")
		arguments, closed := strings.CutSuffix(arguments, ")")
		switch {
		case !slices.Contains(constraints, name):
			return "", fmt.Errorf("unknown constraint %q", name)
		case hasArguments && (!closed || strings.ContainsAny(arguments, "<>")):
			return "", fmt.Errorf("constraint %q has malformed arguments", constraint)
		}
		if err := checkArguments(name, arguments, hasArguments); err != nil {
			return "", fmt.Errorf("constraint %q: %w", constraint, err)
		}
		escaped = append(escaped, escapeSemicolons(constraint))
	}
	return strings.Join(escaped, ";"), nil
}

// checkArguments checks the arguments of the constraint name as fiber reads
// them, so that a constraint fiber cannot use fails composition instead of
// answering 404 to every request: none for int, bool, float, alpha and guid;
// a non-negative integer for minLen, maxLen and len; an integer for min and
// max; two ordered integers, comma-separated, for betweenLen and range; one
// layout for datetime (escape a comma in it as \,); and an expression that
// compiles for regex.
func checkArguments(name, arguments string, hasArguments bool) error {
	switch name {
	case fiber.ConstraintInt, fiber.ConstraintBool, fiber.ConstraintFloat, fiber.ConstraintAlpha, fiber.ConstraintGUID:
		if hasArguments {
			return errors.New("takes no arguments")
		}
		return nil
	case fiber.ConstraintRegex:
		if arguments == "" {
			return errors.New("needs an expression")
		}
		if _, err := regexp.Compile(arguments); err != nil {
			return fmt.Errorf("expression does not compile: %w", err)
		}
		return nil
	case fiber.ConstraintDatetime:
		if layouts, _ := splitOutside(arguments, ',', '(', ')'); arguments == "" || len(layouts) != 1 {
			return errors.New("needs one layout")
		}
		return nil
	}
	values, err := integers(arguments)
	if err != nil {
		return err
	}
	switch name {
	case fiber.ConstraintMinLen, fiber.ConstraintMaxLen, fiber.ConstraintLen:
		if len(values) != 1 || values[0] < 0 {
			return errors.New("needs one non-negative integer")
		}
	case fiber.ConstraintMin, fiber.ConstraintMax:
		if len(values) != 1 {
			return errors.New("needs one integer")
		}
	default: // betweenLen, range
		if len(values) != 2 || values[0] > values[1] || (name == fiber.ConstraintBetweenLen && values[0] < 0) {
			return errors.New("needs two ordered integers")
		}
	}
	return nil
}

// integers parses the comma-separated integers of arguments.
func integers(arguments string) ([]int, error) {
	var values []int
	for argument := range strings.SplitSeq(arguments, ",") {
		value, err := strconv.Atoi(argument)
		if err != nil {
			return nil, fmt.Errorf("argument %q is not an integer", argument)
		}
		values = append(values, value)
	}
	return values, nil
}

// escapeSemicolons escapes each ; of constraint not escaped yet, as fiber
// reads one as the start of the next constraint.
func escapeSemicolons(constraint string) string {
	var escaped strings.Builder
	for index := 0; index < len(constraint); index++ {
		char := constraint[index]
		switch {
		case char == '\\' && index+1 < len(constraint):
			escaped.WriteByte(char)
			index++
			escaped.WriteByte(constraint[index])
			continue
		case char == ';':
			escaped.WriteByte('\\')
		}
		escaped.WriteByte(char)
	}
	return escaped.String()
}
