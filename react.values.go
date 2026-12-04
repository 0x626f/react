package react

import (
	"reflect"
	"slices"
)

// IsNil reports whether value is nil or holds a nil pointer, unsafe pointer,
// map, slice, function or channel.
func IsNil(value any) bool {
	if value == nil {
		return true
	}
	reflected := reflect.ValueOf(value)
	switch reflected.Kind() {
	case reflect.Pointer, reflect.UnsafePointer, reflect.Map, reflect.Slice, reflect.Func, reflect.Chan:
		return reflected.IsNil()
	default:
		return false
	}
}

// Zero returns the zero value of T: nil for a pointer, map, slice, channel,
// function or interface T, the zero struct for a struct T.
func Zero[T any]() T {
	var zero T
	return zero
}

// New returns a usable T, never a nil one where T has a value to make: a
// pointer T points to a new value made the same way (a **X points to a
// non-nil *X), a map T is an empty map, a slice T an empty slice and a
// channel T an unbuffered channel. Any other T, a struct, a number, a
// function or an interface among them, is its zero value. A pointer type
// that points back to itself (type node *node) ends at the first repeat,
// which is nil.
func New[T any]() T {
	value := Zero[T]()
	reflect.ValueOf(&value).Elem().Set(makeValue(reflect.TypeFor[T](), nil))
	return value
}

// makeValue is the value New makes for kind; pointers lists the pointer
// types being made around it.
func makeValue(kind reflect.Type, pointers []reflect.Type) reflect.Value {
	switch kind.Kind() {
	case reflect.Pointer:
		if slices.Contains(pointers, kind) {
			return reflect.Zero(kind)
		}
		pointer := reflect.New(kind.Elem())
		pointer.Elem().Set(makeValue(kind.Elem(), append(pointers, kind)))
		return pointer
	case reflect.Map:
		return reflect.MakeMap(kind)
	case reflect.Slice:
		return reflect.MakeSlice(kind, 0, 0)
	case reflect.Chan:
		return reflect.MakeChan(kind, 0)
	default:
		return reflect.Zero(kind)
	}
}
