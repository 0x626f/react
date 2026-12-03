// Package nilvalue tells nil interface values from nil pointers inside them.
package nilvalue

import "reflect"

// Is reports whether value is nil or holds a nil pointer, map, slice, function
// or channel.
func Is(value any) bool {
	if value == nil {
		return true
	}
	reflected := reflect.ValueOf(value)
	switch reflected.Kind() {
	case reflect.Pointer, reflect.Map, reflect.Slice, reflect.Func, reflect.Chan:
		return reflected.IsNil()
	default:
		return false
	}
}
