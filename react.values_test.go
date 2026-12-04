package react

import (
	"testing"
	"unsafe"
)

func TestIsNilTellsNilValuesFromValues(t *testing.T) {
	var pointer *int
	var function func()
	number := 1
	for name, value := range map[string]any{"untyped nil": nil, "nil pointer": pointer, "nil func": function, "nil map": map[string]int(nil), "nil slice": []int(nil), "nil unsafe pointer": unsafe.Pointer(nil)} {
		if !IsNil(value) {
			t.Errorf("%s was not reported nil", name)
		}
	}
	for name, value := range map[string]any{"pointer": &number, "int": 0, "empty slice": []int{}, "string": "", "unsafe pointer": unsafe.Pointer(&number)} {
		if IsNil(value) {
			t.Errorf("%s was reported nil", name)
		}
	}
}

// cycle is a pointer type that points to itself.
type cycle *cycle

func TestNewMakesUsableValues(t *testing.T) {
	type point struct{ X, Y int }
	if value := New[point](); value != (point{}) {
		t.Fatalf("New[point]() = %+v, want the zero point", value)
	}
	if value := New[*point](); value == nil || *value != (point{}) {
		t.Fatalf("New[*point]() = %v, want a pointer to the zero point", value)
	}
	if value := New[**point](); value == nil || *value == nil {
		t.Fatalf("New[**point]() = %v, want a pointer to a non-nil *point", value)
	}
	if value := New[map[string]int](); value == nil || len(value) != 0 {
		t.Fatalf("New[map[string]int]() = %v, want an empty non-nil map", value)
	}
	if value := New[[]int](); value == nil || len(value) != 0 {
		t.Fatalf("New[[]int]() = %v, want an empty non-nil slice", value)
	}
	if value := New[*[]int](); value == nil || *value == nil {
		t.Fatalf("New[*[]int]() = %v, want a pointer to an empty non-nil slice", value)
	}
	if value := New[chan int](); value == nil || cap(value) != 0 {
		t.Fatalf("New[chan int]() = %v, want an unbuffered channel", value)
	}
	if value := New[error](); value != nil {
		t.Fatalf("New[error]() = %v, want nil", value)
	}
	if value := New[func()](); value != nil {
		t.Fatal("New[func()]() is not nil, want the zero function")
	}
	if value := New[int](); value != 0 {
		t.Fatalf("New[int]() = %d, want 0", value)
	}
	if value := New[cycle](); value == nil || *value != nil {
		t.Fatalf("New[cycle]() = %v, want a pointer to a nil cycle", value)
	}
}

func TestZeroReturnsTheZeroValue(t *testing.T) {
	type point struct{ X, Y int }
	if value := Zero[point](); value != (point{}) {
		t.Fatalf("Zero[point]() = %+v, want the zero point", value)
	}
	if value := Zero[*point](); value != nil {
		t.Fatalf("Zero[*point]() = %v, want nil", value)
	}
	if value := Zero[map[string]int](); value != nil {
		t.Fatalf("Zero[map[string]int]() = %v, want nil", value)
	}
	if value := Zero[error](); value != nil {
		t.Fatalf("Zero[error]() = %v, want nil", value)
	}
	if value := Zero[string](); value != "" {
		t.Fatalf("Zero[string]() = %q, want empty", value)
	}
}
