package react

import "testing"

func TestIsNilTellsNilValuesFromValues(t *testing.T) {
	var pointer *int
	var function func()
	number := 1
	for name, value := range map[string]any{"untyped nil": nil, "nil pointer": pointer, "nil func": function, "nil map": map[string]int(nil), "nil slice": []int(nil)} {
		if !IsNil(value) {
			t.Errorf("%s was not reported nil", name)
		}
	}
	for name, value := range map[string]any{"pointer": &number, "int": 0, "empty slice": []int{}, "string": ""} {
		if IsNil(value) {
			t.Errorf("%s was reported nil", name)
		}
	}
}
