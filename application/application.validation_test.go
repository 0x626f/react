package application

import (
	"errors"
	"testing"
)

func TestSatisfyReturnsTheFirstFailure(t *testing.T) {
	first, second := errors.New("first"), errors.New("second")
	if err := Satisfy(func() error { return nil }, func() error { return first }, func() error { return second }); err != first {
		t.Fatal(err)
	}
}
