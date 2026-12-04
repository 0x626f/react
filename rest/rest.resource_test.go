package rest

import "testing"

func TestZeroResourcesTakeValues(t *testing.T) {
	resource := (&Resource{}).WithValue("roles", "admin")
	if got := resource.Value("roles"); got != "admin" {
		t.Fatalf("Value(roles) = %v, want admin", got)
	}
}
