package cipher

import (
	"testing"

	"github.com/0x626f/gioc"
)

func TestRegisterProvidesOneSharedService(t *testing.T) {
	module := Register()
	container := gioc.NewContainer()
	if err := container.AddModules(module); err != nil {
		t.Fatal(err)
	}
	if err := container.Run(); err != nil {
		t.Fatal(err)
	}
	first, err := gioc.Get[*Service](container, ServiceToken, module)
	if err != nil {
		t.Fatal(err)
	}
	second, err := gioc.Get[*Service](container, ServiceToken, module)
	if err != nil {
		t.Fatal(err)
	}
	if first != second {
		t.Fatal("the stateless service was built more than once")
	}
}

// TestServiceTokenKeepsItsContainerName pins the token's string value: the
// container's namespace is global, so renaming the Go identifier must not
// rename the token.
func TestServiceTokenKeepsItsContainerName(t *testing.T) {
	if ServiceToken != "CipherService" {
		t.Fatalf("ServiceToken = %q, want CipherService", ServiceToken)
	}
}
