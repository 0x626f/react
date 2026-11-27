package cipher

import (
	"testing"

	"github.com/0x626f/gioc"
)

func TestCipherModuleProvidesPrototypeServices(t *testing.T) {
	module := Module()
	container := gioc.NewContainer()
	if err := container.AddModules(module); err != nil {
		t.Fatal(err)
	}
	if err := container.Run(); err != nil {
		t.Fatal(err)
	}
	first, err := gioc.Get[*CipherService](container, CipherServiceToken, module)
	if err != nil {
		t.Fatal(err)
	}
	second, err := gioc.Get[*CipherService](container, CipherServiceToken, module)
	if err != nil {
		t.Fatal(err)
	}
	if first == second {
		t.Fatal("prototype cipher resolutions returned the same service")
	}
}
