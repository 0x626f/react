package lease

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	"github.com/0x626f/gioc"
	"github.com/0x626f/react"
)

func TestRegisterRefreshesOnTheApplicationAndReleasesAtShutdown(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		memory := &memoryStore{}
		lifecycle := newFakeLifecycle(t.Context())
		app := gioc.NewModule("LeaseApplication").Global().Provide(
			gioc.ValueProvider[IStore](react.LeaseStoreToken, memory, true),
			gioc.ValueProvider(react.ApplicationNameToken, "token-ramp", true),
			gioc.ValueProvider(react.ApplicationIdToken, new("ramp-a"), true),
			gioc.ValueProvider(react.ApplicationTagToken, (*string)(nil), true),
			gioc.ValueProvider(react.ApplicationContextToken, lifecycle.ctx, true),
			gioc.ValueProvider[react.ILifecycle](react.ApplicationLifecycleToken, lifecycle, true),
			ProvideConfig(Config().WithTTL(time.Minute).WithRefresh(10*time.Second)),
		)
		leases := Register(Options[platform]().WithKey(platformKey))
		container := gioc.NewContainer()
		if err := container.AddModules(app, leases); err != nil {
			t.Fatal(err)
		}
		if err := container.Run(); err != nil {
			t.Fatal(err)
		}
		registry, err := gioc.Get[*Registry[platform]](container, react.LeaseRegistryToken)
		if err != nil {
			t.Fatal(err)
		}
		held, err := registry.Hold(t.Context(), ethereum)
		if err != nil {
			t.Fatal(err)
		}
		time.Sleep(5 * time.Minute)
		if held.Err() != nil {
			t.Fatalf("the lease ended although Run refreshes it: %v", context.Cause(held))
		}
		if err = lifecycle.Shutdown(); err != nil {
			t.Fatal(err)
		}
		if keys := memory.Keys(); held.Err() == nil || len(keys) != 0 {
			t.Fatalf("after shutdown the hold is live %v and the store keeps %v", held.Err() == nil, keys)
		}
	})
}
