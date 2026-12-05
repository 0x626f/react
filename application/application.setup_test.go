package application

import (
	"context"
	"errors"
	"os"
	"regexp"
	"strings"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	"github.com/0x626f/gioc"
	"github.com/0x626f/react"
	"github.com/0x626f/react/application/config"
	"github.com/0x626f/react/application/runtime"
)

type fixtureConfig struct{ Value int }

func (value *fixtureConfig) Validate() error { return nil }

// fixtureService is a dynamic service that records its lifecycle.
type fixtureService struct {
	started, stopped int
	value            int
}

func (service *fixtureService) Start(context.Context) error { service.started++; return nil }
func (service *fixtureService) Stop(context.Context) error  { service.stopped++; return nil }
func (service *fixtureService) Update(_ context.Context, value config.IConfig) (bool, error) {
	service.value = value.(*fixtureConfig).Value
	return true, nil
}

// fixtureStore keeps nothing: the tests only need a store to compose.
type fixtureStore struct{}

func (*fixtureStore) Load(context.Context, gioc.Token) (config.IConfig, error) { return nil, nil }
func (*fixtureStore) Save(context.Context, gioc.Token, config.IConfig) error   { return nil }

// domainModule registers and starts a service in its constructor, as a domain does.
func domainModule(service *fixtureService, lifecycle *context.Context) *gioc.Module {
	return gioc.NewModule("FixtureDomain").Global().Import(registered(Config().WithName("fixture"), Options()), runtime.Register(nil)).Provide(
		runtime.ProvideConfigurationStore(&fixtureStore{}),
		runtime.ProvideConfig(runtime.Config()),
		gioc.FactoryProvider("FixtureService", gioc.NewFactory(gioc.Inject(runtime.ConfigurationServiceToken, react.ApplicationContextToken), gioc.Singleton, func(values gioc.Injections) (*fixtureService, error) {
			*lifecycle = ResolveContext(values)
			services := runtime.ResolveConfigurationService(values)
			if err := services.Register("FixtureService", service, &fixtureConfig{Value: 1}); err != nil {
				return nil, err
			}
			return service, services.Start("FixtureService", *lifecycle)
		}), false),
	)
}

func TestSetupBuildsTheDomainAndRunWaitsForShutdown(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		service := &fixtureService{}
		var lifecycle context.Context
		process, err := Setup(domainModule(service, &lifecycle))
		if err != nil {
			t.Fatal(err)
		}
		if service.started != 1 {
			t.Fatalf("started %d times during construction, want 1", service.started)
		}
		done := make(chan error, 1)
		go func() { done <- process.Run() }()
		select {
		case <-done:
			t.Fatal("Run returned before the application ended")
		case <-time.After(time.Minute):
		}
		process.shutdown()
		select {
		case err := <-done:
			if err != nil {
				t.Fatal(err)
			}
		case <-time.After(3 * time.Second):
			t.Fatal("Run did not return after shutdown")
		}
		if lifecycle.Err() == nil {
			t.Fatal("the application context stayed open")
		}
		if err := process.Run(); err == nil {
			t.Fatal("a process ran twice")
		}
	})
}

func TestSetupRejectsAMissingOrIncompleteRoot(t *testing.T) {
	if _, err := Setup(nil); !errors.Is(err, ErrBootstrap) {
		t.Fatalf("nil root = %v", err)
	}
	bare := gioc.NewModule("Bare").Global().Provide(gioc.ValueProvider("Bare", 1, true))
	if _, err := Setup(bare); !errors.Is(err, ErrBootstrap) {
		t.Fatalf("root without Register = %v", err)
	}
}

func TestSetupReportsAFailedConstruction(t *testing.T) {
	failure := errors.New("construction failed")
	root := gioc.NewModule("Failing").Global().Import(registered(Config().WithName("fixture"), Options())).Provide(
		gioc.FactoryProvider("Failing", gioc.NewFactory(nil, gioc.Singleton, func(gioc.Injections) (int, error) { return 0, failure }), true),
	)
	if _, err := Setup(root); !errors.Is(err, failure) {
		t.Fatalf("setup = %v", err)
	}
}

func resolve[T any](t *testing.T, token gioc.Token, modules ...*gioc.Module) (T, error) {
	t.Helper()
	root := gioc.NewModule("Root").Import(modules...)
	container := gioc.NewContainer()
	if err := container.AddModules(root); err != nil {
		return react.Zero[T](), err
	}
	if err := container.Run(); err != nil {
		return react.Zero[T](), err
	}
	return gioc.Get[T](container, token, root)
}

func TestRegisterProvidesTheIdentityItIsGivenOrGeneratesIt(t *testing.T) {
	name, err := resolve[string](t, react.ApplicationNameToken, registered(Config().WithName("orders"), Options()))
	if err != nil || name != "orders" {
		t.Fatalf("name = %q, %v", name, err)
	}
	generated := regexp.MustCompile(`^application-(id|tag)-[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$`)
	unset := registered(Config().WithName("orders"), Options())
	first, err := resolve[*string](t, react.ApplicationIdToken, unset)
	if err != nil || !strings.HasPrefix(*first, GeneratedIdPrefix) || !generated.MatchString(*first) {
		t.Fatalf("generated id = %v, %v", first, err)
	}
	if again, err := resolve[*string](t, react.ApplicationIdToken, registered(Config().WithName("orders"), Options())); err != nil || *again == *first {
		t.Fatalf("separate applications share the id %v: %v", again, err)
	}
	if tag, err := resolve[*string](t, react.ApplicationTagToken, unset); err != nil || !strings.HasPrefix(*tag, GeneratedTagPrefix) || !generated.MatchString(*tag) {
		t.Fatalf("generated tag = %v, %v", tag, err)
	}
	config := Config().WithName("orders").WithId("instance-1").WithTag("prod")
	if id, err := resolve[*string](t, react.ApplicationIdToken, registered(config, Options())); err != nil || *id != "instance-1" {
		t.Fatalf("id = %v, %v", id, err)
	}
	if tag, err := resolve[*string](t, react.ApplicationTagToken, registered(config, Options())); err != nil || *tag != "prod" {
		t.Fatalf("tag = %v, %v", tag, err)
	}

}

func TestRegisterFailsWithoutANameOrAConfiguration(t *testing.T) {
	for label, config := range map[string]*Configuration{"no name": Config(), "nil": nil} {
		for _, token := range []gioc.Token{react.ApplicationNameToken, react.ApplicationIdToken, react.ApplicationLifecycleToken} {
			if _, err := resolve[any](t, token, registered(config, nil)); !errors.Is(err, ErrBootstrap) {
				t.Fatalf("%s: %s = %v, want ErrBootstrap", label, token, err)
			}
		}
	}
	if _, err := resolve[string](t, react.ApplicationNameToken, Register(nil)); !errors.Is(err, gioc.ErrMissingDependency) {
		t.Fatalf("without ConfigToken: name = %v, want gioc.ErrMissingDependency", err)
	}
}

func TestRegisterDerivesTheContextFromTheParentAndHonorsTheHooksSwitch(t *testing.T) {
	parent, cancel := context.WithCancel(t.Context())
	module := registered(Config().WithName("orders"), Options().WithContext(parent).WithShutdownHooks(false))
	ctx, err := resolve[context.Context](t, react.ApplicationContextToken, module)
	if err != nil {
		t.Fatal(err)
	}
	cancel()
	select {
	case <-ctx.Done():
	case <-time.After(3 * time.Second):
		t.Fatal("the context did not follow its parent")
	}
	lifecycle, err := resolve[react.ILifecycle](t, react.ApplicationLifecycleToken, registered(Config().WithName("orders"), Options().WithShutdownHooks(false)))
	if err != nil {
		t.Fatal(err)
	}
	ran := false
	lifecycle.AddHook(func() { ran = true })
	if err := lifecycle.Shutdown(); err != nil {
		t.Fatal(err)
	}
	if ran {
		t.Fatal("a hook ran with hooks disabled")
	}
}

func TestRegisterEndsTheContextOnTheConfiguredSignal(t *testing.T) {
	module := registered(Config().WithName("orders"), Options().WithInterruptionSignals(syscall.SIGUSR1))
	ctx, err := resolve[context.Context](t, react.ApplicationContextToken, module)
	if err != nil {
		t.Fatal(err)
	}
	if err := syscall.Kill(os.Getpid(), syscall.SIGUSR1); err != nil {
		t.Fatal(err)
	}
	select {
	case <-ctx.Done():
	case <-time.After(3 * time.Second):
		t.Fatal("the configured signal did not end the context")
	}
}
