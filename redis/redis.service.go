package redis

import (
	"context"
	"errors"
	"time"

	"github.com/0x626f/gioc"
	"github.com/0x626f/react"
	"github.com/0x626f/react/application"
	goredis "github.com/redis/go-redis/v9"
)

var ServiceInjections = application.InjectFromBase(ConfigToken)

type Service struct {
	application.BaseConfigurableService[*Config]

	client *goredis.Client
}

// Client exposes the application-owned, context-aware go-redis client for
// infrastructure adapters such as outbox.RedisStore. Callers must not close it;
// Service retains lifecycle ownership. Individual operations must pass their
// request or application context rather than reusing Service.Ctx.
func (service *Service) Client() goredis.UniversalClient {
	return service.client
}

// NewService opens the client and pings the server within the configured
// connect timeout; the application's shutdown closes it. A nil Config gives a
// nil service: the application runs without Redis. Failures are logged
// through the application's logger and returned.
func NewService(injections gioc.Injections) (*Service, error) {
	gioc.Require(injections, ServiceInjections...)

	service := &Service{}
	service.Bootstrap(ServiceToken, ConfigToken, injections)
	if service.Config == nil {
		service.Stop()
		return nil, nil
	}

	options, err := service.Config.Options()
	if err != nil {
		service.Stop()
		service.Logger.Error("Redis configuration rejected: %s", err)
		return nil, err
	}

	service.client = goredis.NewClient(options)
	ctx, cancel := context.WithTimeout(service.Ctx, service.Config.Connect())
	defer cancel()
	if err = service.client.Ping(ctx).Err(); err != nil {
		_ = service.client.Close()
		service.Stop()
		service.Logger.Error("Redis connection failed: %s", err)
		return nil, err
	}

	service.Lifecycle.AddHook(func() {
		service.Stop()
		if err := service.client.Close(); err != nil {
			service.Logger.Error("Redis client close failed: %s", err)
		}
	})

	return service, nil
}

var _ react.IHealthChecker = (*Service)(nil)

// Probe pings the server within ctx.
func (service *Service) Probe(ctx context.Context) error {
	if service == nil || service.client == nil {
		return errors.New("redis: service is not open")
	}
	return service.client.Ping(ctx).Err()
}

func (service *Service) Set(key string, value any, ttl time.Duration) error {
	return service.client.Set(service.Ctx, key, value, ttl).Err()
}

func (service *Service) SetIfNotExists(key string, value any, ttl time.Duration) (bool, error) {
	return service.client.SetNX(service.Ctx, key, value, ttl).Result()
}

func (service *Service) Get(key string) (string, bool, error) {
	value, err := service.client.Get(service.Ctx, key).Result()
	if errors.Is(err, goredis.Nil) {
		return "", false, nil
	}
	if err != nil {
		return "", false, err
	}

	return value, true, nil
}

func (service *Service) GetBool(key string) (bool, bool, error) {
	value, err := service.client.Get(service.Ctx, key).Bool()
	if errors.Is(err, goredis.Nil) {
		return false, false, nil
	}
	if err != nil {
		return false, false, err
	}
	return value, true, nil
}

func (service *Service) Keys(template string) ([]string, error) {
	return service.client.Keys(service.Ctx, template).Result()
}

func (service *Service) Scan(template string, count int64) ([]string, error) {
	var (
		cursor uint64
		keys   []string
	)

	for {
		batch, next, err := service.client.Scan(service.Ctx, cursor, template, count).Result()
		if err != nil {
			return nil, err
		}

		keys = append(keys, batch...)
		if next == 0 {
			break
		}
		cursor = next
	}

	return keys, nil
}

func (service *Service) Add(key string, members ...any) (int64, error) {
	if len(members) == 0 {
		return 0, nil
	}

	return service.client.SAdd(service.Ctx, key, members...).Result()
}

func (service *Service) Size(key string) (int64, error) {
	return service.client.SCard(service.Ctx, key).Result()
}

func (service *Service) Drop(key string, members ...any) (int64, error) {
	if len(members) == 0 {
		return 0, nil
	}

	return service.client.SRem(service.Ctx, key, members...).Result()
}

func (service *Service) IncludesMany(key string, members ...string) ([]bool, error) {
	return service.client.SMIsMember(service.Ctx, key, members).Result()
}

func (service *Service) IncludesOne(key string, member any) (bool, error) {
	return service.client.SIsMember(service.Ctx, key, member).Result()
}

func (service *Service) Delete(keys ...string) error {
	if len(keys) == 0 {
		return nil
	}

	return service.client.Del(service.Ctx, keys...).Err()
}
