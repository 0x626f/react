package redis

import (
	"context"
	"errors"
	"iter"
	"sync"
	"time"

	"github.com/0x626f/gioc"
	"github.com/0x626f/react"
	"github.com/0x626f/react/application"
	goredis "github.com/redis/go-redis/v9"
)

// ServiceInjections are the dependencies of the Service: the application's
// base injections and ConfigToken.
var ServiceInjections = application.InjectFromBase(ConfigToken)

// Service owns the application's Redis client. Its helpers take the caller's
// context: pass the request's context (or a context derived from it), never
// Service.Ctx, which ends when shutdown begins.
type Service struct {
	application.BaseConfigurableService[*Config]

	client goredis.UniversalClient
}

// Client exposes the application-owned, context-aware go-redis client for
// infrastructure adapters, for example a store over Redis. Callers must not
// close it; Service retains lifecycle ownership. Individual operations must
// pass their request or application context rather than reusing Service.Ctx.
func (service *Service) Client() goredis.UniversalClient {
	return service.client
}

// NewService opens the client and pings the server within the configured
// connect timeout; the application's shutdown closes it. A nil Config gives a
// nil service: the application runs without Redis. Failures are logged
// through the application's logger and returned.
func NewService(injections gioc.Injections) (*Service, error) {
	injections.Require(ServiceInjections...)

	service := &Service{}
	service.Bootstrap(ServiceToken, ConfigToken, injections)
	if service.Config == nil {
		service.Stop()
		return nil, nil
	}

	client, err := service.Config.NewClient()
	if err != nil {
		service.Stop()
		service.Logger.Error("Redis configuration rejected: %s", err)
		return nil, err
	}

	service.client = client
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

// Set stores value at key; a ttl of zero keeps it without expiry.
func (service *Service) Set(ctx context.Context, key string, value any, ttl time.Duration) error {
	return service.client.Set(ctx, key, value, ttl).Err()
}

// SetIfNotExists stores value at key only when key is absent, and reports
// whether it did.
func (service *Service) SetIfNotExists(ctx context.Context, key string, value any, ttl time.Duration) (bool, error) {
	return service.client.SetNX(ctx, key, value, ttl).Result()
}

// Get returns the string at key and whether it exists.
func (service *Service) Get(ctx context.Context, key string) (string, bool, error) {
	value, err := service.client.Get(ctx, key).Result()
	if errors.Is(err, goredis.Nil) {
		return "", false, nil
	}
	if err != nil {
		return "", false, err
	}

	return value, true, nil
}

// GetBool returns the boolean at key and whether it exists.
func (service *Service) GetBool(ctx context.Context, key string) (bool, bool, error) {
	value, err := service.client.Get(ctx, key).Bool()
	if errors.Is(err, goredis.Nil) {
		return false, false, nil
	}
	if err != nil {
		return false, false, err
	}
	return value, true, nil
}

// Scan yields the keys matching pattern, fetching count keys per SCAN call
// as the loop asks for them; it never holds more than one page. In cluster
// mode it scans every primary in turn. A key may be yielded more than once,
// as SCAN guarantees. A failure is yielded once, with an empty key, and ends
// the sequence.
func (service *Service) Scan(ctx context.Context, pattern string, count int64) iter.Seq2[string, error] {
	return func(yield func(string, error) bool) {
		nodes := []goredis.UniversalClient{service.client}
		if cluster, ok := service.client.(*goredis.ClusterClient); ok {
			var mu sync.Mutex
			nodes = nil
			if err := cluster.ForEachMaster(ctx, func(_ context.Context, primary *goredis.Client) error {
				mu.Lock()
				defer mu.Unlock()
				nodes = append(nodes, primary)
				return nil
			}); err != nil {
				yield("", err)
				return
			}
		}
		for _, node := range nodes {
			keys := node.Scan(ctx, 0, pattern, count).Iterator()
			for keys.Next(ctx) {
				if !yield(keys.Val(), nil) {
					return
				}
			}
			if err := keys.Err(); err != nil {
				yield("", err)
				return
			}
		}
	}
}

// Add adds members to the set at key and returns how many were new.
func (service *Service) Add(ctx context.Context, key string, members ...any) (int64, error) {
	if len(members) == 0 {
		return 0, nil
	}

	return service.client.SAdd(ctx, key, members...).Result()
}

// Size returns the number of members of the set at key.
func (service *Service) Size(ctx context.Context, key string) (int64, error) {
	return service.client.SCard(ctx, key).Result()
}

// Drop removes members from the set at key and returns how many it removed.
func (service *Service) Drop(ctx context.Context, key string, members ...any) (int64, error) {
	if len(members) == 0 {
		return 0, nil
	}

	return service.client.SRem(ctx, key, members...).Result()
}

// IncludesMany reports, for each member in order, whether the set at key
// holds it.
func (service *Service) IncludesMany(ctx context.Context, key string, members ...string) ([]bool, error) {
	return service.client.SMIsMember(ctx, key, members).Result()
}

// IncludesOne reports whether the set at key holds member.
func (service *Service) IncludesOne(ctx context.Context, key string, member any) (bool, error) {
	return service.client.SIsMember(ctx, key, member).Result()
}

// Delete removes keys. In cluster mode the keys must share a hash slot.
func (service *Service) Delete(ctx context.Context, keys ...string) error {
	if len(keys) == 0 {
		return nil
	}

	return service.client.Del(ctx, keys...).Err()
}
