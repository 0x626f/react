package redis

import (
	"context"
	"time"

	"github.com/0x626f/gioc"
	"github.com/0x626f/react"
	"github.com/0x626f/react/application/lease"
	goredis "github.com/redis/go-redis/v9"
)

// LeaseStore keeps leases as Redis hashes (applicationId, service,
// applicationTag, since) that expire unless refreshed. It implements
// lease.ILeaseStore.
type LeaseStore struct {
	client goredis.Cmdable
}

var _ lease.ILeaseStore = (*LeaseStore)(nil)

// LeaseStoreInjections are the dependencies of a LeaseStore: the Redis service
// whose client it uses.
var LeaseStoreInjections = gioc.Inject(ServiceToken)

// Leases provides a LeaseStore as react.LeaseStoreToken, so lease.Register keeps
// its leases in Redis.
var Leases = Feature{
	name: "leases",
	providers: func() []gioc.IProvider {
		return []gioc.IProvider{gioc.FactoryProvider(react.LeaseStoreToken, gioc.NewFactory(LeaseStoreInjections, gioc.Singleton, func(injections gioc.Injections) (lease.ILeaseStore, error) {
			store, err := NewLeaseStore(injections)
			if store == nil {
				return nil, err
			}
			return store, err
		}), true)}
	},
}

// NewLeaseStore keeps leases through the Redis service's client; without
// Redis it returns a nil store.
func NewLeaseStore(injections gioc.Injections) (*LeaseStore, error) {
	injections.Require(LeaseStoreInjections...)
	service, _ := gioc.Resolve[*Service](ServiceToken, injections)
	if service == nil || service.Client() == nil {
		// Without Redis there is no shared store: the registry guards nothing.
		return nil, nil
	}
	return &LeaseStore{client: service.Client()}, nil
}

// takeLease creates the lease or extends this instance's own; it returns 0
// when another instance holds it.
var takeLease = goredis.NewScript(`
local id = redis.call('HGET', KEYS[1], 'applicationId')
if id and id ~= ARGV[1] then return 0 end
if not id then redis.call('HSET', KEYS[1], 'applicationId', ARGV[1], 'service', ARGV[2], 'since', ARGV[4]) end
redis.call('HSET', KEYS[1], 'applicationTag', ARGV[3])
redis.call('PEXPIRE', KEYS[1], ARGV[5])
return 1`)

// dropLease deletes the lease only while the given instance holds it.
var dropLease = goredis.NewScript(`
if redis.call('HGET', KEYS[1], 'applicationId') == ARGV[1] then return redis.call('DEL', KEYS[1]) end
return 0`)

func (store *LeaseStore) Take(ctx context.Context, key string, holder lease.Holder, ttl time.Duration) (bool, error) {
	result, err := takeLease.Run(ctx, store.client, []string{key}, holder.ApplicationID, holder.Service, holder.ApplicationTag, holder.Since.UTC().Format(time.RFC3339), ttl.Milliseconds()).Int()
	return result == 1, err
}

func (store *LeaseStore) Holder(ctx context.Context, key string) (lease.Holder, bool, error) {
	fields, err := store.client.HGetAll(ctx, key).Result()
	if err != nil || fields["applicationId"] == "" {
		return lease.Holder{}, false, err
	}
	holder := lease.Holder{Service: fields["service"], ApplicationID: fields["applicationId"], ApplicationTag: fields["applicationTag"]}
	holder.Since, _ = time.Parse(time.RFC3339, fields["since"])
	return holder, true, nil
}

func (store *LeaseStore) Drop(ctx context.Context, key, applicationID string) (bool, error) {
	removed, err := dropLease.Run(ctx, store.client, []string{key}, applicationID).Int()
	return removed == 1, err
}
