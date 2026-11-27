package redis

import (
	"context"
	"time"

	"github.com/0x626f/react/application/lease"
	goredis "github.com/redis/go-redis/v9"
)

// LeaseStore keeps leases as Redis hashes (applicationId, service,
// applicationTag, since) that expire unless refreshed. It implements
// lease.Store.
type LeaseStore struct {
	client goredis.Cmdable
}

var _ lease.Store = (*LeaseStore)(nil)

// NewLeaseStore keeps leases through client, for example a *goredis.Client.
func NewLeaseStore(client goredis.Cmdable) *LeaseStore {
	return &LeaseStore{client: client}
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
