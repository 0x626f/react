package lease

import (
	"context"
	"fmt"
	"time"

	"github.com/0x626f/gioc"
)

// ConfigToken resolves the registry's *Configuration. The application
// provides it, with ProvideConfig or a config.Provider projection of its
// loaded configuration; Register fails composition without it.
const ConfigToken gioc.Token = "LeaseConfiguration"

// Holder identifies the instance holding a resource, and the lease's fencing
// token.
type Holder struct {
	Service        string    `json:"service"`
	ApplicationID  string    `json:"applicationId"`
	ApplicationTag string    `json:"applicationTag,omitempty"`
	Since          time.Time `json:"since"`
	// Fence is the lease's fencing token, issued by the store. Every new lease
	// of a key gets a Fence greater than every one issued for that key before;
	// extending a lease keeps it. A holder sends it with each write on the
	// resource, and the downstream system rejects a write whose Fence is lower
	// than the highest it has accepted for the resource, so an instance that
	// lost its lease without noticing (a long pause, a partition) cannot
	// overwrite its successor's work.
	Fence uint64 `json:"fence,omitempty"`
}

// IStore keeps leases shared by every instance of a service, for example in
// Redis. Each call is atomic.
type IStore interface {
	// Take creates the lease of key for holder, or extends holder's own, so it
	// expires after ttl, and returns the lease as stored. A new lease records
	// holder as it is given (Since included) with a new Fence: greater than
	// every Fence the store issued for key before, from a per-key counter that
	// outlives the lease (it is never reset when a lease expires or is
	// dropped; in Redis, INCR on a key without a TTL). An existing lease of
	// the same ApplicationID keeps its Since and Fence and takes holder's
	// ApplicationTag. The Fence of holder is ignored. Take reports false,
	// without changing anything, when another ApplicationID holds key. On a
	// non-nil error the result is false and means nothing: callers check err
	// first.
	Take(ctx context.Context, key string, holder Holder, ttl time.Duration) (Holder, bool, error)
	// Holder reads who holds key, with the lease's Fence; found is false when
	// nobody does.
	Holder(ctx context.Context, key string) (holder Holder, found bool, err error)
	// Drop deletes the lease of key only while applicationID holds it and
	// reports whether it was deleted. It keeps the key's Fence counter.
	Drop(ctx context.Context, key, applicationID string) (bool, error)
}

// ConflictError reports a resource another instance of the service holds.
type ConflictError[S comparable] struct {
	Scope  S
	Key    string
	Holder Holder
}

// Error names the resource and, when known, the instance that holds it.
func (err *ConflictError[S]) Error() string {
	if err.Holder.ApplicationID == "" {
		return fmt.Sprintf("lease: %s was taken by another instance", err.Key)
	}
	return fmt.Sprintf("lease: %s is already held by %s %s", err.Key, err.Holder.Service, err.Holder.ApplicationID)
}
