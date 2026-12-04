package cipher

import (
	"cmp"
	"context"
	"crypto/rand"
	"crypto/subtle"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"runtime"
	"strconv"
	"strings"

	"golang.org/x/crypto/argon2"
	"golang.org/x/crypto/bcrypt"
)

// Argon2id defaults follow RFC 9106 section 4 (second recommended option).
const (
	defaultPasswordTime    uint32 = 3
	defaultPasswordMemory  uint32 = 64 * 1024
	defaultPasswordThreads uint8  = 4
	defaultPasswordSalt           = 16
	defaultPasswordKey     uint32 = 32
	defaultMaxBcryptCost          = 12

	minPasswordSalt = 8
	minPasswordKey  = 16
)

// PasswordOptions configure a PasswordHasher. A zero field selects its
// default.
type PasswordOptions struct {
	// Time is the argon2id pass count. Default 3.
	Time uint32
	// Memory is the argon2id memory cost in KiB. Default 65536 (64 MiB).
	Memory uint32
	// Threads is the argon2id parallelism. Default 4.
	Threads uint8
	// SaltLength is the random salt size in bytes. Default 16, minimum 8.
	SaltLength int
	// KeyLength is the derived key size in bytes. Default 32, minimum 16.
	KeyLength uint32
	// MaxTime, MaxMemory, MaxThreads, MaxSaltLength and MaxKeyLength cap the
	// cost a stored argon2id hash may ask Verify to spend, because its
	// parameters come from untrusted storage. Each defaults to the value
	// configured above; raise one to keep verifying hashes created under
	// stronger settings.
	MaxTime       uint32
	MaxMemory     uint32
	MaxThreads    uint8
	MaxSaltLength int
	MaxKeyLength  uint32
	// MaxBcryptCost caps the cost of a stored bcrypt hash, for the same
	// reason: each step doubles the work. Default 12, at most 31.
	MaxBcryptCost int
	// MaxConcurrent bounds how many derivations (Hash, and the argon2id or
	// bcrypt work of Verify) one PasswordHasher runs at once; the others wait
	// for a slot until their context ends. It bounds peak memory to about
	// MaxConcurrent × MaxMemory KiB, which an unbounded burst of logins would
	// otherwise multiply until the process runs out of memory. Default
	// runtime.GOMAXPROCS(0) at construction: the derivations are CPU bound, so
	// more of them at once adds memory and latency but no throughput. Must
	// not be negative.
	MaxConcurrent int
}

// PasswordHasher hashes passwords with argon2id into PHC strings and verifies
// them, also accepting bcrypt hashes so existing credentials keep working. It
// is immutable and safe for concurrent use; at most MaxConcurrent derivations
// run at once. Get it from Service.PasswordHasher: a zero PasswordHasher has no
// settings, and its methods return ErrInvalidPasswordOptions.
type PasswordHasher struct {
	options PasswordOptions
	// slots holds one token per running derivation; its capacity is
	// options.MaxConcurrent.
	slots chan struct{}
}

// PasswordHasher returns a PasswordHasher for options, with the defaults
// applied to every zero field. Unlike the other accessors it takes
// configuration, because the argon2id cost is a deployment choice; build it
// once and share it. Invalid options return an error wrapping
// ErrInvalidPasswordOptions.
func (*Service) PasswordHasher(options PasswordOptions) (*PasswordHasher, error) {
	options.Time = cmp.Or(options.Time, defaultPasswordTime)
	options.Memory = cmp.Or(options.Memory, defaultPasswordMemory)
	options.Threads = cmp.Or(options.Threads, defaultPasswordThreads)
	options.SaltLength = cmp.Or(options.SaltLength, defaultPasswordSalt)
	options.KeyLength = cmp.Or(options.KeyLength, defaultPasswordKey)
	options.MaxTime = cmp.Or(options.MaxTime, options.Time)
	options.MaxMemory = cmp.Or(options.MaxMemory, options.Memory)
	options.MaxThreads = cmp.Or(options.MaxThreads, options.Threads)
	options.MaxSaltLength = cmp.Or(options.MaxSaltLength, options.SaltLength)
	options.MaxKeyLength = cmp.Or(options.MaxKeyLength, options.KeyLength)
	options.MaxBcryptCost = cmp.Or(options.MaxBcryptCost, defaultMaxBcryptCost)
	options.MaxConcurrent = cmp.Or(options.MaxConcurrent, runtime.GOMAXPROCS(0))

	var problems []error
	if options.Memory < 8*uint32(options.Threads) {
		problems = append(problems, errors.New("memory must be at least 8 KiB per thread"))
	}
	if options.SaltLength < minPasswordSalt {
		problems = append(problems, fmt.Errorf("salt length must be at least %d bytes", minPasswordSalt))
	}
	if options.KeyLength < minPasswordKey {
		problems = append(problems, fmt.Errorf("key length must be at least %d bytes", minPasswordKey))
	}
	if options.MaxTime < options.Time ||
		options.MaxMemory < options.Memory ||
		options.MaxThreads < options.Threads ||
		options.MaxSaltLength < options.SaltLength ||
		options.MaxKeyLength < options.KeyLength {
		problems = append(problems, errors.New("caps must not be below the configured cost"))
	}
	if options.MaxBcryptCost < bcrypt.MinCost || options.MaxBcryptCost > bcrypt.MaxCost {
		problems = append(problems, fmt.Errorf(
			"bcrypt cost cap must be between %d and %d",
			bcrypt.MinCost,
			bcrypt.MaxCost,
		))
	}
	if options.MaxConcurrent < 0 {
		problems = append(problems, errors.New("concurrency cap must not be negative"))
	}
	if len(problems) > 0 {
		return nil, fmt.Errorf("%w: %w", ErrInvalidPasswordOptions, errors.Join(problems...))
	}
	return &PasswordHasher{
		options: options,
		slots:   make(chan struct{}, options.MaxConcurrent),
	}, nil
}

// Hash returns the argon2id PHC string of password under a fresh random salt.
// It waits for one of the MaxConcurrent derivation slots; when ctx ends first
// it returns an error wrapping ErrPasswordHasherBusy and the context's cause.
// The derivation runs to completion once started.
func (hasher *PasswordHasher) Hash(ctx context.Context, password []byte) (string, error) {
	if err := hasher.usable(ctx); err != nil {
		return "", err
	}
	salt := make([]byte, hasher.options.SaltLength)
	if _, err := io.ReadFull(rand.Reader, salt); err != nil {
		return "", fmt.Errorf("cipher: generate salt: %w", err)
	}
	parameters := argon2Parameters{
		time:    hasher.options.Time,
		memory:  hasher.options.Memory,
		threads: hasher.options.Threads,
		salt:    salt,
	}
	if err := hasher.acquire(ctx); err != nil {
		return "", err
	}
	defer hasher.release()
	parameters.key = argon2.IDKey(
		password,
		salt,
		parameters.time,
		parameters.memory,
		parameters.threads,
		hasher.options.KeyLength,
	)
	return parameters.encode(), nil
}

// Verify checks password against an argon2id PHC string or a bcrypt hash. It
// returns ErrPasswordMismatch for a wrong password and ErrInvalidPasswordHash
// for a malformed, unsupported or over-cap hash. A well-formed hash waits for
// a derivation slot as Hash does, returning an error wrapping
// ErrPasswordHasherBusy when ctx ends first.
func (hasher *PasswordHasher) Verify(
	ctx context.Context,
	password []byte,
	encoded string,
) error {
	if err := hasher.usable(ctx); err != nil {
		return err
	}
	if isBcrypt(encoded) {
		cost, err := bcrypt.Cost([]byte(encoded))
		if err != nil {
			return fmt.Errorf("%w: %v", ErrInvalidPasswordHash, err)
		}
		if cost > hasher.options.MaxBcryptCost {
			return fmt.Errorf("%w: bcrypt cost exceeds the configured cap", ErrInvalidPasswordHash)
		}
		if err = hasher.acquire(ctx); err != nil {
			return err
		}
		defer hasher.release()
		err = bcrypt.CompareHashAndPassword([]byte(encoded), password)
		switch {
		case err == nil:
			return nil
		case errors.Is(err, bcrypt.ErrMismatchedHashAndPassword):
			return ErrPasswordMismatch
		default:
			return fmt.Errorf("%w: %v", ErrInvalidPasswordHash, err)
		}
	}
	parameters, err := parseArgon2(encoded)
	if err != nil {
		return err
	}
	if parameters.time > hasher.options.MaxTime ||
		parameters.memory > hasher.options.MaxMemory ||
		parameters.threads > hasher.options.MaxThreads ||
		len(parameters.salt) > hasher.options.MaxSaltLength ||
		len(parameters.key) > int(hasher.options.MaxKeyLength) {
		return fmt.Errorf("%w: cost exceeds the configured caps", ErrInvalidPasswordHash)
	}
	if err = hasher.acquire(ctx); err != nil {
		return err
	}
	defer hasher.release()
	derived := argon2.IDKey(
		password,
		parameters.salt,
		parameters.time,
		parameters.memory,
		parameters.threads,
		uint32(len(parameters.key)), // #nosec G115 -- the key is a decoded argon2 hash, far below 4 GiB.
	)
	if subtle.ConstantTimeCompare(derived, parameters.key) != 1 {
		return ErrPasswordMismatch
	}
	return nil
}

// usable rejects a PasswordHasher that Service.PasswordHasher did not build, whose
// zero settings would make argon2 panic, and a cancelled context.
func (hasher *PasswordHasher) usable(ctx context.Context) error {
	if hasher == nil || hasher.options.Time == 0 {
		return fmt.Errorf("%w: get the hasher from Service.PasswordHasher", ErrInvalidPasswordOptions)
	}
	return cipherContext(ctx).Err()
}

// acquire waits for a derivation slot, or for ctx to end. A successful
// acquire is paired with release.
func (hasher *PasswordHasher) acquire(ctx context.Context) error {
	ctx = cipherContext(ctx)
	select {
	case hasher.slots <- struct{}{}:
		return nil
	case <-ctx.Done():
		return fmt.Errorf("%w: %w", ErrPasswordHasherBusy, context.Cause(ctx))
	}
}

// release frees the slot taken by acquire.
func (hasher *PasswordHasher) release() {
	<-hasher.slots
}

// NeedsRehash reports whether encoded should be replaced by a fresh Hash after
// a successful Verify: it is bcrypt, unparsable, or differs from the
// configured argon2id cost, salt or key length. A nil or zero PasswordHasher,
// which cannot hash, reports false.
func (hasher *PasswordHasher) NeedsRehash(encoded string) bool {
	if hasher == nil || hasher.options.Time == 0 {
		return false
	}
	parameters, err := parseArgon2(encoded)
	return err != nil ||
		parameters.time != hasher.options.Time ||
		parameters.memory != hasher.options.Memory ||
		parameters.threads != hasher.options.Threads ||
		len(parameters.salt) != hasher.options.SaltLength ||
		uint32(len(parameters.key)) != hasher.options.KeyLength // #nosec G115 -- the key is a decoded argon2 hash, far below 4 GiB.
}

func isBcrypt(encoded string) bool {
	return strings.HasPrefix(encoded, "$2a$") ||
		strings.HasPrefix(encoded, "$2b$") ||
		strings.HasPrefix(encoded, "$2y$")
}

type argon2Parameters struct {
	time    uint32
	memory  uint32
	threads uint8
	salt    []byte
	key     []byte
}

func (parameters argon2Parameters) encode() string {
	return fmt.Sprintf(
		"$argon2id$v=%d$m=%d,t=%d,p=%d$%s$%s",
		argon2.Version,
		parameters.memory,
		parameters.time,
		parameters.threads,
		base64.RawStdEncoding.EncodeToString(parameters.salt),
		base64.RawStdEncoding.EncodeToString(parameters.key),
	)
}

// parseArgon2 parses a PHC argon2id string. Every failure wraps
// ErrInvalidPasswordHash.
func parseArgon2(encoded string) (argon2Parameters, error) {
	invalid := func(reason string) (argon2Parameters, error) {
		return argon2Parameters{}, fmt.Errorf("%w: %s", ErrInvalidPasswordHash, reason)
	}
	parts := strings.Split(encoded, "$")
	if len(parts) != 6 || parts[0] != "" || parts[1] != "argon2id" {
		return invalid("not an argon2id hash")
	}
	version, found := strings.CutPrefix(parts[2], "v=")
	if !found || version != strconv.Itoa(argon2.Version) {
		return invalid("unsupported argon2 version")
	}
	var parameters argon2Parameters
	fields := strings.Split(parts[3], ",")
	if len(fields) != 3 {
		return invalid("malformed cost parameters")
	}
	memory, memoryErr := parseCostField(fields[0], "m=", 32)
	time, timeErr := parseCostField(fields[1], "t=", 32)
	threads, threadsErr := parseCostField(fields[2], "p=", 8)
	if err := errors.Join(memoryErr, timeErr, threadsErr); err != nil {
		return invalid("malformed cost parameters")
	}
	if memory == 0 || time == 0 || threads == 0 || memory < 8*threads {
		return invalid("cost parameters out of range")
	}
	// #nosec G115 -- parseCostField bounds memory and time to 32 bits and threads to 8.
	parameters.memory, parameters.time, parameters.threads =
		uint32(memory), uint32(time), uint8(threads)

	var saltErr, keyErr error
	parameters.salt, saltErr = base64.RawStdEncoding.DecodeString(parts[4])
	parameters.key, keyErr = base64.RawStdEncoding.DecodeString(parts[5])
	if saltErr != nil || keyErr != nil ||
		len(parameters.salt) < minPasswordSalt || len(parameters.key) < minPasswordKey {
		return invalid("malformed salt or key")
	}
	return parameters, nil
}

func parseCostField(field, prefix string, bits int) (uint64, error) {
	value, found := strings.CutPrefix(field, prefix)
	if !found {
		return 0, errors.New("missing prefix")
	}
	return strconv.ParseUint(value, 10, bits)
}
