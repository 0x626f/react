package cipher

import (
	"bytes"
	"context"
	"encoding/base64"
	"errors"
	"maps"
	"runtime"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"golang.org/x/crypto/bcrypt"
)

// fastPasswordOptions keep unit tests quick; production defaults are
// asserted separately.
func fastPasswordOptions() PasswordOptions {
	return PasswordOptions{Time: 1, Memory: 64, Threads: 1}
}

func TestPasswordHasherHashesAndVerifies(t *testing.T) {
	hasher, err := newTestService(t).PasswordHasher(fastPasswordOptions())
	if err != nil {
		t.Fatal(err)
	}
	first, err := hasher.Hash(t.Context(), []byte("correct horse"))
	if err != nil {
		t.Fatal(err)
	}
	second, err := hasher.Hash(t.Context(), []byte("correct horse"))
	if err != nil {
		t.Fatal(err)
	}
	if first == second {
		t.Fatal("two hashes of one password share a salt")
	}
	if !strings.HasPrefix(first, "$argon2id$v=19$m=64,t=1,p=1$") {
		t.Fatalf("hash = %q, want a PHC argon2id string", first)
	}
	if err = hasher.Verify(t.Context(), []byte("correct horse"), first); err != nil {
		t.Fatal(err)
	}
	if err = hasher.Verify(t.Context(), []byte("wrong"), first); !errors.Is(err, ErrPasswordMismatch) {
		t.Fatalf("wrong password error = %v", err)
	}
	if hasher.NeedsRehash(first) {
		t.Fatal("a fresh hash needs a rehash")
	}
}

func TestPasswordHasherVerifiesAFixedHash(t *testing.T) {
	hasher, err := newTestService(t).PasswordHasher(fastPasswordOptions())
	if err != nil {
		t.Fatal(err)
	}
	// Pinned output of argon2.IDKey for "password" with salt "somesalt".
	const encoded = "$argon2id$v=19$m=64,t=1,p=1$c29tZXNhbHQ$cpx6VEQbwTVZvcpxNIxOVUWZ5xnAipUmAe1cg2GMG70"
	if err = hasher.Verify(t.Context(), []byte("password"), encoded); err != nil {
		t.Fatalf("fixed hash no longer verifies: %v", err)
	}
}

func TestPasswordHasherRejectsMalformedAndOverCapHashes(t *testing.T) {
	hasher, err := newTestService(t).PasswordHasher(fastPasswordOptions())
	if err != nil {
		t.Fatal(err)
	}
	valid, err := hasher.Hash(t.Context(), []byte("password"))
	if err != nil {
		t.Fatal(err)
	}
	tests := map[string]string{
		"empty":         "",
		"wrong scheme":  "$argon2i$v=19$m=64,t=1,p=1$c29tZXNhbHQ$dgrzYUjxQBYVsxhVzEnJ4UgBTA4PIT8ZKvHlRKnJxKE",
		"wrong version": strings.Replace(valid, "v=19", "v=16", 1),
		"extra field":   valid + "$extra",
		"bad cost":      strings.Replace(valid, "m=64", "m=abc", 1),
		"zero time":     strings.Replace(valid, "t=1", "t=0", 1),
		"over time":     strings.Replace(valid, "t=1", "t=2", 1),
		"over memory":   strings.Replace(valid, "m=64", "m=128", 1),
		"over threads":  strings.Replace(strings.Replace(valid, "p=1", "p=2", 1), "m=64", "m=64", 1),
		"huge memory":   strings.Replace(valid, "m=64", "m=4294967295", 1),
		"short salt":    "$argon2id$v=19$m=64,t=1,p=1$YQ$dgrzYUjxQBYVsxhVzEnJ4UgBTA4PIT8ZKvHlRKnJxKE",
		"bad base64":    "$argon2id$v=19$m=64,t=1,p=1$!!!$dgrzYUjxQBYVsxhVzEnJ4UgBTA4PIT8ZKvHlRKnJxKE",
	}
	for _, name := range slices.Sorted(maps.Keys(tests)) {
		encoded := tests[name]
		t.Run(name, func(t *testing.T) {
			if err := hasher.Verify(t.Context(), []byte("password"), encoded); !errors.Is(
				err,
				ErrInvalidPasswordHash,
			) {
				t.Fatalf("Verify error = %v, want ErrInvalidPasswordHash", err)
			}
		})
	}

	raised := fastPasswordOptions()
	raised.MaxTime = 2
	permissive, err := newTestService(t).PasswordHasher(raised)
	if err != nil {
		t.Fatal(err)
	}
	stronger := strings.Replace(valid, "t=1", "t=2", 1)
	if err = permissive.Verify(t.Context(), []byte("password"), stronger); !errors.Is(err, ErrPasswordMismatch) {
		t.Fatalf("raised cap should reach the comparison, error = %v", err)
	}
}

func TestPasswordHasherAcceptsBcryptAndFlagsItForRehash(t *testing.T) {
	hasher, err := newTestService(t).PasswordHasher(fastPasswordOptions())
	if err != nil {
		t.Fatal(err)
	}
	legacy, err := bcrypt.GenerateFromPassword([]byte("password"), bcrypt.MinCost)
	if err != nil {
		t.Fatal(err)
	}
	if err = hasher.Verify(t.Context(), []byte("password"), string(legacy)); err != nil {
		t.Fatal(err)
	}
	if err = hasher.Verify(t.Context(), []byte("other"), string(legacy)); !errors.Is(err, ErrPasswordMismatch) {
		t.Fatalf("wrong bcrypt password error = %v", err)
	}
	if err = hasher.Verify(t.Context(), []byte("password"), "$2a$10$short"); !errors.Is(err, ErrInvalidPasswordHash) {
		t.Fatalf("malformed bcrypt error = %v", err)
	}
	if !hasher.NeedsRehash(string(legacy)) {
		t.Fatal("a bcrypt hash must be flagged for rehash")
	}
}

func TestPasswordHasherFlagsWeakerHashesForRehash(t *testing.T) {
	weak, err := newTestService(t).PasswordHasher(fastPasswordOptions())
	if err != nil {
		t.Fatal(err)
	}
	stored, err := weak.Hash(t.Context(), []byte("password"))
	if err != nil {
		t.Fatal(err)
	}
	stronger := fastPasswordOptions()
	stronger.Time = 2
	current, err := newTestService(t).PasswordHasher(stronger)
	if err != nil {
		t.Fatal(err)
	}
	if !current.NeedsRehash(stored) {
		t.Fatal("a hash below the configured cost must be flagged")
	}
	if !current.NeedsRehash("garbage") {
		t.Fatal("an unparsable hash must be flagged")
	}
}

func TestPasswordHasherAppliesDocumentedDefaults(t *testing.T) {
	hasher, err := newTestService(t).PasswordHasher(PasswordOptions{})
	if err != nil {
		t.Fatal(err)
	}
	want := PasswordOptions{
		Time:       3,
		Memory:     64 * 1024,
		Threads:    4,
		SaltLength: 16,
		KeyLength:  32,
		MaxTime:    3,
		MaxMemory:  64 * 1024,
		MaxThreads: 4,
		// The length caps follow the configured lengths.
		MaxSaltLength: 16,
		MaxKeyLength:  32,
		MaxBcryptCost: 12,
		MaxConcurrent: runtime.GOMAXPROCS(0),
	}
	if hasher.options != want {
		t.Fatalf("defaults = %+v, want %+v", hasher.options, want)
	}
}

func TestPasswordHasherValidatesOptions(t *testing.T) {
	tests := map[string]PasswordOptions{
		"memory per thread": {Memory: 8, Threads: 2},
		"short salt":        {SaltLength: 4},
		"short key":         {KeyLength: 8},
		"cap below time":    {Time: 3, MaxTime: 2},
		"cap below memory":  {MaxMemory: 1},
		"cap below salt":    {SaltLength: 32, MaxSaltLength: 16},
		"cap below key":     {KeyLength: 64, MaxKeyLength: 32},
		"bcrypt cap low":    {MaxBcryptCost: 3},
		"bcrypt cap high":   {MaxBcryptCost: 32},
		"negative workers":  {MaxConcurrent: -1},
	}
	for _, name := range slices.Sorted(maps.Keys(tests)) {
		options := tests[name]
		t.Run(name, func(t *testing.T) {
			if _, err := newTestService(t).PasswordHasher(options); !errors.Is(err, ErrInvalidPasswordOptions) {
				t.Fatalf("error = %v, want ErrInvalidPasswordOptions", err)
			}
		})
	}
}

func TestPasswordHasherHonorsCancelledContext(t *testing.T) {
	hasher, err := newTestService(t).PasswordHasher(fastPasswordOptions())
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err = hasher.Hash(ctx, []byte("password")); !errors.Is(err, context.Canceled) {
		t.Fatalf("Hash error = %v", err)
	}
	if err = hasher.Verify(ctx, []byte("password"), "x"); !errors.Is(err, context.Canceled) {
		t.Fatalf("Verify error = %v", err)
	}
}

func TestPasswordHasherRejectsOverCapBcryptCost(t *testing.T) {
	hasher, err := newTestService(t).PasswordHasher(fastPasswordOptions())
	if err != nil {
		t.Fatal(err)
	}
	legacy, err := bcrypt.GenerateFromPassword([]byte("password"), bcrypt.MinCost)
	if err != nil {
		t.Fatal(err)
	}
	// Raising the cost field alone is enough: the cap must reject the hash
	// before bcrypt spends 2^31 rounds on it.
	expensive := strings.Replace(string(legacy), "$04$", "$31$", 1)
	if err = hasher.Verify(t.Context(), []byte("password"), expensive); !errors.Is(err, ErrInvalidPasswordHash) {
		t.Fatalf("over-cap bcrypt error = %v, want ErrInvalidPasswordHash", err)
	}

	raised := fastPasswordOptions()
	raised.MaxBcryptCost = 31
	permissive, err := newTestService(t).PasswordHasher(raised)
	if err != nil {
		t.Fatal(err)
	}
	if err = permissive.Verify(t.Context(), []byte("password"), string(legacy)); err != nil {
		t.Fatalf("within-cap bcrypt error = %v", err)
	}
}

func TestPasswordHasherRejectsOverCapSaltAndKeyLengths(t *testing.T) {
	hasher, err := newTestService(t).PasswordHasher(fastPasswordOptions())
	if err != nil {
		t.Fatal(err)
	}
	salt := base64.RawStdEncoding.EncodeToString(bytes.Repeat([]byte{1}, 16))
	key := base64.RawStdEncoding.EncodeToString(bytes.Repeat([]byte{2}, 32))
	longSalt := base64.RawStdEncoding.EncodeToString(bytes.Repeat([]byte{1}, 17))
	longKey := base64.RawStdEncoding.EncodeToString(bytes.Repeat([]byte{2}, 1<<20))
	for _, test := range []struct {
		name    string
		encoded string
	}{
		{"long salt", "$argon2id$v=19$m=64,t=1,p=1$" + longSalt + "$" + key},
		{"long key", "$argon2id$v=19$m=64,t=1,p=1$" + salt + "$" + longKey},
	} {
		if err = hasher.Verify(t.Context(), []byte("password"), test.encoded); !errors.Is(
			err,
			ErrInvalidPasswordHash,
		) {
			t.Fatalf("%s: error = %v, want ErrInvalidPasswordHash", test.name, err)
		}
	}
}

func TestPasswordHasherRefusesAnUnbuiltHasher(t *testing.T) {
	for _, test := range []struct {
		name   string
		hasher *PasswordHasher
	}{
		{"zero value", &PasswordHasher{}},
		{"nil", nil},
	} {
		t.Run(test.name, func(t *testing.T) {
			if _, err := test.hasher.Hash(t.Context(), []byte("password")); !errors.Is(
				err,
				ErrInvalidPasswordOptions,
			) {
				t.Fatalf("Hash error = %v, want ErrInvalidPasswordOptions", err)
			}
			if err := test.hasher.Verify(t.Context(), []byte("password"), "x"); !errors.Is(
				err,
				ErrInvalidPasswordOptions,
			) {
				t.Fatalf("Verify error = %v, want ErrInvalidPasswordOptions", err)
			}
			if test.hasher.NeedsRehash("garbage") {
				t.Fatal("NeedsRehash = true, want false")
			}
		})
	}
}

func TestPasswordHasherWaitsForAFreeDerivationSlot(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		options := fastPasswordOptions()
		options.MaxConcurrent = 2
		hasher, err := newTestService(t).PasswordHasher(options)
		if err != nil {
			t.Fatal(err)
		}
		// Occupy every slot, as two running derivations would.
		for range options.MaxConcurrent {
			if err = hasher.acquire(t.Context()); err != nil {
				t.Fatal(err)
			}
		}
		const callers = 3
		results := make(chan error, callers)
		for range callers {
			go func() {
				_, err := hasher.Hash(t.Context(), []byte("password"))
				results <- err
			}()
		}
		synctest.Wait()
		if len(results) != 0 {
			t.Fatalf("%d derivations ran while every slot was taken, want 0", len(results))
		}

		hasher.release()
		synctest.Wait()
		for range callers {
			if err = <-results; err != nil {
				t.Fatal(err)
			}
		}
		if got := len(hasher.slots); got != options.MaxConcurrent-1 {
			t.Fatalf("taken slots = %d, want %d", got, options.MaxConcurrent-1)
		}
	})
}

func TestPasswordHasherReleasesEverySlotUnderConcurrentCalls(t *testing.T) {
	options := fastPasswordOptions()
	options.MaxConcurrent = 2
	hasher, err := newTestService(t).PasswordHasher(options)
	if err != nil {
		t.Fatal(err)
	}
	encoded, err := hasher.Hash(t.Context(), []byte("password"))
	if err != nil {
		t.Fatal(err)
	}
	var group sync.WaitGroup
	for index := range 16 {
		group.Go(func() {
			// Half the calls fail, so a mismatch must release its slot too.
			password, want := []byte("password"), error(nil)
			if index%2 == 1 {
				password, want = []byte("wrong"), ErrPasswordMismatch
			}
			if err := hasher.Verify(t.Context(), password, encoded); !errors.Is(err, want) {
				t.Errorf("Verify error = %v, want %v", err, want)
			}
		})
	}
	group.Wait()
	if got := len(hasher.slots); got != 0 {
		t.Fatalf("taken slots after the calls = %d, want 0", got)
	}
}

func TestPasswordHasherReturnsBusyWhenTheContextEndsWhileWaiting(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		options := fastPasswordOptions()
		options.MaxConcurrent = 1
		hasher, err := newTestService(t).PasswordHasher(options)
		if err != nil {
			t.Fatal(err)
		}
		argon2Hash, err := hasher.Hash(t.Context(), []byte("password"))
		if err != nil {
			t.Fatal(err)
		}
		bcryptHash, err := bcrypt.GenerateFromPassword([]byte("password"), bcrypt.MinCost)
		if err != nil {
			t.Fatal(err)
		}
		if err = hasher.acquire(t.Context()); err != nil {
			t.Fatal(err)
		}
		defer hasher.release()

		for _, test := range []struct {
			name string
			call func(ctx context.Context) error
		}{
			{"hash", func(ctx context.Context) error {
				_, err := hasher.Hash(ctx, []byte("password"))
				return err
			}},
			{"verify argon2id", func(ctx context.Context) error {
				return hasher.Verify(ctx, []byte("password"), argon2Hash)
			}},
			{"verify bcrypt", func(ctx context.Context) error {
				return hasher.Verify(ctx, []byte("password"), string(bcryptHash))
			}},
		} {
			ctx, cancel := context.WithTimeout(t.Context(), time.Second)
			err := test.call(ctx)
			cancel()
			if !errors.Is(err, ErrPasswordHasherBusy) || !errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf(
					"%s: error = %v, want ErrPasswordHasherBusy and context.DeadlineExceeded",
					test.name,
					err,
				)
			}
		}
	})
}
