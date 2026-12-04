package rmq

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
)

func TestConfirmPoolCapsOpenChannelsAndWaitsForOne(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		service := fakeBroker(t, nil)
		service.Config = &ModuleConfig{IdleConfirmChannels: 1, MaxConfirmChannels: 2}
		var opened atomic.Int32
		service.open = func() (IChannel, error) {
			opened.Add(1)
			return &confirmChannel{}, nil
		}
		take := func(ctx context.Context) (*confirmed, error) { return service.confirms.take(ctx, service) }
		first, err := take(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		second, err := take(t.Context())
		if err != nil {
			t.Fatal(err)
		}

		// A third caller waits within its context.
		bounded, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		if _, err = take(bounded); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("take() beyond the cap = %v, want the deadline", err)
		}

		waiting := make(chan *confirmed, 1)
		go func() {
			channel, _ := take(t.Context())
			waiting <- channel
		}()
		synctest.Wait()
		if len(waiting) != 0 || opened.Load() != 2 {
			t.Fatalf("opened %d channels; want the caller to wait at the cap of 2", opened.Load())
		}
		// A settled channel goes idle and to the waiting caller.
		service.confirms.give(first, nil, service.config().idleConfirmChannels())
		if got := <-waiting; got != first || opened.Load() != 2 {
			t.Fatalf("the waiting caller got a new channel (opened %d), want the freed one", opened.Load())
		}

		go func() {
			channel, _ := take(t.Context())
			waiting <- channel
		}()
		synctest.Wait()
		// A channel closed after a timeout frees its slot for a new one.
		service.confirms.give(second, context.DeadlineExceeded, service.config().idleConfirmChannels())
		if got := <-waiting; got == second || opened.Load() != 3 {
			t.Fatalf("opened %d channels, want a new one in the freed slot", opened.Load())
		}
	})
}

func TestConfirmPoolFreesTheSlotOfAFailedOpen(t *testing.T) {
	service := fakeBroker(t, nil)
	service.Config = &ModuleConfig{IdleConfirmChannels: 1, MaxConfirmChannels: 1}
	service.open = func() (IChannel, error) { return &plainChannel{}, nil }
	for range 2 {
		if _, err := service.confirms.take(t.Context(), service); !errors.Is(err, ErrConfirmUnsupported) {
			t.Fatalf("take() = %v, want ErrConfirmUnsupported, not a wait for a leaked slot", err)
		}
	}
}
