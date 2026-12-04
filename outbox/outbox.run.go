package outbox

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"strconv"
	"sync"
	"sync/atomic"
	"time"
)

var (
	// errStopped is the cause of a delivery Stop cancelled.
	errStopped = errors.New("outbox: service stopped")
	// errLeaseLost is the cause of a delivery whose record another owner holds.
	errLeaseLost = errors.New("outbox: lease lost during delivery")
	// errLeaseExpired is the cause of a delivery that reached its local lease
	// deadline.
	errLeaseExpired = errors.New("outbox: local lease deadline reached")
	// errDeliveryTimeout is the cause of a delivery that exceeded
	// Config.DeliveryTimeout.
	errDeliveryTimeout = errors.New("outbox: delivery timeout")
)

// processId is 128 random bits drawn once per process.
var processId = sync.OnceValue(func() string {
	var random [16]byte
	if _, err := rand.Read(random[:]); err != nil {
		panic(fmt.Sprintf("outbox: draw the process id: %v", err))
	}
	return hex.EncodeToString(random[:])
})

// ownerSequence counts claims in the process; it never resets, so no two
// claims, across services, Stop and Start, share an owner.
var ownerSequence atomic.Uint64

// nextOwner returns <process>:<sequence>.
func nextOwner() string {
	return processId() + ":" + strconv.FormatUint(ownerSequence.Add(1), 10)
}

// outboxRun is one Start..Stop of the service: its config snapshot and loops.
type outboxRun struct {
	settings     Config
	destinations []string
	// claimCtx ends the claim loop: Stop, or the end of the application.
	claimCtx context.Context
	// stopClaiming and stopPurging end the claim and purge loops.
	stopClaiming context.CancelFunc
	stopPurging  context.CancelFunc
	// deliveryCtx is the parent of every delivery; cancelling it with
	// errStopped makes deliveries release their records.
	deliveryCtx    context.Context
	cancelDelivery context.CancelCauseFunc
	// slots holds one token per idle worker.
	slots chan struct{}
	// loops waits for the claim and purge loops, deliveries for the workers.
	loops      sync.WaitGroup
	deliveries sync.WaitGroup
}

// Start reads the sink's destinations and starts the claim loop, the delivery
// workers and, unless Retention is negative, the purge loop. The loops run on
// contexts the service owns, not on the application's: ctx bounds the call
// only. Starting a running service does nothing. When an earlier Stop returned
// at its context, Start first waits for that run to end, so two runs never
// overlap; it returns the context's error if ctx ends first.
func (service *Service[Tx]) Start(ctx context.Context) error {
	service.mu.Lock()
	defer service.mu.Unlock()
	if service.run != nil {
		return nil
	}
	if err := service.awaitDraining(ctx); err != nil {
		return fmt.Errorf("outbox: the previous run is still settling: %w", err)
	}
	destinations, err := service.sink.Destinations(ctx)
	if err != nil {
		return fmt.Errorf("outbox: list destinations: %w", err)
	}
	owned := context.WithoutCancel(service.appCtx)
	run := &outboxRun{settings: *service.config.Load(), destinations: destinations}
	run.slots = make(chan struct{}, run.settings.Workers)
	for range run.settings.Workers {
		run.slots <- struct{}{}
	}
	var claimCtx, purgeCtx context.Context
	claimCtx, run.stopClaiming = context.WithCancel(owned)
	purgeCtx, run.stopPurging = context.WithCancel(owned)
	run.deliveryCtx, run.cancelDelivery = context.WithCancelCause(owned)
	// An interruption signal ends claiming but never cancels deliveries.
	endClaiming := context.AfterFunc(service.appCtx, run.stopClaiming)
	run.claimCtx = claimCtx
	run.loops.Go(func() {
		defer endClaiming()
		service.claimLoop(run)
	})
	if run.settings.retention() > 0 {
		run.loops.Go(func() { service.purgeLoop(purgeCtx, run) })
	}
	service.run = run
	return nil
}

// Stop ends claiming and purging, lets in-flight deliveries finish for up to
// ShutdownTimeout, cancels the rest and waits for them to settle, all bounded
// by ctx. When ctx ends first it returns its error, the unfinished records
// stay leased until they expire, and the run is kept as draining: a later Stop
// waits for it again and a later Start waits for it to end. Stopping a
// service that never started, or whose start failed, does nothing.
func (service *Service[Tx]) Stop(ctx context.Context) error {
	service.mu.Lock()
	defer service.mu.Unlock()
	run := service.run
	if run == nil {
		return service.awaitDraining(ctx)
	}
	service.run = nil
	run.stopClaiming()
	run.stopPurging()
	if err := wait(ctx, &run.loops); err != nil {
		run.cancelDelivery(errStopped)
		service.draining = run
		return err
	}
	if timeout := run.settings.ShutdownTimeout.Value(); timeout > 0 {
		graceful, cancel := context.WithTimeout(ctx, timeout)
		_ = wait(graceful, &run.deliveries)
		cancel()
	}
	run.cancelDelivery(errStopped)
	if err := wait(ctx, &run.deliveries); err != nil {
		service.draining = run
		return err
	}
	return nil
}

// awaitDraining waits, bounded by ctx, for the loops and deliveries of the run
// an earlier Stop left draining, and forgets it once they ended. The caller
// holds mu.
func (service *Service[Tx]) awaitDraining(ctx context.Context) error {
	run := service.draining
	if run == nil {
		return nil
	}
	if err := wait(ctx, &run.loops); err != nil {
		return err
	}
	if err := wait(ctx, &run.deliveries); err != nil {
		return err
	}
	service.draining = nil
	return nil
}

// wait blocks until group is done or ctx ends, and returns the context's
// error in the second case.
func wait(ctx context.Context, group *sync.WaitGroup) error {
	done := make(chan struct{})
	go func() {
		group.Wait()
		close(done)
	}()
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return context.Cause(ctx)
	}
}

// claimLoop claims records for idle workers until its context ends: at most
// min(ClaimBatch, idle workers) per call, so a claimed record never waits.
func (service *Service[Tx]) claimLoop(run *outboxRun) {
	for run.claimCtx.Err() == nil {
		taken := service.takeSlots(run)
		if taken == 0 {
			return
		}
		claimedAt := time.Now()
		var records []Record
		var err error
		if len(run.destinations) > 0 {
			records, err = service.store.Claim(run.claimCtx, Claim{
				Owner:         nextOwner(),
				Destinations:  run.destinations,
				Limit:         taken,
				LeaseDuration: run.settings.LeaseDuration.Value(),
			})
		}
		// A store that returns more than the limit breaks its contract: release
		// the extra records at once instead of leaving them leased.
		if len(records) > taken {
			service.logWarning("claim returned %d records for a limit of %d; releasing the extra ones", len(records), taken)
			service.releaseExtra(run, records[taken:])
			records = records[:taken]
		}
		// Dispatch what the store returned even when claiming just ended: the
		// delivery releases a record it cannot deliver.
		for range taken - len(records) {
			run.slots <- struct{}{}
		}
		for _, record := range records {
			run.deliveries.Go(func() {
				defer func() { run.slots <- struct{}{} }()
				service.deliver(run, record, claimedAt)
			})
		}
		switch {
		case err != nil && run.claimCtx.Err() == nil:
			service.logError("claim failed: %s", err)
		case len(records) > 0:
			continue
		}
		if sleep(run.claimCtx, run.settings.PollInterval.Value()) != nil {
			return
		}
	}
}

// releaseExtra returns records a claim returned past its limit to the store
// with no delay and their attributes unchanged.
func (service *Service[Tx]) releaseExtra(run *outboxRun, records []Record) {
	for _, record := range records {
		ctx, cancel := context.WithTimeout(run.deliveryCtx, run.settings.LeaseDuration.Value())
		err := service.store.Release(ctx, record.MessageId, record.Owner, 0, record.Attributes)
		cancel()
		if err != nil && !errors.Is(err, ErrLeaseLost) {
			service.logError("release of an extra claimed record %s failed: %s", record.MessageId, err)
		}
	}
}

// takeSlots waits for an idle worker and takes it with the other idle ones, up
// to ClaimBatch. It returns 0 when the claim context ends first.
func (service *Service[Tx]) takeSlots(run *outboxRun) int {
	select {
	case <-run.slots:
	case <-run.claimCtx.Done():
		return 0
	}
	taken := 1
	for taken < run.settings.ClaimBatch {
		select {
		case <-run.slots:
			taken++
		default:
			return taken
		}
	}
	return taken
}

// purgeLoop deletes settled records older than the retention. A full batch
// continues at once; a partial batch or an error waits the purge interval.
func (service *Service[Tx]) purgeLoop(ctx context.Context, run *outboxRun) {
	retention, batch := run.settings.retention(), run.settings.purgeBatch()
	for ctx.Err() == nil {
		purged, err := service.store.Purge(ctx, retention, batch)
		switch {
		case err != nil && ctx.Err() == nil:
			service.logError("purge failed: %s", err)
		case err == nil && purged >= batch:
			continue
		}
		if sleep(ctx, run.settings.purgeInterval()) != nil {
			return
		}
	}
}

// sleep waits for duration or until ctx ends, whose error it returns.
func sleep(ctx context.Context, duration time.Duration) error {
	timer := time.NewTimer(duration)
	defer timer.Stop()
	select {
	case <-timer.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
