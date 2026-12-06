package outbox

import (
	"context"
	"errors"
	"fmt"
	"time"
)

// backoff is the delay before the retry that follows the attempt-th failed or
// lost attempt (attempt ≥ 1): Delay × 2^(attempt−1), capped at MaxDelay. With
// MaxDelay zero it stays Delay.
func (retry Retry) backoff(attempt int) time.Duration {
	delay, limit := retry.Delay.Value(), retry.MaxDelay.Value()
	if limit == 0 {
		return delay
	}
	for range attempt - 1 {
		if delay > limit/2 {
			return limit
		}
		delay *= 2
	}
	return min(delay, limit)
}

// deliveryLease is the local view of the lease of one claimed record: the
// deadline the worker measures on its own monotonic clock.
type deliveryLease struct {
	deadline time.Time
}

// deliver delivers one claimed record and settles it. claimedAt is the time
// the claim was requested, which bounds the lease from below.
func (service *Service[Tx]) deliver(run *outboxRun, record Record, claimedAt time.Time) {
	settings := &run.settings
	lease := &deliveryLease{deadline: claimedAt.Add(settings.LeaseDuration.Value() - settings.LeaseMargin.Value())}
	attributes := record.Attributes
	attempts := attributes.Attempts()
	// A claim that took the whole local lease delivers nothing. Its record is
	// handed back at once, fenced on the owner, rather than left to expire:
	// an expiry would count as a lost attempt although none was made.
	deadline := lease.deadline
	late := !time.Now().Before(deadline)
	if late {
		deadline = time.Now().Add(settings.LeaseDuration.Value())
	}

	if record.Takeover {
		// The previous owner lost the record: count that attempt first,
		// whatever the policy, and persist the count with at least the
		// Retry.Delay backoff before delivering, so a message that crashes
		// the process slows down and reaches the budget.
		attempts++
		attributes = attributes.withAttempts(attempts)
		if budgetReached(settings.Retry, attempts) {
			service.settle(run, record, deadline, func(ctx context.Context) error {
				return service.store.Fail(ctx, record.MessageId, record.Owner, Failure{Reason: "lease expired"})
			})
			return
		}
		delay := settings.Retry.backoff(attempts)
		service.settle(run, record, deadline, func(ctx context.Context) error {
			return service.store.Release(ctx, record.MessageId, record.Owner, delay, attributes)
		})
		return
	}
	if late {
		service.settle(run, record, deadline, func(ctx context.Context) error {
			return service.store.Release(ctx, record.MessageId, record.Owner, 0, record.Attributes)
		})
		return
	}

	result := service.attempt(run, record, lease)
	err, cause := result.err, result.cause
	switch {
	case err == nil:
		if time.Now().Before(lease.deadline) {
			service.settle(run, record, lease.deadline, func(ctx context.Context) error {
				return service.store.Complete(ctx, record.MessageId, record.Owner)
			})
		}
	case errors.Is(cause, errLeaseLost), errors.Is(cause, errLeaseExpired):
		// Another owner delivers it, or the record expires on the store.
	default:
		if terminal, ok := errors.AsType[*TerminalError](err); ok {
			service.settle(run, record, lease.deadline, func(ctx context.Context) error {
				return service.store.Fail(ctx, record.MessageId, record.Owner, Failure{Reason: terminal.Error()})
			})
			return
		}
		if errors.Is(cause, errStopped) {
			// A stop is not a failed attempt.
			service.settle(run, record, lease.deadline, func(ctx context.Context) error {
				return service.store.Release(ctx, record.MessageId, record.Owner, 0, record.Attributes)
			})
			return
		}
		if deferred, ok := errors.AsType[*DeferredError](err); ok && deferred.Delay > 0 {
			// No attempt was made: the attempts and the budget stay as they were.
			delay := deferred.Delay
			service.settle(run, record, lease.deadline, func(ctx context.Context) error {
				return service.store.Release(ctx, record.MessageId, record.Owner, delay, record.Attributes)
			})
			return
		}
		if deferred, ok := errors.AsType[*DeferredError](err); ok && deferred.Delay <= 0 {
			// A deferral without a delay would be claimed and released in a loop
			// that spends neither attempts nor time, so it is a failed attempt.
			err = fmt.Errorf("%w: Defer needs a positive delay, got %s", ErrInvalid, deferred.Delay)
		}
		service.retryOrFail(run, record, lease, attributes, attempts, settings.Retry.tracksAttempts(), err)
	}
}

// retryOrFail counts the failed attempt, then fails the record when the budget
// is reached, or releases it with the backoff delay.
func (service *Service[Tx]) retryOrFail(run *outboxRun, record Record, lease *deliveryLease, attributes Attributes, attempts int, tracked bool, cause error) {
	attempts++
	if tracked {
		attributes = attributes.withAttempts(attempts)
	}
	if budgetReached(run.settings.Retry, attempts) {
		reason := fmt.Sprintf("delivery attempts exhausted: %s", cause)
		service.settle(run, record, lease.deadline, func(ctx context.Context) error {
			return service.store.Fail(ctx, record.MessageId, record.Owner, Failure{Reason: reason})
		})
		return
	}
	delay := run.settings.Retry.backoff(attempts)
	if later, ok := errors.AsType[*RetryAfterError](cause); ok {
		delay = max(delay, later.Delay)
	}
	service.settle(run, record, lease.deadline, func(ctx context.Context) error {
		return service.store.Release(ctx, record.MessageId, record.Owner, delay, attributes)
	})
}

// budgetReached reports whether attempts used up a finite budget.
func budgetReached(retry Retry, attempts int) bool {
	limit := retry.limit()
	return limit > 0 && attempts >= limit
}

// attemptResult is the outcome of one sink call.
type attemptResult struct {
	// err is what the sink returned.
	err error
	// cause is why the service cancelled the call: errStopped, errLeaseLost,
	// errLeaseExpired or errDeliveryTimeout; nil when it did not.
	cause error
}

// attempt calls the sink while a renewal loop keeps the lease. The context the
// sink gets ends on DeliveryTimeout, on the local lease deadline, on a lost
// lease and on Stop.
func (service *Service[Tx]) attempt(run *outboxRun, record Record, lease *deliveryLease) attemptResult {
	ctx, cancel := context.WithCancelCause(run.deliveryCtx)
	defer cancel(nil)
	deliveryCtx := ctx
	if timeout := run.settings.DeliveryTimeout.Value(); timeout > 0 {
		var stopTimeout context.CancelFunc
		deliveryCtx, stopTimeout = context.WithTimeoutCause(ctx, timeout, errDeliveryTimeout)
		defer stopTimeout()
	}
	renewed := make(chan struct{})
	go func() {
		defer close(renewed)
		service.renewLoop(ctx, cancel, run, record, lease)
	}()
	err := service.sink.Deliver(deliveryCtx, record)
	cause := context.Cause(deliveryCtx)
	cancel(nil)
	<-renewed
	return attemptResult{err: err, cause: cause}
}

// renewLoop renews the lease every RenewInterval and moves the local deadline
// with each success. A lost lease cancels the delivery; so does a deadline
// that passes without a renewal.
func (service *Service[Tx]) renewLoop(ctx context.Context, cancel context.CancelCauseFunc, run *outboxRun, record Record, lease *deliveryLease) {
	ticker := time.NewTicker(run.settings.RenewInterval.Value())
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
		if !time.Now().Before(lease.deadline) {
			cancel(errLeaseExpired)
			return
		}
		renewCtx, stop := context.WithDeadline(ctx, lease.deadline)
		requestedAt := time.Now()
		err := service.store.Renew(renewCtx, record.MessageId, record.Owner)
		stop()
		switch {
		case err == nil:
			lease.deadline = requestedAt.Add(run.settings.LeaseDuration.Value() - run.settings.LeaseMargin.Value())
		case errors.Is(err, ErrLeaseLost):
			cancel(errLeaseLost)
			return
		case ctx.Err() == nil:
			service.logWarning("renew failed: %s", err)
		}
	}
}

// settle runs call until it succeeds, the lease is lost, or deadline (the
// local lease deadline) passes, waiting RenewInterval between tries. Every
// settlement is fenced on the owner, so it is safe however late. A settlement
// the store never accepted leaves the record to expire and be delivered again.
func (service *Service[Tx]) settle(run *outboxRun, record Record, deadline time.Time, call func(context.Context) error) {
	ctx, cancel := context.WithDeadline(context.WithoutCancel(run.deliveryCtx), deadline)
	defer cancel()
	for {
		err := call(ctx)
		switch {
		case err == nil, errors.Is(err, ErrLeaseLost):
			return
		case ctx.Err() != nil:
			service.logError("settlement abandoned, the lease will expire: %s", err)
			return
		}
		service.logWarning("settlement failed, retrying: %s", err)
		if sleep(ctx, run.settings.RenewInterval.Value()) != nil {
			service.logError("settlement abandoned, the lease will expire: %s", err)
			return
		}
	}
}
