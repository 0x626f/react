package outbox

import (
	"testing"
	"time"

	"github.com/0x626f/react"
)

func TestBackoffDoublesFromTheDelayAndStopsAtTheCap(t *testing.T) {
	retry := Retry{Delay: react.Duration(10 * time.Second), MaxDelay: react.Duration(65 * time.Second)}
	for attempt, want := range map[int]time.Duration{
		1: 10 * time.Second, 2: 20 * time.Second, 3: 40 * time.Second, 4: 65 * time.Second, 5: 65 * time.Second, 1 << 20: 65 * time.Second,
	} {
		if got := retry.backoff(attempt); got != want {
			t.Errorf("backoff(%d) = %s, want %s", attempt, got, want)
		}
	}
}

func TestBackoffStaysConstantWithoutACap(t *testing.T) {
	retry := Retry{Delay: react.Duration(7 * time.Second)}
	for _, attempt := range []int{1, 2, 10} {
		if got := retry.backoff(attempt); got != 7*time.Second {
			t.Errorf("backoff(%d) = %s, want 7s", attempt, got)
		}
	}
}

func TestBackoffDoesNotOverflow(t *testing.T) {
	retry := Retry{Delay: react.Duration(time.Hour), MaxDelay: react.Duration(1<<63 - 1)}
	if got := retry.backoff(200); got <= 0 {
		t.Fatalf("backoff(200) = %s, want a positive delay", got)
	}
}

func TestBudgetIsReachedOnlyForAFiniteBudget(t *testing.T) {
	if budgetReached(Retry{Budget: -1}, 1000) {
		t.Error("a negative budget was reached")
	}
	if budgetReached(Retry{}, DefaultRetryBudget-1) || !budgetReached(Retry{}, DefaultRetryBudget) {
		t.Error("a zero budget is reached at DefaultRetryBudget attempts")
	}
	if budgetReached(Retry{Budget: 3}, 2) || !budgetReached(Retry{Budget: 3}, 3) {
		t.Error("a budget of 3 is reached at 3 attempts, not at 2")
	}
}
