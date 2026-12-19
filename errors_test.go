package pathway

import (
	"errors"
	"testing"
	"time"
)

func TestErrorClassification(t *testing.T) {
	base := errors.New("db lock")

	r := Retryable(base)
	if !isRetryable(r) || isPermanent(r) || !errors.Is(r, base) {
		t.Fatalf("expected retryable error wrapping base, got %v", r)
	}

	p := Permanent(base)
	if !isPermanent(p) || isRetryable(p) || !errors.Is(p, base) {
		t.Fatalf("expected permanent error wrapping base, got %v", p)
	}

	if Retryable(nil) != nil || Permanent(nil) != nil {
		t.Fatalf("nil errors must remain nil")
	}

	if isRetryable(base) || isPermanent(base) {
		t.Fatalf("plain errors must be unclassified (fatal)")
	}
}

func TestBackoffFunctions(t *testing.T) {
	c := ConstantBackoff(25 * time.Millisecond)
	if got := c(1); got != 25*time.Millisecond {
		t.Fatalf("constant backoff: want 25ms, got %v", got)
	}
	if got := c(5); got != 25*time.Millisecond {
		t.Fatalf("constant backoff attempt 5: want 25ms, got %v", got)
	}

	exp := ExponentialBackoff(50*time.Millisecond, 200*time.Millisecond)
	cases := []struct {
		attempt int
		want    time.Duration
	}{
		{0, 50 * time.Millisecond},
		{1, 50 * time.Millisecond},
		{2, 100 * time.Millisecond},
		{3, 200 * time.Millisecond},
		{10, 200 * time.Millisecond},
		{100, 200 * time.Millisecond},
	}
	for _, tc := range cases {
		if got := exp(tc.attempt); got != tc.want {
			t.Fatalf("attempt %d: want %v, got %v", tc.attempt, tc.want, got)
		}
	}

	// Non-power-of-two ratio: 2ms -> 4ms (not 5ms early cap) -> 5ms.
	odd := ExponentialBackoff(2*time.Millisecond, 5*time.Millisecond)
	if got := odd(2); got != 4*time.Millisecond {
		t.Fatalf("odd cap attempt 2: want 4ms, got %v", got)
	}
	if got := odd(3); got != 5*time.Millisecond {
		t.Fatalf("odd cap attempt 3: want 5ms, got %v", got)
	}
}
