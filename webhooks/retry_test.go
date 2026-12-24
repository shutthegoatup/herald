package webhooks_test

import (
	"testing"
	"time"

	"github.com/shutthegoatup/herald/webhooks"
)

func TestRetryFollowsTheSpecsSchedule(t *testing.T) {
	want := []time.Duration{5 * time.Second, 5 * time.Minute, 30 * time.Minute, 2 * time.Hour, 5 * time.Hour,
		10 * time.Hour, 14 * time.Hour, 20 * time.Hour, 24 * time.Hour}
	var total time.Duration
	for i, w := range want {
		got, ok := webhooks.Retry{}.Next(i+1, 0)
		if !ok || got != w {
			t.Fatalf("after %d failures: %v, %v; want %v", i+1, got, ok, w)
		}
		total += got
	}
	// The spec's table ends at 75:35:05 since the first attempt.
	if want := 75*time.Hour + 35*time.Minute + 5*time.Second; total != want {
		t.Errorf("schedule spans %v, want %v", total, want)
	}
	if _, ok := (webhooks.Retry{}).Next(len(want)+1, 0); ok {
		t.Error("a spent schedule still retries")
	}
	if _, ok := (webhooks.Retry{}).Next(0, 0); ok {
		t.Error("retried before any failure")
	}
}

func TestRetryOwnSchedule(t *testing.T) {
	r := webhooks.Retry{Schedule: []time.Duration{time.Second, time.Minute}}
	if got, ok := r.Next(2, 0); !ok || got != time.Minute {
		t.Fatalf("Next(2) = %v, %v", got, ok)
	}
	if _, ok := r.Next(3, 0); ok {
		t.Fatal("retried past its own schedule")
	}
}

func TestRetryJitterStaysWithinItsFraction(t *testing.T) {
	r := webhooks.Retry{Jitter: 0.1}
	seen := map[time.Duration]bool{}
	for range 200 {
		got, _ := r.Next(4, 0)
		if got < 108*time.Minute || got > 132*time.Minute {
			t.Fatalf("2h with a tenth of jitter gave %v", got)
		}
		seen[got] = true
	}
	if len(seen) < 2 {
		t.Fatal("jitter never moved the wait")
	}
}

func TestRetryHonoursRetryAfterUpToTheLongestWait(t *testing.T) {
	r := webhooks.Retry{}
	if got, _ := r.Next(1, time.Minute); got != time.Minute {
		t.Errorf("Retry-After 1m after the 5s step: %v", got)
	}
	if got, _ := r.Next(3, time.Minute); got != 30*time.Minute {
		t.Errorf("Retry-After shorter than the schedule shortened it: %v", got)
	}
	if got, _ := r.Next(1, 30*24*time.Hour); got != 24*time.Hour {
		t.Errorf("Retry-After of 30 days wasn't capped at the longest wait: %v", got)
	}
}

func TestDefaultRetryIsTheSpecWithJitter(t *testing.T) {
	if webhooks.DefaultRetry.Jitter <= 0 || len(webhooks.DefaultRetry.Schedule) != len(webhooks.SpecSchedule) {
		t.Fatalf("DefaultRetry = %+v", webhooks.DefaultRetry)
	}
}
