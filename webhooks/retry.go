package webhooks

import (
	"math/rand/v2"
	"slices"
	"time"
)

// SpecSchedule is the spec's example retry schedule: the wait after each failed attempt,
// about three days in all.
var SpecSchedule = []time.Duration{
	5 * time.Second,
	5 * time.Minute,
	30 * time.Minute,
	2 * time.Hour,
	5 * time.Hour,
	10 * time.Hour,
	14 * time.Hour,
	20 * time.Hour,
	24 * time.Hour,
}

// DefaultRetry is the spec's schedule with a tenth of jitter either way, as the spec
// recommends, so that endpoints failing together don't all come back at once.
var DefaultRetry = Retry{Schedule: SpecSchedule, Jitter: 0.1}

// Retry is when to try a message again after a failed attempt.
type Retry struct {
	// Schedule is the wait after each failed attempt in turn; nil is SpecSchedule. Once it
	// is spent, the message has failed.
	Schedule []time.Duration
	// Jitter moves each wait by up to this fraction of it either way. 0 is none.
	Jitter float64
}

// Next returns how long to wait before the next attempt, after failures attempts have
// failed, and false once the schedule is spent. An endpoint's Retry-After is honoured when
// it asks for longer than the schedule would wait, up to the schedule's longest wait, so a
// consumer can slow its retries but not stall them indefinitely.
func (r Retry) Next(failures int, retryAfter time.Duration) (time.Duration, bool) {
	schedule := r.Schedule
	if schedule == nil {
		schedule = SpecSchedule
	}
	if failures < 1 || failures > len(schedule) {
		return 0, false
	}
	wait := schedule[failures-1]
	if r.Jitter > 0 {
		wait = time.Duration(float64(wait) * (1 + r.Jitter*(2*rand.Float64()-1)))
	}
	if asked := min(retryAfter, slices.Max(schedule)); asked > wait {
		wait = asked
	}
	return wait, true
}
