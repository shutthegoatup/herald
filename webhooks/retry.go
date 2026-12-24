package webhooks

import (
	"math/rand/v2"
	"slices"
	"time"
)

// specSchedule is the spec's example retry schedule: the wait after each failed attempt,
// about three days in all.
var specSchedule = []time.Duration{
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

// SpecSchedule returns the spec's example retry schedule, about three days in all.
func SpecSchedule() []time.Duration { return slices.Clone(specSchedule) }

// DefaultRetry is the spec's schedule with a tenth of jitter either way, as the spec
// recommends, so that endpoints failing together don't all come back at once.
func DefaultRetry() Retry { return Retry{Jitter: 0.1} }

// Retry is when to try a message again after a failed attempt.
type Retry struct {
	// Schedule is the wait after each failed attempt in turn; nil is the spec's. Once it is
	// spent, the message has failed.
	Schedule []time.Duration
	// Jitter moves each wait by up to this fraction of it either way, from 0 (none) to 1.
	Jitter float64
}

// Next returns how long to wait before the next attempt, after failures attempts have
// failed, and false once the schedule is spent. An endpoint's Retry-After is honoured when
// it asks for longer than the schedule would wait, up to the schedule's longest wait, so a
// consumer can slow its retries but not stall them indefinitely.
func (r Retry) Next(failures int, retryAfter time.Duration) (time.Duration, bool) {
	schedule := r.Schedule
	if schedule == nil {
		schedule = specSchedule
	}
	if failures < 1 || failures > len(schedule) {
		return 0, false
	}
	wait := schedule[failures-1]
	if jitter := min(r.Jitter, 1); jitter > 0 {
		wait = time.Duration(float64(wait) * (1 + jitter*(2*rand.Float64()-1)))
	}
	if asked := min(retryAfter, slices.Max(schedule)); asked > wait {
		wait = asked
	}
	return wait, true
}
