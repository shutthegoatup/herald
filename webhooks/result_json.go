package webhooks

import (
	"encoding/json/v2"
	"errors"
	"fmt"
	"time"
)

func (o Outcome) MarshalText() ([]byte, error) {
	if o < Delivered || o > Cancelled {
		return nil, fmt.Errorf("webhooks: no text for %v", o)
	}
	return []byte(o.String()), nil
}

func (o *Outcome) UnmarshalText(text []byte) error {
	for v := Delivered; v <= Cancelled; v++ {
		if v.String() == string(text) {
			*o = v
			return nil
		}
	}
	return fmt.Errorf("webhooks: unknown outcome %q", text)
}

// resultJSON is Result's JSON form, for a result reported from another process: durations
// in nanoseconds, and an error as its text, so its type, such as *StatusError, doesn't
// survive.
type resultJSON struct {
	Outcome    Outcome `json:"outcome"`
	Status     int     `json:"status,omitzero"`
	RetryAfter int64   `json:"retry_after_ns,omitzero"`
	Duration   int64   `json:"duration_ns"`
	Error      string  `json:"error,omitzero"`
	Body       []byte  `json:"body,omitzero"`
}

func (r Result) MarshalJSON() ([]byte, error) {
	w := resultJSON{Body: r.Body, Outcome: r.Outcome, Status: r.Status, RetryAfter: r.RetryAfter.Nanoseconds(), Duration: r.Duration.Nanoseconds()}
	if r.Err != nil {
		w.Error = r.Err.Error()
	}
	return json.Marshal(w)
}

func (r *Result) UnmarshalJSON(b []byte) error {
	var w resultJSON
	if err := json.Unmarshal(b, &w); err != nil {
		return err
	}
	if w.Outcome == 0 {
		return errors.New("webhooks: a result of no outcome")
	}
	*r = Result{Body: w.Body, Outcome: w.Outcome, Status: w.Status, RetryAfter: time.Duration(w.RetryAfter), Duration: time.Duration(w.Duration)}
	if w.Error != "" {
		r.Err = errors.New(w.Error)
	}
	return nil
}
