package heraldtest

import (
	"context"
	"encoding/json/v2"
	"sync"
	"testing"

	"github.com/shutthegoatup/herald"
	"github.com/shutthegoatup/herald/publisher"
	"github.com/shutthegoatup/herald/webhooks"
)

// Remote makes c's attempts as a worker in another process would, through publisher.Via with
// the Sender c has, and everything that crosses between the two sent through JSON.
func Remote(t testing.TB, c *publisher.Client) herald.Deliverer {
	s, ok := senders.Load(c)
	if !ok {
		t.Fatal("heraldtest: Remote of a client the suite didn't make")
	}
	return publisher.Via(wire{t: t, c: c}, s.(*webhooks.Sender))
}

// senders holds the Sender each suite's client was made with.
var senders sync.Map

type wire struct {
	t testing.TB
	c *publisher.Client
}

func (w wire) Prepare(ctx context.Context, run herald.RunID) (publisher.Prepared, error) {
	p, err := w.c.Prepare(ctx, cross(w.t, run))
	if err != nil {
		return publisher.Prepared{}, err
	}
	return cross(w.t, p), nil
}

// Record fails on a context that has ended, as a call to another process would.
func (w wire) Record(ctx context.Context, t publisher.Ticket, res webhooks.Result) (herald.Next, error) {
	if err := ctx.Err(); err != nil {
		return herald.Next{}, err
	}
	next, err := w.c.Record(ctx, cross(w.t, t), cross(w.t, res))
	if err != nil {
		return herald.Next{}, err
	}
	return cross(w.t, next), nil
}

func (w wire) Abandon(ctx context.Context, runs ...herald.RunID) error {
	return w.c.Abandon(ctx, cross(w.t, runs)...)
}

// cross sends v through JSON, as it would go between processes.
func cross[T any](t testing.TB, v T) T {
	t.Helper()
	b, err := json.Marshal(v)
	if err != nil {
		t.Errorf("marshalling %T: %v", v, err)
		return v
	}
	var out T
	if err := json.Unmarshal(b, &out); err != nil {
		t.Errorf("unmarshalling %T from %s: %v", v, b, err)
		return v
	}
	return out
}
