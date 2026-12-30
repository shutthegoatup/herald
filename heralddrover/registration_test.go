package heralddrover

import (
	"context"
	"testing"

	"github.com/shutthegoatup/drover"
	"github.com/shutthegoatup/herald"
)

type testDeliverer struct{ kind herald.RunKind }

func (d testDeliverer) RunKind() herald.RunKind { return d.kind }
func (testDeliverer) Attempt(context.Context, herald.RunID) (herald.Next, error) {
	return herald.Next{}, nil
}
func (testDeliverer) Abandon(context.Context, ...herald.RunID) error { return nil }

func TestRegisterPanicsOnWrongRunKind(t *testing.T) {
	q := New(nil, Config{Queue: "webhooks"})
	w := drover.NewWorker(nil, drover.WorkerConfig{})
	defer func() {
		if recover() == nil {
			t.Fatal("Register did not panic for a deliverer of another run kind")
		}
	}()
	q.Register(w, testDeliverer{kind: herald.RunEmail})
}
