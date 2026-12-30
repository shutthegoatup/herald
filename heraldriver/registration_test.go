package heraldriver

import (
	"context"
	"strings"
	"testing"

	"github.com/riverqueue/river"
	"github.com/shutthegoatup/herald"
)

type testDeliverer struct{ kind herald.RunKind }

func (d testDeliverer) RunKind() herald.RunKind { return d.kind }
func (testDeliverer) Attempt(context.Context, herald.RunID) (herald.Next, error) {
	return herald.Next{}, nil
}
func (testDeliverer) Abandon(context.Context, ...herald.RunID) error { return nil }

func TestRegisterReturnsErrorOnWrongRunKind(t *testing.T) {
	q := New(nil, Config{Queue: "webhooks"})
	err := q.Register(river.NewWorkers(), testDeliverer{kind: herald.RunEmail})
	if err == nil || !strings.Contains(err.Error(), "not email runs") {
		t.Fatalf("Register error = %v, want the mismatched run kind", err)
	}
}
