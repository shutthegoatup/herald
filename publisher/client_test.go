package publisher

import (
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/shutthegoatup/herald/internal/storetest"
)

func TestNewRejectsConfig(t *testing.T) {
	t.Parallel()
	p := &pgxpool.Pool{}
	d := &storetest.Queue{}
	for _, schema := range []string{`herald"; DROP TABLE x; --`, "Herald", "1herald", "a-b"} {
		if _, err := New(p, Config{Schema: schema, Sealer: testSealer{}, Queue: d}); err == nil {
			t.Errorf("schema %q was accepted", schema)
		}
	}
	if _, err := New(p, Config{Queue: d}); err == nil {
		t.Error("a Config without a Sealer was accepted")
	}
	if _, err := New(p, Config{Sealer: testSealer{}}); err == nil {
		t.Error("a Config without a Queue was accepted")
	}
	if _, err := New(p, Config{Sealer: testSealer{}, Queue: d, RotationOverlap: -1}); err == nil {
		t.Error("a negative RotationOverlap was accepted")
	}
	if _, err := New(nil, Config{Sealer: testSealer{}, Queue: d}); err == nil {
		t.Error("a nil DB was accepted")
	}
}
