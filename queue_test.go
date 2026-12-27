package herald

import (
	"encoding/json/v2"
	"errors"
	"testing"
	"time"
)

func TestNextJSONForm(t *testing.T) {
	t.Parallel()
	next := Next{Kind: NextRetry, After: 5 * time.Second, Err: errors.New("answered 503")}
	b, err := json.Marshal(next)
	if err != nil {
		t.Fatal(err)
	}
	var got Next
	if err := json.Unmarshal(b, &got); err != nil {
		t.Fatalf("%s: %v", b, err)
	}
	if got.Kind != NextRetry || got.After != next.After || got.Err.Error() != "answered 503" {
		t.Errorf("next came back as %+v", got)
	}
	for _, bad := range []string{`{"kind":"later"}`, `{"kind":0}`, `{}`} {
		if err := json.Unmarshal([]byte(bad), new(Next)); err == nil {
			t.Errorf("%s: no error", bad)
		}
	}
}
