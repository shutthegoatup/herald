package email

import (
	"encoding/json/v2"
	"testing"
)

func TestResultsReadAsText(t *testing.T) {
	t.Parallel()
	type result struct {
		Outcome Outcome
		Step    Step
		Cause   Cause
		Status  Status
	}
	in := result{Outcome: Rejected, Step: StepEnvelope, Cause: CauseAddress, Status: Status{Class: 5, Subject: 1, Detail: 1}}
	b, err := json.Marshal(in)
	if err != nil {
		t.Fatal(err)
	}
	if want := `{"Outcome":"rejected","Step":"envelope","Cause":"address","Status":"5.1.1"}`; string(b) != want {
		t.Errorf("encoded %s, want %s", b, want)
	}
	var out result
	if err := json.Unmarshal(b, &out); err != nil || out != in {
		t.Errorf("decoded %+v, %v; want %+v", out, err, in)
	}
	if b, err := json.Marshal(result{}); err == nil {
		t.Errorf("a zero Outcome encoded as %s, want an error", b)
	}
	none := result{Outcome: Accepted}
	if b, err := json.Marshal(none); err != nil || string(b) != `{"Outcome":"accepted","Step":"none","Cause":"unknown","Status":""}` {
		t.Errorf("no step, cause or status: %s, %v", b, err)
	}
	for _, bad := range []string{`{"Outcome":"maybe"}`, `{"Step":"dns"}`, `{"Cause":"weather"}`, `{"Status":"5.1.1 user unknown"}`, `{"Status":"6.0.0"}`} {
		if err := json.Unmarshal([]byte(bad), &out); err == nil {
			t.Errorf("%s: nil error", bad)
		}
	}
}
