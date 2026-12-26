package email

import "testing"

func TestParseStatus(t *testing.T) {
	t.Parallel()
	for in, want := range map[string]Status{
		"5.1.1 User unknown":    {5, 1, 1},
		"4.2.2":                 {4, 2, 2},
		"5.7.515 Access denied": {5, 7, 515},
		"2.0.0 OK":              {2, 0, 0},
	} {
		if got, ok := ParseStatus(in); !ok || got != want {
			t.Errorf("ParseStatus(%q) = %v, %v; want %v", in, got, ok, want)
		}
	}
	for _, in := range []string{"", "User unknown", "550 5.1.1 User unknown", "host [52.4.10.2] said no", "3.1.1 x", "5.1.1x"} {
		if got, ok := ParseStatus(in); ok {
			t.Errorf("ParseStatus(%q) = %v; want none", in, got)
		}
	}
}

func TestStatusCause(t *testing.T) {
	t.Parallel()
	for _, tt := range []struct {
		status Status
		want   Cause
	}{
		{Status{5, 1, 1}, CauseAddress},
		{Status{5, 1, 2}, CauseAddress},
		{Status{5, 1, 10}, CauseAddress},
		{Status{4, 1, 1}, CauseTransient},
		{Status{5, 2, 1}, CauseAddress},
		{Status{5, 2, 2}, CauseMailbox},
		{Status{4, 2, 2}, CauseMailbox},
		{Status{5, 2, 3}, CauseMessage},
		{Status{5, 3, 4}, CauseMessage},
		{Status{4, 4, 1}, CauseTransient},
		{Status{5, 4, 4}, CauseAddress},
		{Status{5, 6, 0}, CauseMessage},
		{Status{5, 7, 1}, CausePolicy},
		{Status{4, 7, 28}, CausePolicy},
		{Status{5, 7, 26}, CausePolicy},
		{Status{5, 1, 7}, CausePolicy},
		{Status{5, 7, 17}, CauseAddress},
		{Status{5, 7, 18}, CauseAddress},
		{Status{5, 5, 3}, CauseUnknown},
		{Status{2, 6, 0}, CauseUnknown},
		{Status{5, 0, 0}, CauseUnknown},
		{Status{4, 0, 0}, CauseUnknown},
	} {
		if got := tt.status.Cause(); got != tt.want {
			t.Errorf("%v.Cause() = %v, want %v", tt.status, got, tt.want)
		}
	}
}
