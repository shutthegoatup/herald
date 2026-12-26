package postmark

import (
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/shutthegoatup/herald"
)

var _ herald.ProviderSuppressions = (*Suppressions)(nil)

// api answers each request to clear a suppression with status and body, recording it.
func api(t *testing.T, status int, body string) (*Suppressions, *http.Request, *string) {
	t.Helper()
	var (
		got     http.Request
		gotBody string
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got = *r.Clone(r.Context())
		b, _ := io.ReadAll(r.Body)
		gotBody = string(b)
		w.WriteHeader(status)
		_, _ = io.WriteString(w, body)
	}))
	t.Cleanup(srv.Close)
	s, err := NewSuppressions(SuppressionsConfig{Token: "server-token", Stream: "alerts", URL: srv.URL + "/"})
	if err != nil {
		t.Fatal(err)
	}
	return s, &got, &gotBody
}

func TestUnsuppressAsksPostmarkToDeleteTheStreamsSuppression(t *testing.T) {
	t.Parallel()
	s, req, body := api(t, http.StatusOK, `{"Suppressions":[{"EmailAddress":"ada@example.org","Status":"Deleted","Message":null}]}`)
	if err := s.Unsuppress(t.Context(), "ada@example.org"); err != nil {
		t.Fatal(err)
	}
	if req.Method != http.MethodPost || req.URL.Path != "/message-streams/alerts/suppressions/delete" ||
		req.Header.Get("X-Postmark-Server-Token") != "server-token" || req.Header.Get("Accept") != "application/json" ||
		req.Header.Get("Content-Type") != "application/json" {
		t.Errorf("request %s %s %v", req.Method, req.URL, req.Header)
	}
	if want := `{"Suppressions":[{"EmailAddress":"ada@example.org"}]}`; *body != want {
		t.Errorf("body %s, want %s", *body, want)
	}
}

func TestUnsuppressSaysWhatPostmarkRefused(t *testing.T) {
	t.Parallel()
	for name, tc := range map[string]struct {
		status   int
		body     string
		kept     bool
		contains string
	}{
		"kept": {http.StatusOK, `{"Suppressions":[{"EmailAddress":"ADA@example.org","Status":"Failed","Message":"You do not have the required authority to change this suppression."}]}`,
			true, "required authority"},
		"not named":   {http.StatusOK, `{"Suppressions":[]}`, false, "doesn't name"},
		"a bad token": {http.StatusUnauthorized, `{"ErrorCode":10,"Message":"No valid token"}`, false, "error 10: No valid token"},
		"down":        {http.StatusServiceUnavailable, `offline`, false, "503"},
		"unreadable":  {http.StatusOK, `{`, false, "reading the answer"},
	} {
		s, _, _ := api(t, tc.status, tc.body)
		err := s.Unsuppress(t.Context(), "ada@example.org")
		if err == nil || errors.Is(err, ErrKept) != tc.kept || !strings.Contains(err.Error(), tc.contains) {
			t.Errorf("%s: %v; want kept %t, saying %q", name, err, tc.kept, tc.contains)
		}
	}
}

func TestSuppressionsNeedAToken(t *testing.T) {
	t.Parallel()
	if _, err := NewSuppressions(SuppressionsConfig{}); err == nil {
		t.Error("no token: nil error")
	}
	s, err := NewSuppressions(SuppressionsConfig{Token: "t"})
	if err != nil || s.url != APIURL+"/message-streams/outbound/suppressions/delete" {
		t.Errorf("default stream: %q, %v", s.url, err)
	}
}
