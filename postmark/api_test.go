package postmark

import (
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/shutthegoatup/herald"
	"github.com/shutthegoatup/herald/email"
)

var (
	_ email.ProviderSuppressions = (*API)(nil)
	_ email.Lookup               = (*API)(nil)
)

// api answers each request to clear a suppression with status and body, recording it.
func api(t *testing.T, status int, body string) (*API, *http.Request, *string) {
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
	s, err := NewAPI(APIConfig{Token: "server-token", Stream: "alerts", URL: srv.URL + "/", Client: srv.Client()})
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

func TestAnAPINeedsAToken(t *testing.T) {
	t.Parallel()
	if _, err := NewAPI(APIConfig{}); err == nil {
		t.Error("no token: nil error")
	}
	s, err := NewAPI(APIConfig{Token: "t"})
	if err != nil || s.url != APIURL || s.stream != "outbound" {
		t.Errorf("default stream: %q, %v", s.url, err)
	}
}

// postmark serves the routes Postmark's API answers a lookup on, as given, recording the
// queries.
func postmarkAPI(t *testing.T, routes map[string]string) (*API, *[]string) {
	t.Helper()
	var (
		mu   sync.Mutex
		seen []string
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		seen = append(seen, r.URL.RequestURI())
		mu.Unlock()
		if r.Header.Get("X-Postmark-Server-Token") != "server-token" || r.Method != http.MethodGet {
			http.Error(w, `{"ErrorCode":10,"Message":"bad"}`, http.StatusUnauthorized)
			return
		}
		body, ok := routes[r.URL.Path]
		if !ok {
			http.Error(w, `{"ErrorCode":701,"Message":"not found"}`, http.StatusUnprocessableEntity)
			return
		}
		_, _ = io.WriteString(w, body)
	}))
	t.Cleanup(srv.Close)
	a, err := NewAPI(APIConfig{Token: "server-token", URL: srv.URL, Client: srv.Client()})
	if err != nil {
		t.Fatal(err)
	}
	return a, &seen
}

func TestALookupReadsTheMessagesDeliveriesAndBounces(t *testing.T) {
	t.Parallel()
	emailID, _ := email.ParseID(id)
	// Postmark's bounces API may not give the message's metadata: the email is the one asked about.
	bounce := strings.Replace(string(fixture(t, "bounce")), `"herald-email": "`+id+`"`, `"other": "x"`, 1)
	a, seen := postmarkAPI(t, map[string]string{
		"/messages/outbound": `{"TotalCount":1,"Messages":[{"MessageID":"883953f4-6105-42a2-a16a-77a8eac79483","Status":"Sent"}]}`,
		"/messages/outbound/883953f4-6105-42a2-a16a-77a8eac79483/details": `{"MessageID":"883953f4-6105-42a2-a16a-77a8eac79483","Status":"Sent","MessageEvents":[
			{"Recipient":"margareth@nasa.com","Type":"Delivered","ReceivedAt":"2026-11-05T11:33:54.9070259-05:00","Details":{"DeliveryMessage":"250 2.0.0 OK","DestinationServer":"mx","DestinationIP":"1.2.3.4"}},
			{"Recipient":"margareth@nasa.com","Type":"Opened","ReceivedAt":"2026-11-05T12:00:00-05:00","Details":{"Summary":"opened"}},
			{"Recipient":"margareth@nasa.com","Type":"Bounced","ReceivedAt":"2026-11-05T12:00:00-05:00","Details":{"Summary":"smtp;550 5.1.1","BounceID":"692560173"}}]}`,
		"/bounces/692560173": bounce,
	})
	got, err := a.LookupEmail(t.Context(), email.SentMessage{ID: emailID, Recipient: "margareth@nasa.com"})
	if err != nil {
		t.Fatal(err)
	}
	if !got.Found || len(got.Events) != 2 {
		t.Fatalf("looked up %+v, want found with a delivery and a bounce", got)
	}
	d, b := got.Events[0], got.Events[1]
	webhook := parseOne(t, string(fixture(t, "delivery")))
	if d.Kind != email.EventDelivered || d.Key != webhook.Key || d.Message != emailID || d.Recipient != "margareth@nasa.com" ||
		d.Status != (email.Status{Class: 2}) || !d.OccurredAt.Equal(webhook.OccurredAt) {
		t.Errorf("delivery %+v, want the webhook's %+v", d, webhook)
	}
	wb := parseOne(t, bounce)
	if b.Kind != email.EventHardBounce || b.Key != wb.Key || b.Message != emailID || !b.ProviderSuppressed || string(b.Payload) != bounce {
		t.Errorf("bounce %+v, want the webhook's %+v", b, wb)
	}
	if q := (*seen)[0]; !strings.Contains(q, "metadata_herald-email="+id) || !strings.Contains(q, "messagestream=outbound") {
		t.Errorf("searched %q, want by herald's metadata on the stream", q)
	}
}

func TestALookupOfAMessagePostmarkDoesntHaveFindsNothing(t *testing.T) {
	t.Parallel()
	emailID, _ := email.ParseID(id)
	a, seen := postmarkAPI(t, map[string]string{"/messages/outbound": `{"TotalCount":0,"Messages":[]}`})
	if got, err := a.LookupEmail(t.Context(), email.SentMessage{ID: emailID}); err != nil || got.Found || len(got.Events) != 0 {
		t.Errorf("looked up %+v, %v; want nothing found", got, err)
	}
	if len(*seen) != 1 {
		t.Errorf("asked %v, want only the search", *seen)
	}
}

func TestALookupSaysWhatFailed(t *testing.T) {
	t.Parallel()
	emailID, _ := email.ParseID(id)
	a, _ := postmarkAPI(t, map[string]string{
		"/messages/outbound":            `{"TotalCount":1,"Messages":[{"MessageID":"m1","Status":"Sent"}]}`,
		"/messages/outbound/m1/details": `{"MessageEvents":[{"Type":"Bounced","Details":{"BounceID":"9"}}]}`,
	})
	if _, err := a.LookupEmail(t.Context(), email.SentMessage{ID: emailID}); err == nil || !strings.Contains(err.Error(), "bounce 9") {
		t.Errorf("a bounce Postmark can't read: %v, want an error naming it", err)
	}
}

func TestALookupReadsABounceIDGivenAsANumber(t *testing.T) {
	t.Parallel()
	emailID, _ := email.ParseID(id)
	a, _ := postmarkAPI(t, map[string]string{
		"/messages/outbound": `{"TotalCount":1,"Messages":[{"MessageID":"m1","Status":"Sent"}]}`,
		"/messages/outbound/m1/details": `{"MessageID":"m1","Status":"Sent","MessageEvents":[
			{"Recipient":"margareth@nasa.com","Type":"Bounced","ReceivedAt":"2026-11-05T12:00:00-05:00","Details":{"BounceID":692560173}},
			{"Recipient":"margareth@nasa.com","Type":"Bounced","ReceivedAt":"2026-11-05T12:00:00-05:00","Details":{"BounceID":null}}]}`,
		"/bounces/692560173": string(fixture(t, "bounce")),
	})
	got, err := a.LookupEmail(t.Context(), email.SentMessage{ID: emailID, Recipient: "margareth@nasa.com"})
	if err != nil || len(got.Events) != 1 || got.Events[0].Kind != email.EventHardBounce {
		t.Errorf("LookupEmail = %+v, %v; want the numbered bounce", got, err)
	}
}

func TestALookupWhenPostmarkIsBusyIsProviderBusy(t *testing.T) {
	t.Parallel()
	for status, busy := range map[int]bool{http.StatusTooManyRequests: true, http.StatusServiceUnavailable: true, http.StatusUnauthorized: false, http.StatusInternalServerError: false} {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(status)
			_, _ = io.WriteString(w, `{"ErrorCode":0,"Message":"no"}`)
		}))
		t.Cleanup(srv.Close)
		a, err := NewAPI(APIConfig{Token: "t", URL: srv.URL, Client: srv.Client()})
		if err != nil {
			t.Fatal(err)
		}
		_, err = a.LookupEmail(t.Context(), email.SentMessage{Recipient: "a@example.org"})
		if err == nil || errors.Is(err, herald.ErrProviderBusy) != busy {
			t.Errorf("a %d: %v, want busy %v", status, err, busy)
		}
	}
}
