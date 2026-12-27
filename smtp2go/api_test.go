package smtp2go

import (
	"encoding/json/v2"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/shutthegoatup/herald"
	"github.com/shutthegoatup/herald/email"
)

var (
	_ email.ProviderSuppressions = (*API)(nil)
	_ email.Lookup               = (*API)(nil)
)

// fakeAPI answers each path with the answers given for it in turn, recording the bodies
// posted to it.
type fakeAPI struct {
	mu      sync.Mutex
	answers map[string][]string
	posted  map[string][]map[string]any
}

func (f *fakeAPI) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if r.Header.Get("X-Smtp2go-Api-Key") != "api-key" || r.Method != http.MethodPost {
		w.WriteHeader(http.StatusUnauthorized)
		_, _ = io.WriteString(w, `{"error":"no key","error_code":"E_ApiResponseCodes.API_KEY_INVALID"}`)
		return
	}
	var body map[string]any
	b, _ := io.ReadAll(r.Body)
	_ = json.Unmarshal(b, &body)
	if f.posted == nil {
		f.posted = map[string][]map[string]any{}
	}
	f.posted[r.URL.Path] = append(f.posted[r.URL.Path], body)
	answers := f.answers[r.URL.Path]
	if len(answers) == 0 {
		w.WriteHeader(http.StatusBadRequest)
		_, _ = io.WriteString(w, `{"request_id":"r","data":{"error":"nothing here","error_code":"E_ApiResponseCodes.NOT_FOUND"}}`)
		return
	}
	f.answers[r.URL.Path] = answers[1:]
	_, _ = io.WriteString(w, answers[0])
}

func (f *fakeAPI) bodies(path string) []map[string]any {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.posted[path]
}

func newAPI(t *testing.T, answers map[string][]string) (*API, *fakeAPI) {
	t.Helper()
	f := &fakeAPI{answers: answers}
	srv := httptest.NewServer(f)
	t.Cleanup(srv.Close)
	a, err := NewAPI(APIConfig{Key: "api-key", URL: srv.URL + "/v3/", Client: srv.Client()})
	if err != nil {
		t.Fatal(err)
	}
	a.now = func() time.Time { return time.Date(2030, 1, 2, 0, 0, 0, 0, time.UTC) }
	return a, f
}

func view(reasons ...string) string {
	var results []string
	for _, r := range reasons {
		results = append(results, `{"email_address":"ada@example.org","reason":"`+r+`","block_description":"","complaint":"","timestamp":"2030-01-01 12:00:00"}`)
	}
	return `{"request_id":"r","data":{"results":[` + strings.Join(results, ",") + `],"continue_token":null,"total_results":` + string(rune('0'+len(reasons))) + `}}`
}

func TestUnsuppressClearsWhatSmtp2goWillClear(t *testing.T) {
	t.Parallel()
	a, f := newAPI(t, map[string][]string{
		"/v3/suppression/view":   {view("bounce", "manual"), view()},
		"/v3/suppression/remove": {`{"request_id":"r","data":{"suppressions":[{"email_address":"ada@example.org","reason":"bounce","removed":true},{"email_address":"ada@example.org","reason":"manual","removed":true}]}}`},
	})
	if err := a.Unsuppress(t.Context(), "ada@example.org"); err != nil {
		t.Fatal(err)
	}
	views := f.bodies("/v3/suppression/view")
	if len(views) != 2 || !equalAny(views[0]["suppression_types"], "bounce", "unsubscribe", "manual") || !equalAny(views[1]["suppression_types"], "bounce", "unsubscribe", "manual", "spam", "compliance") {
		t.Errorf("viewed %v, want the clearable types, then every type", views)
	}
	if got := f.bodies("/v3/suppression/remove"); len(got) != 1 || got[0]["email_address"] != "ada@example.org" || !equalAny(got[0]["reasons"], "bounce", "manual") {
		t.Errorf("removed %v, want the bounce and manual suppressions", got)
	}
}

func equalAny(v any, want ...string) bool {
	got, ok := v.([]any)
	if !ok || len(got) != len(want) {
		return false
	}
	for i := range got {
		if got[i] != want[i] {
			return false
		}
	}
	return true
}

func TestUnsuppressOfAnAddressSmtp2goDoesntSuppressClearsNothing(t *testing.T) {
	t.Parallel()
	a, f := newAPI(t, map[string][]string{"/v3/suppression/view": {view(), view()}})
	if err := a.Unsuppress(t.Context(), "ada@example.org"); err != nil {
		t.Fatal(err)
	}
	if n := len(f.bodies("/v3/suppression/remove")); n != 0 {
		t.Errorf("removed %d times, want none", n)
	}
}

func TestUnsuppressSaysWhatSmtp2goKeeps(t *testing.T) {
	t.Parallel()
	for name, answers := range map[string]map[string][]string{
		"a spam complaint":   {"/v3/suppression/view": {view(), view("spam")}},
		"a compliance block": {"/v3/suppression/view": {view(), view("compliance")}},
		"one with no reason": {"/v3/suppression/view": {view(""), view("")}},
		"a refusal": {
			"/v3/suppression/view":   {view("bounce"), view("bounce")},
			"/v3/suppression/remove": {`{"request_id":"r","data":{"suppressions":[{"email_address":"ada@example.org","reason":"bounce","removed":false}]}}`},
		},
		"a removal that didn't": {
			"/v3/suppression/view":   {view("Hard bounce: 550 5.1.1"), view("Hard bounce: 550 5.1.1")},
			"/v3/suppression/remove": {`{"request_id":"r","data":{"suppressions":[]}}`},
		},
	} {
		a, _ := newAPI(t, answers)
		if err := a.Unsuppress(t.Context(), "ada@example.org"); !errors.Is(err, ErrKept) {
			t.Errorf("%s: %v, want ErrKept", name, err)
		}
	}
}

func TestUnsuppressFailsOnAnError(t *testing.T) {
	t.Parallel()
	a, _ := newAPI(t, map[string][]string{})
	err := a.Unsuppress(t.Context(), "ada@example.org")
	if err == nil || errors.Is(err, ErrKept) || !strings.Contains(err.Error(), "nothing here") {
		t.Errorf("Unsuppress = %v, want smtp2go's error", err)
	}
	a.key = "wrong"
	if err := a.Unsuppress(t.Context(), "ada@example.org"); err == nil || !strings.Contains(err.Error(), "API_KEY_INVALID") {
		t.Errorf("with a wrong key: %v, want smtp2go's error", err)
	}
}

func activityEvents(token string, events ...string) string {
	tok := "null"
	if token != "" {
		tok = `"` + token + `"`
	}
	return `{"request_id":"r","data":{"events":[` + strings.Join(events, ",") + `],"total_events":` + string(rune('0'+len(events))) + `,"continue_token":` + tok + `}}`
}

func fakeEvent(event, messageID, response string) string {
	return `{"from":"app@example.com","recipient":"ada@example.org","email_id":"1rD2sz-4kOHFe-4f","date":"2030-01-01T12:00:00Z",` +
		`"event":"` + event + `","smtp_response":"` + response + `","host":"mx.example.org","custom_headers":{"Message-ID":"<` + messageID + `@example.com>"}}`
}

func TestALookupReadsTheEmailsActivity(t *testing.T) {
	t.Parallel()
	emailID, _ := email.ParseID(id)
	other := "01890a5d-ac96-774b-bcce-b302099a8057"
	a, f := newAPI(t, map[string][]string{"/v3/activity/search": {
		activityEvents("page2", fakeEvent("processed", id, ""), fakeEvent("delivered", other, "250 OK")),
		activityEvents("", fakeEvent("hard-bounced", id, "550 5.1.1 <ada@example.org>: Recipient address rejected: User unknown"), fakeEvent("opened", id, "")),
	}})
	sent := time.Date(2030, 1, 1, 11, 59, 58, 0, time.UTC)
	got, err := a.LookupEmail(t.Context(), email.SentMessage{ID: emailID, Recipient: "ada@example.org", SentAt: sent})
	if err != nil {
		t.Fatal(err)
	}
	if !got.Found || len(got.Events) != 1 {
		t.Fatalf("looked up %+v, want found with the bounce", got)
	}
	ev := got.Events[0]
	webhook, err := Parse([]byte(bounceJSON))
	if err != nil {
		t.Fatal(err)
	}
	if ev.Kind != email.EventHardBounce || ev.Key != webhook[0].Key || ev.Message != emailID || ev.Status != (email.Status{Class: 5, Subject: 1, Detail: 1}) ||
		!ev.OccurredAt.Equal(webhook[0].OccurredAt) || !strings.Contains(string(ev.Payload), "hard-bounced") {
		t.Errorf("bounce %+v, want the webhook's %+v", ev, webhook[0])
	}
	searches := f.bodies("/v3/activity/search")
	if len(searches) != 2 || searches[1]["continue_token"] != "page2" {
		t.Fatalf("searched %v, want the second page by its token", searches)
	}
	s := searches[0]
	if s["search_recipient"] != "ada@example.org" || s["search_recipient_op"] != "equals" || s["start_date"] != "2030-01-01T10:59:58Z" ||
		s["end_date"] != "2030-01-02T00:01:00Z" || !equalAny(s["custom_headers"], "Message-ID") {
		t.Errorf("searched %v", s)
	}
}

func TestALookupOfAnEmailSmtp2goDoesntHaveFindsNothing(t *testing.T) {
	t.Parallel()
	emailID, _ := email.ParseID(id)
	a, _ := newAPI(t, map[string][]string{"/v3/activity/search": {activityEvents("", fakeEvent("delivered", "01890a5d-ac96-774b-bcce-b302099a8057", "250 OK"))}})
	if got, err := a.LookupEmail(t.Context(), email.SentMessage{ID: emailID, Recipient: "ada@example.org"}); err != nil || got.Found {
		t.Errorf("looked up %+v, %v; want nothing found", got, err)
	}
}

func TestALookupGivesUpOnEndlessPages(t *testing.T) {
	t.Parallel()
	emailID, _ := email.ParseID(id)
	var pages []string
	for range maxPages + 1 {
		pages = append(pages, activityEvents("more"))
	}
	a, _ := newAPI(t, map[string][]string{"/v3/activity/search": pages})
	if _, err := a.LookupEmail(t.Context(), email.SentMessage{ID: emailID, Recipient: "ada@example.org"}); err == nil {
		t.Error("endless pages: nil error")
	}
}

func TestAnAPINeedsAKey(t *testing.T) {
	t.Parallel()
	if _, err := NewAPI(APIConfig{}); err == nil {
		t.Error("no key: nil error")
	}
}

func TestUnsuppressLeavesADomainsSuppression(t *testing.T) {
	t.Parallel()
	domain := `{"request_id":"r","data":{"results":[{"email_address":"example.org","reason":"manual","block_description":"","complaint":"","timestamp":"2030-01-01 12:00:00"}],"continue_token":null,"total_results":1}}`
	a, f := newAPI(t, map[string][]string{"/v3/suppression/view": {domain, view()}})
	if err := a.Unsuppress(t.Context(), "ada@example.org"); err != nil {
		t.Fatal(err)
	}
	if n := len(f.bodies("/v3/suppression/remove")); n != 0 {
		t.Errorf("removed %d times, want the domain's suppression left", n)
	}
}

func TestALookupSkipsTheEventsOfOtherEmailsItCantRead(t *testing.T) {
	t.Parallel()
	emailID, _ := email.ParseID(id)
	odd := []string{
		`{"event":"delivered","recipient":"ada@example.org","custom_headers":{"Message-ID":["<a@example.com>","<b@example.com>"]}}`,
		`{"event":"delivered","event":"opened","recipient":"ada@example.org","custom_headers":{"Message-ID":"<01890a5d-ac96-774b-bcce-b302099a8057@example.com>"}}`,
		`{"event":"delivered","recipient":"ada@example.org","custom_headers":{"Message-ID":7}}`,
	}
	// Its own event names a field twice, as smtp2go may.
	own := strings.Replace(fakeEvent("delivered", id, "250 OK"), `"host":"mx.example.org"`, `"host":"mx.example.org","host":"mx2.example.org"`, 1)
	a, _ := newAPI(t, map[string][]string{"/v3/activity/search": {activityEvents("", append(odd, own)...)}})
	got, err := a.LookupEmail(t.Context(), email.SentMessage{ID: emailID, Recipient: "ada@example.org"})
	if err != nil || !got.Found || len(got.Events) != 1 || got.Events[0].Kind != email.EventDelivered {
		t.Errorf("looked up %+v, %v; want the delivery, the others skipped", got, err)
	}
}

func TestALookupPastItsPagesKeepsWhatItFound(t *testing.T) {
	t.Parallel()
	emailID, _ := email.ParseID(id)
	pages := []string{activityEvents("more", fakeEvent("delivered", id, "250 OK"))}
	for range maxPages {
		pages = append(pages, activityEvents("more"))
	}
	a, _ := newAPI(t, map[string][]string{"/v3/activity/search": pages})
	if got, err := a.LookupEmail(t.Context(), email.SentMessage{ID: emailID, Recipient: "ada@example.org"}); err != nil || !got.Found || len(got.Events) != 1 {
		t.Errorf("looked up %+v, %v; want the delivery found on the first page", got, err)
	}
}

func TestAnUnclassifiedBounceHasItsWebhooksKey(t *testing.T) {
	t.Parallel()
	emailID, _ := email.ParseID(id)
	response := "550 5.1.1 <ada@example.org>: Recipient address rejected: User unknown"
	a, _ := newAPI(t, map[string][]string{"/v3/activity/search": {activityEvents("", fakeEvent("soft-bounced", id, response))}})
	got, err := a.LookupEmail(t.Context(), email.SentMessage{ID: emailID, Recipient: "ada@example.org"})
	if err != nil || len(got.Events) != 1 {
		t.Fatalf("looked up %+v, %v", got, err)
	}
	webhook, err := Parse([]byte(strings.Replace(bounceJSON, `"bounce":"hard",`, "", 1)))
	if err != nil {
		t.Fatal(err)
	}
	if ev := got.Events[0]; ev.Kind != email.EventHardBounce || ev.Key != webhook[0].Key {
		t.Errorf("bounce %s %s, want the webhook's %s %s", ev.Kind, ev.Key, webhook[0].Kind, webhook[0].Key)
	}
}

func TestALookupWhenSmtp2goLimitsTheRateIsProviderBusy(t *testing.T) {
	t.Parallel()
	for status, busy := range map[int]bool{http.StatusTooManyRequests: true, http.StatusBadRequest: false} {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(status) }))
		t.Cleanup(srv.Close)
		a, err := NewAPI(APIConfig{Key: "k", URL: srv.URL, Client: srv.Client()})
		if err != nil {
			t.Fatal(err)
		}
		_, err = a.LookupEmail(t.Context(), email.SentMessage{Recipient: "a@example.org", SentAt: time.Now()})
		if err == nil || errors.Is(err, herald.ErrProviderBusy) != busy {
			t.Errorf("a %d: %v, want busy %v", status, err, busy)
		}
	}
}
