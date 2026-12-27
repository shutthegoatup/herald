package postmark

import (
	"context"
	"encoding/base64"
	"errors"
	"maps"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/shutthegoatup/herald"
	"github.com/shutthegoatup/herald/email"
	"github.com/shutthegoatup/herald/internal/callback"
)

const (
	secret = "s3cret"
	id     = "0192d8a4-5b8e-7c1d-9e2f-3a4b5c6d7e8f"
)

type recorder struct {
	mu     sync.Mutex
	events []herald.EmailEvent
	err    error
}

func (r *recorder) RecordEvent(_ context.Context, ev herald.EmailEvent) (bool, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.err != nil {
		return false, r.err
	}
	r.events = append(r.events, ev)
	return true, nil
}

func basic(user, pass string) string {
	return "Basic " + base64.StdEncoding.EncodeToString([]byte(user+":"+pass))
}

func post(t *testing.T, h http.Handler, auth, body string) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(http.MethodPost, "/postmark", strings.NewReader(body))
	if auth != "" {
		req.Header.Set("Authorization", auth)
	}
	req.Header.Set("Content-Type", "application/json")
	w := httptest.NewRecorder()
	h.ServeHTTP(w, req)
	return w
}

func newHandler(t *testing.T, r Recorder) http.Handler {
	t.Helper()
	h, err := Handler(r, Config{Secret: secret, Logger: quiet})
	if err != nil {
		t.Fatal(err)
	}
	return h
}

// fixture is one of Postmark's documented example webhooks, with herald's metadata added,
// and a bounce's Details a receiving server's reply.
func fixture(t *testing.T, name string) []byte {
	t.Helper()
	b, err := os.ReadFile("testdata/" + name + ".json")
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func parseOne(t *testing.T, body string) herald.EmailEvent {
	t.Helper()
	evs, err := Parse([]byte(body))
	if err != nil || len(evs) != 1 {
		t.Fatalf("Parse(%s) = %+v, %v; want one event", body, evs, err)
	}
	return evs[0]
}

func TestPostmarksExampleWebhooksAreRead(t *testing.T) {
	t.Parallel()
	email1, _ := herald.ParseEmailID(id)
	at := time.Date(2026, 11, 5, 16, 33, 54, 907025900, time.UTC)
	for name, want := range map[string]herald.EmailEvent{
		"bounce": {
			Kind: herald.EventHardBounce, Key: "Bounce:692560173", Status: email.Status{Class: 5, Subject: 1, Detail: 1},
			Detail: "smtp;550 5.1.1 The email account that you tried to reach does not exist.", ProviderSuppressed: true,
		},
		"spam_complaint": {
			Kind: herald.EventComplaint, Key: "SpamComplaint:692560174", Detail: "Test spam complaint details", ProviderSuppressed: true,
		},
		"delivery": {
			Kind: herald.EventDelivered, Key: "Delivery:883953f4-6105-42a2-a16a-77a8eac79483:margareth@nasa.com",
			Status: email.Status{Class: 2}, Detail: "250 2.0.0 OK  1762360434 x12-20020a05 - gsmtp",
		},
		"subscription_change": {Kind: herald.EventUnsubscribed},
	} {
		body := fixture(t, name)
		got := parseOne(t, string(body))
		want.Provider, want.Message, want.Recipient, want.OccurredAt, want.Payload = Provider, email1, "margareth@nasa.com", at, body
		if want.Key == "" {
			if typ, hash, ok := strings.Cut(got.Key, ":"); !ok || typ == "" || len(hash) != 64 {
				t.Errorf("%s: key %q, want a hash", name, got.Key)
			}
			want.Key = got.Key
		}
		if got.Provider != want.Provider || got.Key != want.Key || got.Kind != want.Kind || got.Message != want.Message ||
			got.Recipient != want.Recipient || got.Status != want.Status || got.Detail != want.Detail ||
			got.ProviderSuppressed != want.ProviderSuppressed || !got.OccurredAt.Equal(want.OccurredAt) || string(got.Payload) != string(want.Payload) {
			t.Errorf("%s:\n got %+v\nwant %+v", name, got, want)
		}
	}
}

func TestBounceTypesMapToHeraldsKinds(t *testing.T) {
	t.Parallel()
	policy := email.Status{Class: 5, Subject: 7, Detail: 1}
	for typ, want := range map[string]struct {
		kind   herald.EmailEventKind
		status email.Status
	}{
		"HardBounce":              {herald.EventHardBounce, email.Status{}},
		"BadEmailAddress":         {herald.EventHardBounce, email.Status{}},
		"Blocked":                 {herald.EventHardBounce, policy},
		"DMARCPolicy":             {herald.EventHardBounce, policy},
		"SoftBounce":              {herald.EventSoftBounce, email.Status{}},
		"DnsError":                {herald.EventSoftBounce, email.Status{}},
		"SpamComplaint":           {herald.EventComplaint, email.Status{}},
		"ManuallyDeactivated":     {herald.EventRejected, email.Status{}},
		"Unsubscribe":             {herald.EventUnsubscribed, email.Status{}},
		"Transient":               {herald.EventOther, email.Status{}},
		"Subscribe":               {herald.EventOther, email.Status{}},
		"AutoResponder":           {herald.EventOther, email.Status{}},
		"AddressChange":           {herald.EventOther, email.Status{}},
		"SpamNotification":        {herald.EventOther, email.Status{}},
		"OpenRelayTest":           {herald.EventOther, email.Status{}},
		"Unknown":                 {herald.EventOther, email.Status{}},
		"VirusNotification":       {herald.EventOther, email.Status{}},
		"ChallengeVerification":   {herald.EventOther, email.Status{}},
		"Unconfirmed":             {herald.EventOther, email.Status{}},
		"SMTPApiError":            {herald.EventRejected, policy},
		"InboundError":            {herald.EventOther, email.Status{}},
		"TemplateRenderingFailed": {herald.EventOther, email.Status{}},
		"a type yet to come":      {herald.EventOther, email.Status{}},
	} {
		ev := parseOne(t, `{"RecordType":"Bounce","ID":1,"Type":"`+typ+`","Email":"a@example.org","Details":"no reply quoted"}`)
		if ev.Kind != want.kind || ev.Status != want.status {
			t.Errorf("%s: %s %v, want %s %v", typ, ev.Kind, ev.Status, want.kind, want.status)
		}
	}
	// A block whose reply gives a policy status keeps it; one that gives another cause is
	// still Postmark's word, a block.
	if ev := parseOne(t, `{"RecordType":"Bounce","ID":1,"Type":"Blocked","Email":"a@example.org","Details":"550 5.7.26 DMARC"}`); ev.Status != (email.Status{Class: 5, Subject: 7, Detail: 26}) {
		t.Errorf("a block with a policy reply: %v", ev.Status)
	}
	if ev := parseOne(t, `{"RecordType":"Bounce","ID":1,"Type":"Blocked","Email":"a@example.org","Details":"550 5.1.1 unknown"}`); ev.Status != policy {
		t.Errorf("a block with an address reply: %v, want %v", ev.Status, policy)
	}
}

func TestOnlyAnAddressPostmarkDeactivatedIsSuppressedForIt(t *testing.T) {
	t.Parallel()
	for body, want := range map[string]bool{
		`"Type":"SoftBounce","Inactive":true`:  true,
		`"Type":"SoftBounce","Inactive":false`: false,
		`"Type":"SoftBounce","Inactive":null`:  false,
		`"Type":"SoftBounce"`:                  false,
		`"Type":"Unsubscribe","Inactive":true`: false,
		`"Type":"ManuallyDeactivated"`:         true,
	} {
		if ev := parseOne(t, `{"RecordType":"Bounce","ID":1,"Email":"a@example.org",`+body+`}`); ev.ProviderSuppressed != want {
			t.Errorf("%s: provider suppressed %t, want %t", body, ev.ProviderSuppressed, want)
		}
	}
}

func TestASubscriptionChangeIsNewsOnlyAsAnUnsubscribeOrAReactivation(t *testing.T) {
	t.Parallel()
	for name, tc := range map[string]struct {
		body string
		want herald.EmailEventKind
	}{
		"the recipient unsubscribed":  {`"Origin":"Recipient","SuppressSending":true,"SuppressionReason":"ManualSuppression"`, herald.EventUnsubscribed},
		"for a hard bounce":           {`"Origin":"Recipient","SuppressSending":true,"SuppressionReason":"HardBounce"`, herald.EventOther},
		"for a complaint":             {`"Origin":"Recipient","SuppressSending":true,"SuppressionReason":"SpamComplaint"`, herald.EventOther},
		"by the account":              {`"Origin":"Customer","SuppressSending":true,"SuppressionReason":"ManualSuppression"`, herald.EventOther},
		"a reactivation":              {`"Origin":"Admin","SuppressSending":false,"SuppressionReason":null`, herald.EventReactivated},
		"a recipient's resubscribing": {`"Origin":"Recipient","SuppressSending":false,"SuppressionReason":null`, herald.EventReactivated},
	} {
		ev := parseOne(t, `{"RecordType":"SubscriptionChange","Recipient":"a@example.org","MessageID":null,`+tc.body+`}`)
		if ev.Kind != tc.want || ev.ProviderSuppressed {
			t.Errorf("%s: %s, provider suppressed %t; want %s, not", name, ev.Kind, ev.ProviderSuppressed, tc.want)
		}
	}
}

func TestOpensAndClicksAreNotStored(t *testing.T) {
	t.Parallel()
	for _, typ := range []string{"Open", "Click", "Inbound"} {
		if evs, err := Parse([]byte(`{"RecordType":"` + typ + `","Recipient":"a@example.org"}`)); err != nil || len(evs) != 0 {
			t.Errorf("%s: %+v, %v; want nothing", typ, evs, err)
		}
	}
	if ev := parseOne(t, `{"RecordType":"SomethingNew","Recipient":"a@example.org"}`); ev.Kind != herald.EventOther {
		t.Errorf("a record type yet to come: %s, want other", ev.Kind)
	}
}

func TestOnlyHeraldsMetadataNamesAnEmail(t *testing.T) {
	t.Parallel()
	want, _ := herald.ParseEmailID(id)
	for metadata, wantID := range map[string]herald.EmailID{
		`{"herald-email":"` + id + `"}`:   want,
		`{"Herald-Email":"` + id + `"}`:   want,
		`{"herald-email":" ` + id + ` "}`: want,
		`{"herald-email":"not-an-id"}`:    {},
		`{"herald-email":42}`:             {},
		`{"other":"` + id + `"}`:          {},
		`{}`:                              {},
		`null`:                            {},
		`{"Herald-Email":"not-an-id","herald-email":"` + id + `"}`: want,
	} {
		ev := parseOne(t, `{"RecordType":"Delivery","Recipient":"a@example.org","Metadata":`+metadata+`}`)
		if ev.Message != wantID {
			t.Errorf("%s: %v, want %v", metadata, ev.Message, wantID)
		}
	}
}

func TestAnEventSentAgainHasTheSameKey(t *testing.T) {
	t.Parallel()
	delivery := string(fixture(t, "delivery"))
	again := parseOne(t, strings.ReplaceAll(delivery, "\n", "")).Key
	if k := parseOne(t, delivery).Key; k != again {
		t.Errorf("the same delivery: %q and %q", k, again)
	}
	other := strings.Replace(delivery, "883953f4-6105-42a2-a16a-77a8eac79483", "993953f4-6105-42a2-a16a-77a8eac79483", 1)
	if parseOne(t, other).Key == again {
		t.Error("deliveries of two messages share a key")
	}
	if parseOne(t, string(fixture(t, "bounce"))).Key == parseOne(t, string(fixture(t, "spam_complaint"))).Key {
		t.Error("a bounce and a complaint share a key")
	}
}

func TestAWebhookWithoutBasicCredentialsIsRefused(t *testing.T) {
	t.Parallel()
	body := string(fixture(t, "bounce"))
	for auth, want := range map[string]int{
		basic("herald", secret): http.StatusOK,
		basic("", secret):       http.StatusOK,
		"":                      http.StatusUnauthorized,
		basic("herald", "nope"): http.StatusUnauthorized,
		"Bearer " + secret:      http.StatusUnauthorized,
		"Basic !!!":             http.StatusUnauthorized,
	} {
		r := &recorder{}
		if w := post(t, newHandler(t, r), auth, body); w.Code != want {
			t.Errorf("%q: %d, want %d", auth, w.Code, want)
		}
		if want != http.StatusOK && len(r.events) != 0 {
			t.Errorf("%q: stored %d events", auth, len(r.events))
		}
	}
}

func TestAWebhookIsAnsweredByWhatCameOfStoringIt(t *testing.T) {
	t.Parallel()
	bounce := string(fixture(t, "bounce"))
	for name, tc := range map[string]struct {
		body string
		err  error
		want int
	}{
		"stored":         {bounce, nil, http.StatusOK},
		"storing failed": {bounce, errors.New("database down"), http.StatusServiceUnavailable},
		"an open":        {`{"RecordType":"Open","Recipient":"a@example.org"}`, errors.New("not called"), http.StatusOK},
		"not JSON":       {`{"RecordType":`, nil, http.StatusBadRequest},
		"no record type": {`{"Email":"a@example.org"}`, nil, http.StatusBadRequest},
		"no recipient":   {`{"RecordType":"Delivery"}`, nil, http.StatusBadRequest},
		"too large":      {`{"RecordType":"Delivery","Recipient":"a@example.org","Details":"` + strings.Repeat("x", callback.MaxBody) + `"}`, nil, http.StatusRequestEntityTooLarge},
	} {
		if w := post(t, newHandler(t, &recorder{err: tc.err}), basic("", secret), tc.body); w.Code != tc.want {
			t.Errorf("%s: %d, want %d", name, w.Code, tc.want)
		}
	}
}

func TestAHandlerNeedsItsSecret(t *testing.T) {
	t.Parallel()
	if _, err := Handler(&recorder{}, Config{}); err == nil {
		t.Error("Handler with no secret: nil error")
	}
	if _, err := Handler(nil, Config{Secret: secret}); err == nil {
		t.Error("Handler with no recorder: nil error")
	}
}

type sendFunc func(context.Context, email.Message) email.Result

func (f sendFunc) Send(ctx context.Context, m email.Message) email.Result { return f(ctx, m) }

func TestSenderTagsEachMessageWithItsEmail(t *testing.T) {
	t.Parallel()
	var sent email.Message
	s := Sender(sendFunc(func(_ context.Context, m email.Message) email.Result {
		sent = m
		return email.Result{Outcome: email.Accepted}
	}))
	header := map[string]string{"X-PM-Tag": "welcome"}
	if res := s.Send(t.Context(), email.Message{ID: id, Header: header}); res.Outcome != email.Accepted {
		t.Fatalf("Send = %+v, want the sender's result", res)
	}
	if want := map[string]string{"X-PM-Tag": "welcome", "X-PM-Metadata-herald-email": id}; !maps.Equal(sent.Header, want) {
		t.Errorf("sent headers %v, want %v", sent.Header, want)
	}
	if len(header) != 1 {
		t.Errorf("the caller's headers were changed: %v", header)
	}
	if s.Send(t.Context(), email.Message{ID: id}); sent.Header["X-PM-Metadata-herald-email"] != id {
		t.Errorf("a message with no headers: %v", sent.Header)
	}
}
