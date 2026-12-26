package smtp2go

import (
	"context"
	"encoding/base64"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/shutthegoatup/herald"
	"github.com/shutthegoatup/herald/email"
)

const secret = "s3cret"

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

func post(t *testing.T, h http.Handler, auth, contentType, body string) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(http.MethodPost, "/smtp2go", strings.NewReader(body))
	if auth != "" {
		req.Header.Set("Authorization", auth)
	}
	req.Header.Set("Content-Type", contentType)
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

const id = "0192d8a4-5b8e-7c1d-9e2f-3a4b5c6d7e8f"

const bounceJSON = `{"event":"bounce","bounce":"hard","rcpt":"Ada@Example.org","email_id":"1rD2sz-4kOHFe-4f",
	"message-id":"<` + id + `@example.com>","time":"2030-01-01T12:00:00Z","host":"mx.example.org",
	"message":"550 5.1.1 <ada@example.org>: Recipient address rejected: User unknown","sendtime":"2030-01-01T11:59:58Z"}`

func TestAWebhookIsReadAsJSONOrForm(t *testing.T) {
	t.Parallel()
	form := "event=bounce&bounce=hard&rcpt=Ada%40Example.org&email_id=1rD2sz-4kOHFe-4f" +
		"&message-id=%3C" + id + "%40example.com%3E&time=2030-01-01T12%3A00%3A00Z&host=mx.example.org" +
		"&message=550+5.1.1+%3Cada%40example.org%3E%3A+Recipient+address+rejected%3A+User+unknown"
	for name, body := range map[string]string{
		"JSON":     bounceJSON,
		"an array": "[" + bounceJSON + "]",
		"form":     form,
	} {
		r := &recorder{}
		w := post(t, newHandler(t, r), "Bearer "+secret, "application/octet-stream", body)
		if w.Code != http.StatusOK || len(r.events) != 1 {
			t.Fatalf("%s: %d, %d events; want 200 and one", name, w.Code, len(r.events))
		}
		ev := r.events[0]
		want, _ := herald.ParseEmailID(id)
		if ev.Provider != Provider || ev.Kind != herald.EventHardBounce || ev.Email != want ||
			ev.Recipient != "Ada@Example.org" || ev.Status != (email.Status{Class: 5, Subject: 1, Detail: 1}) ||
			!ev.OccurredAt.Equal(time.Date(2030, 1, 1, 12, 0, 0, 0, time.UTC)) || string(ev.Payload) != strings.Trim(body, "[]") {
			t.Errorf("%s: %+v", name, ev)
		}
		if name != "an array" {
			if r2 := (&recorder{}); post(t, newHandler(t, r2), "Bearer "+secret, "", bounceJSON).Code == http.StatusOK && r2.events[0].Key != ev.Key {
				t.Errorf("%s: key %s differs from JSON's %s", name, ev.Key, r2.events[0].Key)
			}
		}
	}
}

func TestEventTypesMapToHeraldsKinds(t *testing.T) {
	t.Parallel()
	for event, want := range map[string]herald.EmailEventKind{
		`"delivered"`:                      herald.EventDelivered,
		`"bounce","bounce":"soft"`:         herald.EventSoftBounce,
		`"bounce","bounce":"hard"`:         herald.EventHardBounce,
		`"spam"`:                           herald.EventComplaint,
		`"reject"`:                         herald.EventRejected,
		`"unsubscribe"`:                    herald.EventUnsubscribed,
		`"something_new"`:                  herald.EventOther,
		`"bounce","message":"550 5.1.1 x"`: herald.EventHardBounce,
		`"bounce","message":"451 4.4.1 x"`: herald.EventSoftBounce,
	} {
		evs, err := Parse([]byte(`{"event":` + event + `,"rcpt":"a@example.org"}`))
		if err != nil || len(evs) != 1 || evs[0].Kind != want {
			t.Errorf("%s: %+v, %v; want %s", event, evs, err, want)
		}
	}
	for _, event := range []string{"processed", "open", "click", "resubscribe"} {
		if evs, err := Parse([]byte(`{"event":"` + event + `","rcpt":"a@example.org"}`)); err != nil || len(evs) != 0 {
			t.Errorf("%s: %+v, %v; want nothing", event, evs, err)
		}
	}
}

func TestAStatusIsReadOnlyAfterAReplyCodeOfItsClass(t *testing.T) {
	t.Parallel()
	for text, want := range map[string]email.Status{
		"550 5.1.1 user unknown":              {Class: 5, Subject: 1, Detail: 1},
		"550 4.1.1 then 550 5.1.2 bad domain": {Class: 5, Subject: 1, Detail: 2},
		`550 "5.7.1 blocked"`:                 {Class: 5, Subject: 7, Detail: 1},
		"host said: 552-5.2.2 mailbox full":   {Class: 5, Subject: 2, Detail: 2},
		"421 4.7.0 try later":                 {Class: 4, Subject: 7, Detail: 0},
		"550 4.1.1 mismatched classes":        {},
		"user 5.1.1@example.org unknown":      {},
		"rejected by v2.1.1 filter":           {},
		"5.1.1 with no code":                  {},
		"":                                    {},
	} {
		if got := replyStatus(text); got != want {
			t.Errorf("%q: %v, want %v", text, got, want)
		}
	}
}

func TestOnlyHeraldsMessageIDsNameAnEmail(t *testing.T) {
	t.Parallel()
	want, _ := herald.ParseEmailID(id)
	for mid, ok := range map[string]bool{
		"<" + id + "@example.com>":  true,
		id + "@example.com":         true,
		" <" + id + "@example.com>": true,
		"<CAF=abc@mail.example>":    false,
		id:                          false,
		"":                          false,
	} {
		got := emailID(mid)
		if (got == want) != ok || (!ok && got != (herald.EmailID{})) {
			t.Errorf("%q: %v", mid, got)
		}
	}
}

func TestAWebhookWithoutTheSecretIsRefused(t *testing.T) {
	t.Parallel()
	basic := func(user, pass string) string {
		return "Basic " + base64.StdEncoding.EncodeToString([]byte(user+":"+pass))
	}
	for auth, want := range map[string]int{
		"Bearer " + secret:       http.StatusOK,
		"bearer " + secret:       http.StatusOK,
		basic("smtp2go", secret): http.StatusOK,
		basic("", secret):        http.StatusOK,
		"":                       http.StatusUnauthorized,
		"Bearer wrong":           http.StatusUnauthorized,
		"Bearer " + secret + "x": http.StatusUnauthorized,
		basic(secret, "wrong"):   http.StatusUnauthorized,
		"Basic !!!":              http.StatusUnauthorized,
		"Token " + secret:        http.StatusUnauthorized,
	} {
		r := &recorder{}
		if w := post(t, newHandler(t, r), auth, "application/json", bounceJSON); w.Code != want {
			t.Errorf("%q: %d, want %d", auth, w.Code, want)
		}
		if want != http.StatusOK && len(r.events) != 0 {
			t.Errorf("%q: stored %d events", auth, len(r.events))
		}
	}
}

func TestAWebhookIsAnsweredByWhatCameOfStoringIt(t *testing.T) {
	t.Parallel()
	for name, tc := range map[string]struct {
		body string
		err  error
		want int
	}{
		"stored":         {bounceJSON, nil, http.StatusOK},
		"storing failed": {bounceJSON, errors.New("database down"), http.StatusServiceUnavailable},
		"an open":        {`{"event":"open","rcpt":"a@example.org"}`, errors.New("not called"), http.StatusOK},
		"not JSON":       {`{"event":`, nil, http.StatusBadRequest},
		"no event":       {`{"rcpt":"a@example.org"}`, nil, http.StatusBadRequest},
		"no recipient":   {`{"event":"delivered"}`, nil, http.StatusBadRequest},
		"too large":      {`{"event":"delivered","rcpt":"a@example.org","message":"` + strings.Repeat("x", maxBody) + `"}`, nil, http.StatusRequestEntityTooLarge},
	} {
		if w := post(t, newHandler(t, &recorder{err: tc.err}), "Bearer "+secret, "application/json", tc.body); w.Code != tc.want {
			t.Errorf("%s: %d, want %d", name, w.Code, tc.want)
		}
	}
	req := httptest.NewRequest(http.MethodGet, "/", nil)
	req.Header.Set("Authorization", "Bearer "+secret)
	w := httptest.NewRecorder()
	newHandler(t, &recorder{}).ServeHTTP(w, req)
	if w.Code != http.StatusMethodNotAllowed {
		t.Errorf("GET: %d, want 405", w.Code)
	}
}

func TestAnEventSentAgainHasTheSameKey(t *testing.T) {
	t.Parallel()
	a, _ := Parse([]byte(bounceJSON))
	b, _ := Parse([]byte(bounceJSON))
	other, _ := Parse([]byte(strings.Replace(bounceJSON, `"bounce":"hard"`, `"bounce":"soft"`, 1)))
	if a[0].Key != b[0].Key || a[0].Key == other[0].Key {
		t.Errorf("keys %s, %s, %s: want the first two alike", a[0].Key, b[0].Key, other[0].Key)
	}
}

func TestATimeIsReadInAnyFormSmtp2goMaySend(t *testing.T) {
	t.Parallel()
	want := time.Date(2030, 1, 1, 12, 0, 0, 0, time.UTC)
	for _, s := range []string{"2030-01-01T12:00:00Z", "2030-01-01T12:00:00", "2030-01-01 12:00:00", "2030-01-01 12:00:00+00:00", "1893499200"} {
		if got := parseTime(s); !got.Equal(want) {
			t.Errorf("%q: %v", s, got)
		}
	}
	if got := parseTime("yesterday"); !got.IsZero() {
		t.Errorf("yesterday: %v", got)
	}
}

func TestAHandlerNeedsItsSecret(t *testing.T) {
	t.Parallel()
	if _, err := Handler(&recorder{}, Config{}); err == nil {
		t.Error("a Handler with no secret")
	}
	if _, err := Handler(nil, Config{Secret: secret}); err == nil {
		t.Error("a Handler with no Recorder")
	}
}

func TestAnArraysEventsAreKeptEachAsSentAndABadOneDoesntLoseTheRest(t *testing.T) {
	t.Parallel()
	good := `{"event":"delivered","rcpt":"a@example.org"}`
	r := &recorder{}
	w := post(t, newHandler(t, r), "Bearer "+secret, "application/json", "["+bounceJSON+","+`{"event":"delivered"}`+",42,"+good+"]")
	if w.Code != http.StatusOK || len(r.events) != 2 {
		t.Fatalf("%d, %d events; want 200 and the two good ones", w.Code, len(r.events))
	}
	if string(r.events[0].Payload) != bounceJSON || string(r.events[1].Payload) != good {
		t.Errorf("payloads %q, %q: want each event's own", r.events[0].Payload, r.events[1].Payload)
	}
	if w := post(t, newHandler(t, &recorder{}), "Bearer "+secret, "application/json", `[{"event":"delivered"}]`); w.Code != http.StatusBadRequest {
		t.Errorf("an array of nothing readable: %d, want 400", w.Code)
	}
}
