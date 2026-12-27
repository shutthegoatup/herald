package twilio

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"testing"

	"github.com/shutthegoatup/herald"
	"github.com/shutthegoatup/herald/sms"
)

var quiet = slog.New(slog.DiscardHandler)

type recorder struct {
	mu     sync.Mutex
	events []herald.TextEvent
	err    error
}

func (r *recorder) RecordEvent(_ context.Context, ev herald.TextEvent) (bool, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.err != nil {
		return false, r.err
	}
	r.events = append(r.events, ev)
	return true, nil
}

const (
	statusURL  = "https://hooks.example.com/twilio/status"
	inboundURL = "https://hooks.example.com/twilio/inbound"
)

// post sends form to h as Twilio would to public with the query, signed with key.
func post(h http.Handler, key, public, query string, form url.Values) *httptest.ResponseRecorder {
	signedURL := public
	if query != "" {
		signedURL += "?" + query
	}
	r := httptest.NewRequest("POST", "http://10.0.0.5:8080/twilio?"+query, strings.NewReader(form.Encode()))
	r.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	r.Header.Set("X-Twilio-Signature", sign(key, signedURL, form))
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	return w
}

func statusHandler(t *testing.T, rec *recorder) http.Handler {
	t.Helper()
	h, err := StatusHandler(rec, HandlerConfig{Key: "token", URL: statusURL, Logger: quiet})
	if err != nil {
		t.Fatal(err)
	}
	return h
}

func TestAStatusIsStoredAsItsTextsEvent(t *testing.T) {
	t.Parallel()
	rec := &recorder{}
	id := "0194a7c2-6b1e-7c3a-9f00-0123456789ab"
	w := post(statusHandler(t, rec), "token", statusURL, "message="+id, statusForm())
	if w.Code != http.StatusNoContent {
		t.Fatalf("answered %d, want 204", w.Code)
	}
	if len(rec.events) != 1 {
		t.Fatalf("stored %d events, want 1", len(rec.events))
	}
	ev := rec.events[0]
	want, _ := herald.ParseTextID(id)
	if ev.Provider != "twilio" || ev.Key != "SM1:undelivered:30006" || ev.Kind != sms.EventSuspectNumber || ev.Message != want ||
		ev.ProviderID != "SM1" || ev.Number != "+447700900123" || ev.ProviderStatus != "undelivered" || ev.Code != 30006 {
		t.Errorf("stored %+v", ev)
	}
	if got, err := url.ParseQuery(string(ev.Payload)); err != nil || got.Get("MessageSid") != "SM1" {
		t.Errorf("payload %q, want the callback's form", ev.Payload)
	}
}

func TestAStatusOfAMessageHeraldDidntNameIsStoredByItsSID(t *testing.T) {
	t.Parallel()
	rec := &recorder{}
	for _, query := range []string{"", "message=not-a-text-id"} {
		if w := post(statusHandler(t, rec), "token", statusURL, query, statusForm()); w.Code != http.StatusNoContent {
			t.Fatalf("answered %d, want 204", w.Code)
		}
	}
	for _, ev := range rec.events {
		if ev.Message != (herald.TextID{}) || ev.ProviderID != "SM1" {
			t.Errorf("stored %+v, want no text, the SID", ev)
		}
	}
}

func TestAStatusOfANumberHeraldCantTextIsntStored(t *testing.T) {
	t.Parallel()
	rec := &recorder{}
	form := statusForm()
	form.Set("To", "whatsapp:+447700900123")
	if w := post(statusHandler(t, rec), "token", statusURL, "", form); w.Code != http.StatusNoContent || len(rec.events) != 0 {
		t.Errorf("answered %d, stored %d; want 204, none", w.Code, len(rec.events))
	}
}

func TestACallbackTwilioDidntSignIsRefused(t *testing.T) {
	t.Parallel()
	rec := &recorder{}
	if w := post(statusHandler(t, rec), "another", statusURL, "", statusForm()); w.Code != http.StatusForbidden || len(rec.events) != 0 {
		t.Errorf("answered %d, stored %d; want 403, none", w.Code, len(rec.events))
	}
}

func TestACallbackThatCantBeReadIsRefused(t *testing.T) {
	t.Parallel()
	rec := &recorder{}
	form := statusForm()
	form.Del("MessageStatus")
	if w := post(statusHandler(t, rec), "token", statusURL, "", form); w.Code != http.StatusBadRequest || len(rec.events) != 0 {
		t.Errorf("answered %d, stored %d; want 400, none", w.Code, len(rec.events))
	}
	r := httptest.NewRequest("GET", "http://10.0.0.5/twilio", nil)
	w := httptest.NewRecorder()
	statusHandler(t, rec).ServeHTTP(w, r)
	if w.Code != http.StatusMethodNotAllowed {
		t.Errorf("a GET answered %d, want 405", w.Code)
	}
}

func TestACallbackThatCantBeStoredIsAnswered503(t *testing.T) {
	t.Parallel()
	rec := &recorder{err: errors.New("database down")}
	if w := post(statusHandler(t, rec), "token", statusURL, "", statusForm()); w.Code != http.StatusServiceUnavailable {
		t.Errorf("answered %d, want 503", w.Code)
	}
}

func TestAnOptOutOrInIsStoredAndOtherRepliesArent(t *testing.T) {
	t.Parallel()
	rec := &recorder{}
	h, err := InboundHandler(rec, HandlerConfig{Key: "token", URL: inboundURL, Logger: quiet})
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range []struct {
		sid, body, optOut string
	}{
		{"SMa", "stop", ""},
		{"SMb", "Thanks!", ""},
		{"SMc", "Please no more", "STOP"},
		{"SMd", "start", ""},
	} {
		form := url.Values{"MessageSid": {c.sid}, "From": {"+447700900123"}, "To": {"+15005550006"}, "Body": {c.body}}
		if c.optOut != "" {
			form.Set("OptOutType", c.optOut)
		}
		w := post(h, "token", inboundURL, "", form)
		if w.Code != http.StatusOK || w.Body.String() != emptyResponse || !strings.HasPrefix(w.Header().Get("Content-Type"), "text/xml") {
			t.Errorf("%q answered %d %q %q, want 200 with an empty Response", c.body, w.Code, w.Header().Get("Content-Type"), w.Body)
		}
	}
	if len(rec.events) != 3 {
		t.Fatalf("stored %+v, want the two opt-outs and the opt-in", rec.events)
	}
	for i, want := range []sms.EventKind{sms.EventOptedOut, sms.EventOptedOut, sms.EventOptedIn} {
		ev := rec.events[i]
		if ev.Kind != want || ev.Number != "+447700900123" || ev.ProviderID != "" || ev.Message != (herald.TextID{}) || ev.Provider != "twilio" {
			t.Errorf("event %d = %+v, want %s of the sender's number, naming no text", i, ev, want)
		}
	}
	if rec.events[0].Key == rec.events[1].Key {
		t.Errorf("two texts stored under one key %q", rec.events[0].Key)
	}
}

func TestAHandlerNeedsARecorderAKeyAndAURL(t *testing.T) {
	t.Parallel()
	for _, c := range []struct {
		r   Recorder
		cfg HandlerConfig
	}{
		{nil, HandlerConfig{Key: "k", URL: statusURL}},
		{&recorder{}, HandlerConfig{URL: statusURL}},
		{&recorder{}, HandlerConfig{Key: "k", URL: "http://hooks.example.com/status"}},
	} {
		if _, err := StatusHandler(c.r, c.cfg); err == nil {
			t.Errorf("StatusHandler(%v, %+v): nil error", c.r, c.cfg)
		}
		if _, err := InboundHandler(c.r, c.cfg); err == nil {
			t.Errorf("InboundHandler(%v, %+v): nil error", c.r, c.cfg)
		}
	}
}

func inboundHandler(t *testing.T, rec *recorder) http.Handler {
	t.Helper()
	h, err := InboundHandler(rec, HandlerConfig{Key: "token", URL: inboundURL, Logger: quiet})
	if err != nil {
		t.Fatal(err)
	}
	return h
}

func stopForm() url.Values {
	return url.Values{"MessageSid": {"SMa"}, "From": {"+447700900123"}, "To": {"+15005550006"}, "Body": {"STOP"}, "FromCity": {"LONDON"}}
}

func TestAnInboundTextThatCantBeTakenGetsNoTwiML(t *testing.T) {
	t.Parallel()
	missing := stopForm()
	missing.Del("From")
	for _, c := range []struct {
		name string
		rec  *recorder
		key  string
		form url.Values
		want int
	}{
		{"unsigned", &recorder{}, "another", stopForm(), http.StatusForbidden},
		{"unreadable", &recorder{}, "token", missing, http.StatusBadRequest},
		{"unstored", &recorder{err: errors.New("database down")}, "token", stopForm(), http.StatusServiceUnavailable},
	} {
		w := post(inboundHandler(t, c.rec), c.key, inboundURL, "", c.form)
		if w.Code != c.want || strings.Contains(w.Body.String(), "Response") || len(c.rec.events) != 0 {
			t.Errorf("%s: answered %d %q, stored %d; want %d, no TwiML, none", c.name, w.Code, w.Body, len(c.rec.events), c.want)
		}
	}
}

func TestInboundTextsHeraldDoesntActOnArentStored(t *testing.T) {
	t.Parallel()
	rec := &recorder{}
	whatsapp := stopForm()
	whatsapp.Set("From", "whatsapp:+447700900123")
	help := stopForm()
	help.Set("Body", "help")
	help.Set("OptOutType", "HELP")
	for _, form := range []url.Values{whatsapp, help} {
		if w := post(inboundHandler(t, rec), "token", inboundURL, "", form); w.Code != http.StatusOK || w.Body.String() != emptyResponse {
			t.Errorf("answered %d %q, want 200 with an empty Response", w.Code, w.Body)
		}
	}
	if len(rec.events) != 0 {
		t.Errorf("stored %+v", rec.events)
	}
}

func TestAnOptInByTwiliosWordIsStoredWhateverItsBody(t *testing.T) {
	t.Parallel()
	rec := &recorder{}
	form := stopForm()
	form.Set("Body", "go on then")
	form.Set("OptOutType", "START")
	post(inboundHandler(t, rec), "token", inboundURL, "", form)
	if len(rec.events) != 1 || rec.events[0].Kind != sms.EventOptedIn || rec.events[0].Detail != "START" {
		t.Errorf("stored %+v, want one opt-in", rec.events)
	}
}

func TestOnlyTheFieldsHeraldReadsAreKept(t *testing.T) {
	t.Parallel()
	rec := &recorder{}
	post(inboundHandler(t, rec), "token", inboundURL, "", stopForm())
	kept, err := url.ParseQuery(string(rec.events[0].Payload))
	if err != nil || kept.Has("FromCity") || kept.Get("Body") != "STOP" || kept.Get("MessageSid") != "SMa" {
		t.Errorf("kept %v, %v; want the fields herald reads, not FromCity", kept, err)
	}
}

func TestAnOversizedCallbackIsRefused(t *testing.T) {
	t.Parallel()
	rec := &recorder{}
	form := statusForm()
	form.Set("Padding", strings.Repeat("x", maxCallback))
	if w := post(statusHandler(t, rec), "token", statusURL, "", form); w.Code != http.StatusRequestEntityTooLarge || len(rec.events) != 0 {
		t.Errorf("answered %d, stored %d; want 413, none", w.Code, len(rec.events))
	}
}
