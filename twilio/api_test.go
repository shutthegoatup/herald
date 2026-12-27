package twilio

import (
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/shutthegoatup/herald"
	"github.com/shutthegoatup/herald/sms"
)

func newAPI(t *testing.T, h http.HandlerFunc) *API {
	t.Helper()
	srv := httptest.NewServer(h)
	t.Cleanup(srv.Close)
	a, err := NewAPI(APIConfig{AccountSID: "AC1", Username: "SK1", Password: "secret", URL: srv.URL, Client: srv.Client()})
	if err != nil {
		t.Fatal(err)
	}
	return a
}

var sentAt = time.Date(2030, 1, 1, 12, 0, 0, 0, time.UTC)

func twilioTime(t time.Time) string { return t.Format(time.RFC1123Z) }

func messageJSON(sid, to, body, status, code string, created time.Time) string {
	if code == "" {
		code = "null"
	}
	return fmt.Sprintf(`{"sid":%q,"account_sid":"AC1","from":"+15005550006","to":%q,"body":%q,"status":%q,"direction":"outbound-api","error_code":%s,"date_created":%q,"date_updated":%q}`,
		sid, to, body, status, code, twilioTime(created), twilioTime(created.Add(time.Minute)))
}

func TestLookupTextReadsTheMessageBySID(t *testing.T) {
	t.Parallel()
	a := newAPI(t, func(w http.ResponseWriter, r *http.Request) {
		if u, p, _ := r.BasicAuth(); u != "SK1" || p != "secret" || r.URL.Path != "/2010-04-01/Accounts/AC1/Messages/SM7.json" {
			t.Errorf("asked %s as %s", r.URL.Path, u)
		}
		fmt.Fprint(w, messageJSON("SM7", "+447700900123", "hi", "undelivered", "30005", sentAt))
	})
	got, err := a.LookupText(t.Context(), sms.SentMessage{ProviderID: "SM7", Recipient: "+447700900123", Body: "hi", SentAt: sentAt})
	if err != nil || !got.Found || got.ProviderID != "SM7" || len(got.Events) != 1 {
		t.Fatalf("LookupText = %+v, %v", got, err)
	}
	ev := got.Events[0]
	callback := Status{SID: "SM7", To: "+447700900123", State: "undelivered", ErrorCode: 30005}
	if ev.Key != callback.Key() || ev.Kind != sms.EventSuspectNumber || ev.Number != "+447700900123" || ev.Code != 30005 ||
		ev.ProviderStatus != "undelivered" || ev.Provider != Provider || !ev.OccurredAt.IsZero() {
		t.Errorf("event = %+v, want the status callback's", ev)
	}
	payload, _ := url.ParseQuery(string(ev.Payload))
	if payload.Get("ErrorCode") != "30005" || payload.Get("MessageSid") != "SM7" || payload.Has("Body") {
		t.Errorf("payload %q, want the callback's fields", ev.Payload)
	}
}

func TestLookupTextOfAMessageTwilioDoesntHaveFindsNothing(t *testing.T) {
	t.Parallel()
	a := newAPI(t, func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNotFound)
		fmt.Fprint(w, `{"code":20404,"message":"The requested resource was not found"}`)
	})
	got, err := a.LookupText(t.Context(), sms.SentMessage{ProviderID: "SM7"})
	if err != nil || got.Found {
		t.Errorf("LookupText = %+v, %v; want not found", got, err)
	}
}

func TestLookupTextWhenTwilioLimitsTheRateIsBusy(t *testing.T) {
	t.Parallel()
	for _, answer := range []struct {
		status int
		body   string
	}{{http.StatusTooManyRequests, `{"code":20429,"message":"Too Many Requests"}`}, {http.StatusTooManyRequests, ``}} {
		a := newAPI(t, func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(answer.status)
			fmt.Fprint(w, answer.body)
		})
		_, err := a.LookupText(t.Context(), sms.SentMessage{ProviderID: "SM7"})
		if !errors.Is(err, herald.ErrProviderBusy) {
			t.Errorf("a 429 (%q): %v, want ErrProviderBusy", answer.body, err)
		}
	}
}

func TestLookupTextFailsOnTwilioErrors(t *testing.T) {
	t.Parallel()
	a := newAPI(t, func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusUnauthorized)
		fmt.Fprint(w, `{"code":20003,"message":"Authenticate"}`)
	})
	_, err := a.LookupText(t.Context(), sms.SentMessage{ProviderID: "SM7"})
	if e, ok := errors.AsType[*Error](err); !ok || e.Code != 20003 || errors.Is(err, herald.ErrProviderBusy) {
		t.Errorf("a 401: %v, want Twilio's error", err)
	}
	a = newAPI(t, func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusNotFound) })
	if _, err := a.LookupText(t.Context(), sms.SentMessage{ProviderID: "SM7"}); err == nil {
		t.Error("a 404 without Twilio's code: no error")
	}
	a = newAPI(t, func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNotFound)
		fmt.Fprint(w, `{"code":20404,"message":"not found"}`)
	})
	if _, err := a.LookupText(t.Context(), sms.SentMessage{Recipient: "+447700900123", Body: "hi", SentAt: sentAt}); err == nil {
		t.Error("a list of the account's messages that isn't there: no error")
	}
}

// listing answers a list of a number's messages with ms.
func listing(t *testing.T, next string, ms ...string) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		if r.URL.Path != "/2010-04-01/Accounts/AC1/Messages.json" || q.Get("To") != "+447700900123" || q.Get("DateSent>") != "2030-01-01T11:50:00Z" {
			t.Errorf("listed %s", r.URL)
		}
		fmt.Fprintf(w, `{"messages":[%s],"next_page_uri":%q}`, strings.Join(ms, ","), next)
	}
}

func TestLookupTextFindsAnUnknownTextByItsOneMatch(t *testing.T) {
	t.Parallel()
	a := newAPI(t, listing(t, "",
		messageJSON("SM1", "+447700900123", "Your code is 1", "delivered", "", sentAt.Add(time.Minute)),
		messageJSON("SM2", "+447700900123", "Your code is 2", "delivered", "", sentAt.Add(time.Minute)),
		messageJSON("SM3", "+447700900123", "Your code is 1", "delivered", "", sentAt.Add(-time.Hour)),
	))
	got, err := a.LookupText(t.Context(), sms.SentMessage{Recipient: "+447700900123", Body: "Your code is 1", SentAt: sentAt})
	if err != nil || !got.Found || got.ProviderID != "SM1" || len(got.Events) != 1 || got.Events[0].Kind != sms.EventDelivered {
		t.Errorf("LookupText = %+v, %v; want SM1, delivered", got, err)
	}
}

func TestLookupTextOfAnUnknownTextFindsNothingUnlessSure(t *testing.T) {
	t.Parallel()
	text := sms.SentMessage{Recipient: "+447700900123", Body: "hi", SentAt: sentAt}
	for name, h := range map[string]http.HandlerFunc{
		"two alike": listing(t, "",
			messageJSON("SM1", "+447700900123", "hi", "delivered", "", sentAt),
			messageJSON("SM2", "+447700900123", "hi", "delivered", "", sentAt.Add(time.Minute))),
		"none":       listing(t, ""),
		"too late":   listing(t, "", messageJSON("SM1", "+447700900123", "hi", "delivered", "", sentAt.Add(matchWindow+time.Second))),
		"too early":  listing(t, "", messageJSON("SM1", "+447700900123", "hi", "delivered", "", sentAt.Add(-matchWindow-time.Second))),
		"inbound":    listing(t, "", strings.Replace(messageJSON("SM1", "+447700900123", "hi", "received", "", sentAt), "outbound-api", "inbound", 1)),
		"more pages": listing(t, "/next", messageJSON("SM1", "+447700900123", "hi", "delivered", "", sentAt)),
	} {
		got, err := newAPI(t, h).LookupText(t.Context(), text)
		if err != nil || got.Found || len(got.Events) != 0 {
			t.Errorf("%s: LookupText = %+v, %v; want not found", name, got, err)
		}
	}
}

func TestLookupTextOfAQueuedMessageHasNoFinalWord(t *testing.T) {
	t.Parallel()
	a := newAPI(t, func(w http.ResponseWriter, _ *http.Request) {
		fmt.Fprint(w, messageJSON("SM7", "+447700900123", "hi", "queued", "", sentAt))
	})
	got, err := a.LookupText(t.Context(), sms.SentMessage{ProviderID: "SM7"})
	if err != nil || !got.Found || len(got.Events) != 1 || got.Events[0].Kind != sms.EventOther {
		t.Errorf("LookupText = %+v, %v; want found, its status other", got, err)
	}
}

func TestNewAPINeedsTheAccount(t *testing.T) {
	t.Parallel()
	for _, cfg := range []APIConfig{{Username: "SK1", Password: "x"}, {AccountSID: "SK1", Username: "SK1", Password: "x"}, {AccountSID: "AC1", Username: "SK1"}} {
		if _, err := NewAPI(cfg); err == nil {
			t.Errorf("NewAPI(%+v): no error", cfg)
		}
	}
}

func TestLookupTextListsFromShortlyBeforeTheTextInUTC(t *testing.T) {
	t.Parallel()
	at := time.Date(2030, 1, 2, 1, 5, 0, 0, time.FixedZone("CET", 3600))
	a := newAPI(t, func(w http.ResponseWriter, r *http.Request) {
		if got := r.URL.Query().Get("DateSent>"); got != "2030-01-01T23:55:00Z" {
			t.Errorf("listed from %q, want 2030-01-01T23:55:00Z", got)
		}
		fmt.Fprintf(w, `{"messages":[%s]}`, messageJSON("SM1", "+447700900123", "hi", "delivered", "", at.Add(-time.Minute)))
	})
	got, err := a.LookupText(t.Context(), sms.SentMessage{Recipient: "+447700900123", Body: "hi", SentAt: at})
	if err != nil || !got.Found {
		t.Errorf("LookupText = %+v, %v; want found", got, err)
	}
}

func TestLookupTextOfAMessageToANumberHeraldCantTextHasNoEvents(t *testing.T) {
	t.Parallel()
	a := newAPI(t, func(w http.ResponseWriter, _ *http.Request) {
		fmt.Fprint(w, messageJSON("SM7", "whatsapp:+447700900123", "hi", "delivered", "", sentAt))
	})
	got, err := a.LookupText(t.Context(), sms.SentMessage{ProviderID: "SM7"})
	if err != nil || !got.Found || len(got.Events) != 0 {
		t.Errorf("LookupText = %+v, %v; want found, no events", got, err)
	}
}

func TestLookupTextOfAnUnknownTextWhenTwilioLimitsTheRateIsBusy(t *testing.T) {
	t.Parallel()
	a := newAPI(t, func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusTooManyRequests) })
	_, err := a.LookupText(t.Context(), sms.SentMessage{Recipient: "+447700900123", Body: "hi", SentAt: sentAt})
	if !errors.Is(err, herald.ErrProviderBusy) {
		t.Errorf("a 429 listing: %v, want ErrProviderBusy", err)
	}
}

func TestLookupTextPayloadLeavesOutWhatTheMessageHasnt(t *testing.T) {
	t.Parallel()
	a := newAPI(t, func(w http.ResponseWriter, _ *http.Request) {
		fmt.Fprint(w, strings.Replace(messageJSON("SM7", "+447700900123", "hi", "delivered", "", sentAt), `"from"`, `"messaging_service_sid":"MG1","from"`, 1))
	})
	got, err := a.LookupText(t.Context(), sms.SentMessage{ProviderID: "SM7"})
	if err != nil || len(got.Events) != 1 {
		t.Fatalf("LookupText = %+v, %v", got, err)
	}
	payload, _ := url.ParseQuery(string(got.Events[0].Payload))
	if payload.Has("ErrorCode") || payload.Get("MessagingServiceSid") != "MG1" {
		t.Errorf("payload %q, want the service and no error code", got.Events[0].Payload)
	}
}

func TestLookupTextRefusesAnOversizedAnswer(t *testing.T) {
	t.Parallel()
	a := newAPI(t, func(w http.ResponseWriter, _ *http.Request) {
		fmt.Fprintf(w, `{"messages":[],"x":%q}`, strings.Repeat("x", maxAnswer))
	})
	if _, err := a.LookupText(t.Context(), sms.SentMessage{Recipient: "+447700900123", Body: "hi", SentAt: sentAt}); err == nil || !strings.Contains(err.Error(), "over") {
		t.Errorf("an oversized answer: %v, want it refused as such", err)
	}
}
