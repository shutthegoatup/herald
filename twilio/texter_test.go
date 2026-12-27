package twilio

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/shutthegoatup/herald"
	"github.com/shutthegoatup/herald/internal/heraldtest"
	"github.com/shutthegoatup/herald/sms"
)

// runs is a queue that keeps the runs it is given, for the test to attempt.
type runs struct {
	mu  sync.Mutex
	ids []herald.RunID
}

func (q *runs) Enqueue(_ context.Context, _ pgx.Tx, rs []herald.Run) error {
	q.mu.Lock()
	defer q.mu.Unlock()
	for _, r := range rs {
		q.ids = append(q.ids, r.ID)
	}
	return nil
}

func (q *runs) count() int {
	q.mu.Lock()
	defer q.mu.Unlock()
	return len(q.ids)
}

func (q *runs) last() herald.RunID {
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.ids[len(q.ids)-1]
}

// TestTwilioCallbacksSettleTextsAndNumbers sends a text through a Sender to a fake Twilio,
// and posts Twilio's callbacks to the handlers in front of a Texter: the status naming the
// URL the Sender gave settles the text, and a STOP stops the next.
func TestTwilioCallbacksSettleTextsAndNumbers(t *testing.T) {
	t.Parallel()
	pool := heraldtest.Pool(t)
	var mu sync.Mutex
	var callback string
	sender := newSender(t, func(w http.ResponseWriter, r *http.Request) {
		if err := r.ParseForm(); err != nil {
			t.Error(err)
		}
		mu.Lock()
		callback = r.PostForm.Get("StatusCallback")
		mu.Unlock()
		w.WriteHeader(http.StatusCreated)
		fmt.Fprint(w, `{"sid":"SM77","status":"queued"}`)
	}, func(c *Config) { c.StatusCallback = statusURL })
	sends, events := &runs{}, &runs{}
	texter, err := herald.NewTexter(pool, herald.TexterConfig{
		Schema: heraldtest.Schema(t, "herald_twilio"), Queue: sends, EventQueue: events, Sender: sender, Logger: quiet,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := texter.Migrate(t.Context()); err != nil {
		t.Fatal(err)
	}
	status, err := StatusHandler(texter, HandlerConfig{Key: "token", URL: statusURL, Logger: quiet})
	if err != nil {
		t.Fatal(err)
	}
	inbound, err := InboundHandler(texter, HandlerConfig{Key: "token", URL: inboundURL, Logger: quiet})
	if err != nil {
		t.Fatal(err)
	}
	apply := func() {
		t.Helper()
		if _, err := texter.EventApplier().Attempt(t.Context(), events.last()); err != nil {
			t.Fatal(err)
		}
	}
	const to = "+447700900123"

	id, err := texter.Send(t.Context(), "acme", sms.Message{To: to, Body: "Your code is 123456"}, herald.TextOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := texter.Attempt(t.Context(), sends.last()); err != nil {
		t.Fatal(err)
	}
	mu.Lock()
	u, err := url.Parse(callback)
	mu.Unlock()
	if err != nil || u.Query().Get("message") != id.String() {
		t.Fatalf("StatusCallback %q, want the status URL naming %v", callback, id)
	}
	sent := url.Values{"MessageSid": {"SM77"}, "MessageStatus": {"sent"}, "To": {to}}
	if w := post(status, "token", statusURL, "", sent); w.Code != http.StatusNoContent {
		t.Fatalf("status answered %d", w.Code)
	}
	apply()
	if x, _ := texter.GetText(t.Context(), "acme", id); x.State != herald.TextSent {
		t.Fatalf("a status naming only the SID left %s, want sent", x.State)
	}
	form := url.Values{"MessageSid": {"SM77"}, "MessageStatus": {"delivered"}, "To": {to}}
	for range 2 {
		if w := post(status, "token", statusURL, u.RawQuery, form); w.Code != http.StatusNoContent {
			t.Fatalf("status answered %d", w.Code)
		}
	}
	if n := events.count(); n != 2 {
		t.Fatalf("queued %d event runs, want 2: a status sent again is stored once", n)
	}
	apply()
	x, err := texter.GetText(t.Context(), "acme", id)
	if err != nil || x.State != herald.TextDelivered || x.ProviderID != "SM77" {
		t.Fatalf("text = %+v, %v; want delivered as SM77", x, err)
	}

	stop := url.Values{"MessageSid": {"SMin"}, "From": {to}, "To": {"+15005550006"}, "Body": {"STOP"}}
	if w := post(inbound, "token", inboundURL, "", stop); w.Code != http.StatusOK {
		t.Fatalf("inbound answered %d", w.Code)
	}
	apply()
	ss, err := texter.Suppressions(t.Context(), to)
	if err != nil || !slices.ContainsFunc(ss, func(s herald.TextSuppression) bool { return s.Reason == herald.TextSuppressedOptedOut }) {
		t.Fatalf("Suppressions = %+v, %v; want the opt-out", ss, err)
	}
	next, err := texter.Send(t.Context(), "acme", sms.Message{To: to, Body: "Another code"}, herald.TextOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := texter.Attempt(t.Context(), sends.last()); err != nil {
		t.Fatal(err)
	}
	if x, _ := texter.GetText(t.Context(), "acme", next); x.State != herald.TextFailed || x.Failure != herald.TextFailureSuppressed {
		t.Errorf("a text after STOP = %+v, want suppressed unsent", x)
	}
}

// TestTwilioLookupSettlesATextWhoseAnswerWasLost sends a text whose answer from a fake
// Twilio is lost, and sweeps: the API finds it among the number's messages, and the text is
// accepted as Twilio's and settled by its status.
func TestTwilioLookupSettlesATextWhoseAnswerWasLost(t *testing.T) {
	t.Parallel()
	pool := heraldtest.Pool(t)
	var mu sync.Mutex
	now := time.Now().UTC().Truncate(time.Second)
	clock := func() time.Time {
		mu.Lock()
		defer mu.Unlock()
		return now
	}
	const to, body = "+447700900123", "Your code is 123456"
	created := now.Add(2 * time.Second)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPost {
			w.WriteHeader(http.StatusBadGateway)
			return
		}
		fmt.Fprintf(w, `{"messages":[%s],"next_page_uri":null}`, messageJSON("SM42", to, body, "delivered", "", created))
	}))
	t.Cleanup(srv.Close)
	sender, err := NewSender(Config{AccountSID: "AC1", Username: "SK1", Password: "x", From: "+15005550006", StatusCallback: statusURL, URL: srv.URL})
	if err != nil {
		t.Fatal(err)
	}
	api, err := NewAPI(APIConfig{AccountSID: "AC1", Username: "SK1", Password: "x", URL: srv.URL})
	if err != nil {
		t.Fatal(err)
	}
	sends, events := &runs{}, &runs{}
	texter, err := herald.NewTexter(pool, herald.TexterConfig{
		Schema: heraldtest.Schema(t, "herald_twilio"), Queue: sends, EventQueue: events, Sender: sender, Lookup: api,
		LookupAfter: []time.Duration{time.Hour}, Logger: quiet, Now: clock,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := texter.Migrate(t.Context()); err != nil {
		t.Fatal(err)
	}
	id, err := texter.Send(t.Context(), "acme", sms.Message{To: to, Body: body}, herald.TextOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := texter.Attempt(t.Context(), sends.last()); err != nil {
		t.Fatal(err)
	}
	if x, _ := texter.GetText(t.Context(), "acme", id); x.State != herald.TextUnknown {
		t.Fatalf("a send answered 502 = %s, want unknown", x.State)
	}
	mu.Lock()
	now = now.Add(time.Hour)
	mu.Unlock()
	swept, err := texter.Sweep(t.Context(), 0)
	if err != nil || swept.Accepted != 1 || swept.Events != 1 {
		t.Fatalf("Sweep = %+v, %v; want it accepted, with its status", swept, err)
	}
	if _, err := texter.EventApplier().Attempt(t.Context(), events.last()); err != nil {
		t.Fatal(err)
	}
	if x, _ := texter.GetText(t.Context(), "acme", id); x.State != herald.TextDelivered || x.ProviderID != "SM42" || len(sends.ids) != 1 {
		t.Errorf("text = %+v after %d sends; want delivered as SM42, sent once", x, len(sends.ids))
	}
}
