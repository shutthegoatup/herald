package webhooks_test

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	standardwebhooks "github.com/standard-webhooks/standard-webhooks/libraries/go"

	"github.com/shutthegoatup/herald/webhooks"
)

// local is a sender that may reach the test servers, which listen on loopback over http.
var local = webhooks.NewSender(webhooks.Options{AllowPrivate: true, AllowHTTP: true})

func answering(t *testing.T, status int, header http.Header) (*httptest.Server, *atomic.Int32) {
	t.Helper()
	var hits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		hits.Add(1)
		for k, v := range header {
			w.Header()[k] = v
		}
		w.WriteHeader(status)
	}))
	t.Cleanup(srv.Close)
	return srv, &hits
}

func TestSendDeliversASignedMessage(t *testing.T) {
	secret := webhooks.NewSecret()
	verifier, _ := standardwebhooks.NewWebhook(secret)
	body := []byte(`{"type":"thing.created","timestamp":"2026-12-24T12:00:00Z","data":{"id":"1"}}`)
	var received struct {
		body                   []byte
		verifyErr              error
		contentType, userAgent string
		encoding               string
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		received.body, _ = io.ReadAll(r.Body)
		received.verifyErr = verifier.Verify(received.body, r.Header)
		received.contentType, received.userAgent = r.Header.Get("Content-Type"), r.Header.Get("User-Agent")
		received.encoding = r.Header.Get("Accept-Encoding")
		w.WriteHeader(http.StatusNoContent)
	}))
	defer srv.Close()

	res := local.Send(context.Background(), webhooks.Endpoint{URL: srv.URL, Secrets: []string{secret}},
		webhooks.Message{ID: "msg_1", Body: body})
	if res.Outcome != webhooks.Delivered || res.Status != http.StatusNoContent || res.Err != nil {
		t.Fatalf("result %+v", res)
	}
	if string(received.body) != string(body) {
		t.Errorf("body %q, want it byte for byte", received.body)
	}
	if received.verifyErr != nil {
		t.Errorf("the consumer couldn't verify it, timestamp tolerance included: %v", received.verifyErr)
	}
	if received.contentType != "application/json" {
		t.Errorf("Content-Type %q", received.contentType)
	}
	if received.userAgent != "" || received.encoding != "" {
		t.Errorf("User-Agent %q and Accept-Encoding %q, want neither", received.userAgent, received.encoding)
	}
	if res.Duration <= 0 {
		t.Error("no duration")
	}
}

func TestSendSetsTheUserAgentAsked(t *testing.T) {
	var got string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { got = r.UserAgent() }))
	defer srv.Close()
	s := webhooks.NewSender(webhooks.Options{AllowPrivate: true, AllowHTTP: true, UserAgent: "test-webhooks/1"})
	s.Send(context.Background(), webhooks.Endpoint{URL: srv.URL, Secrets: []string{webhooks.NewSecret()}}, webhooks.Message{ID: "msg_1"})
	if got != "test-webhooks/1" {
		t.Fatalf("User-Agent %q", got)
	}
}

func TestSendFollowsTheSpecsStatusTable(t *testing.T) {
	for status, want := range map[int]webhooks.Outcome{
		200: webhooks.Delivered,
		202: webhooks.Delivered,
		299: webhooks.Delivered,
		301: webhooks.Failed,
		302: webhooks.Failed,
		307: webhooks.Failed,
		400: webhooks.Failed,
		404: webhooks.Failed,
		410: webhooks.Gone,
		429: webhooks.Throttled,
		500: webhooks.Failed,
		502: webhooks.Throttled,
		503: webhooks.Failed,
		504: webhooks.Throttled,
	} {
		srv, _ := answering(t, status, http.Header{"Location": {"http://127.0.0.1:1/elsewhere"}})
		res := local.Send(context.Background(), webhooks.Endpoint{URL: srv.URL, Secrets: []string{webhooks.NewSecret()}},
			webhooks.Message{ID: "msg_1"})
		if res.Outcome != want || res.Status != status {
			t.Errorf("%d: %v (status %d), want %v", status, res.Outcome, res.Status, want)
		}
		if want == webhooks.Delivered {
			continue
		}
		if statusErr, ok := errors.AsType[*webhooks.StatusError](res.Err); !ok || statusErr.Status != status {
			t.Errorf("%d: err %v, want a StatusError", status, res.Err)
		}
	}
}

func TestSendFollowsNoRedirect(t *testing.T) {
	target, targetHits := answering(t, http.StatusOK, nil)
	srv, _ := answering(t, http.StatusFound, http.Header{"Location": {target.URL}})
	res := local.Send(context.Background(), webhooks.Endpoint{URL: srv.URL, Secrets: []string{webhooks.NewSecret()}},
		webhooks.Message{ID: "msg_1"})
	if res.Outcome != webhooks.Failed || targetHits.Load() != 0 {
		t.Fatalf("%v, and the redirect's target was asked %d times", res.Outcome, targetHits.Load())
	}
}

func TestSendReadsRetryAfter(t *testing.T) {
	for name, tc := range map[string]struct {
		value  string
		within [2]time.Duration
	}{
		"delay-seconds":   {"120", [2]time.Duration{2 * time.Minute, 2 * time.Minute}},
		"an HTTP-date":    {time.Now().Add(10 * time.Minute).UTC().Format(http.TimeFormat), [2]time.Duration{9 * time.Minute, 10 * time.Minute}},
		"a past date":     {time.Now().Add(-time.Hour).UTC().Format(http.TimeFormat), [2]time.Duration{0, 0}},
		"nonsense":        {"soon", [2]time.Duration{0, 0}},
		"negative":        {"-5", [2]time.Duration{0, 0}},
		"a century later": {"3153600000", [2]time.Duration{365 * 24 * time.Hour, 365 * 24 * time.Hour}},
	} {
		t.Run(name, func(t *testing.T) {
			srv, _ := answering(t, http.StatusServiceUnavailable, http.Header{"Retry-After": {tc.value}})
			res := local.Send(context.Background(), webhooks.Endpoint{URL: srv.URL, Secrets: []string{webhooks.NewSecret()}},
				webhooks.Message{ID: "msg_1"})
			if res.RetryAfter < tc.within[0] || res.RetryAfter > tc.within[1] {
				t.Fatalf("Retry-After %q read as %v, want within %v", tc.value, res.RetryAfter, tc.within)
			}
		})
	}
}

func TestSendTimesOut(t *testing.T) {
	release := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { <-release }))
	defer srv.Close()
	defer close(release)
	s := webhooks.NewSender(webhooks.Options{AllowPrivate: true, AllowHTTP: true, Timeout: 50 * time.Millisecond})
	res := s.Send(context.Background(), webhooks.Endpoint{URL: srv.URL, Secrets: []string{webhooks.NewSecret()}},
		webhooks.Message{ID: "msg_1"})
	if res.Outcome != webhooks.Failed || !errors.Is(res.Err, webhooks.ErrTimeout) {
		t.Fatalf("result %+v", res)
	}
}

func TestSendRefusesPrivateAddresses(t *testing.T) {
	srv, hits := answering(t, http.StatusOK, nil)
	public := webhooks.NewSender(webhooks.Options{AllowHTTP: true})
	port := srv.URL[strings.LastIndex(srv.URL, ":"):]
	for _, url := range []string{srv.URL, "http://localhost" + port, "http://[::1]" + port} {
		res := public.Send(context.Background(), webhooks.Endpoint{URL: url, Secrets: []string{webhooks.NewSecret()}},
			webhooks.Message{ID: "msg_1"})
		if res.Outcome != webhooks.Refused || !errors.Is(res.Err, webhooks.ErrPrivateAddress) {
			t.Errorf("%s: %+v", url, res)
		}
	}
	if hits.Load() != 0 {
		t.Fatalf("a private address was asked %d times", hits.Load())
	}
}

func TestSendRefusesURLs(t *testing.T) {
	srv, hits := answering(t, http.StatusOK, nil)
	httpsOnly := webhooks.NewSender(webhooks.Options{AllowPrivate: true})
	for _, url := range []string{srv.URL, "/relative", "https://", "https://:443/x", "https://user:pw@example.com/x", "ftp://example.com/x", "::not a url"} {
		res := httpsOnly.Send(context.Background(), webhooks.Endpoint{URL: url, Secrets: []string{webhooks.NewSecret()}},
			webhooks.Message{ID: "msg_1"})
		if res.Outcome != webhooks.Refused || !errors.Is(res.Err, webhooks.ErrURL) {
			t.Errorf("%q: %+v", url, res)
		}
	}
	if hits.Load() != 0 {
		t.Fatal("an http URL was sent to without AllowHTTP")
	}
}

func TestSendRefusesWhatItCannotSign(t *testing.T) {
	srv, hits := answering(t, http.StatusOK, nil)
	res := local.Send(context.Background(), webhooks.Endpoint{URL: srv.URL, Secrets: []string{"whsec_short"}},
		webhooks.Message{ID: "msg_1"})
	if res.Outcome != webhooks.Refused || !errors.Is(res.Err, webhooks.ErrInvalidSecret) || hits.Load() != 0 {
		t.Fatalf("result %+v, %d requests", res, hits.Load())
	}
}

func TestSendFailsWhenNothingAnswers(t *testing.T) {
	srv, _ := answering(t, http.StatusOK, nil)
	srv.Close()
	res := local.Send(context.Background(), webhooks.Endpoint{URL: srv.URL, Secrets: []string{webhooks.NewSecret()}},
		webhooks.Message{ID: "msg_1"})
	if res.Outcome != webhooks.Failed || res.Status != 0 || res.Err == nil {
		t.Fatalf("result %+v", res)
	}
}

func TestPostSendsWhatWasSignedElsewhere(t *testing.T) {
	secret := webhooks.NewSecret()
	verifier, _ := standardwebhooks.NewWebhook(secret)
	body := []byte(`{"a":1}`)
	var verifyErr error
	var contentType string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got, _ := io.ReadAll(r.Body)
		verifyErr, contentType = verifier.Verify(got, r.Header), r.Header.Get("Content-Type")
	}))
	defer srv.Close()
	h, err := webhooks.Sign("msg_1", time.Now(), body, []string{secret})
	if err != nil {
		t.Fatal(err)
	}
	h.Set("Content-Type", "application/cloudevents+json")
	if res := local.Post(context.Background(), srv.URL, h, body); res.Outcome != webhooks.Delivered {
		t.Fatalf("result %+v", res)
	}
	if verifyErr != nil || contentType != "application/cloudevents+json" {
		t.Fatalf("verify %v, Content-Type %q", verifyErr, contentType)
	}
}

func TestOutcomeString(t *testing.T) {
	for o, want := range map[webhooks.Outcome]string{webhooks.Delivered: "delivered", webhooks.Failed: "failed",
		webhooks.Throttled: "throttled", webhooks.Gone: "gone", webhooks.Refused: "refused", webhooks.Cancelled: "cancelled", 0: "Outcome(0)"} {
		if o.String() != want {
			t.Errorf("%d: %q", int(o), o.String())
		}
	}
}

func TestSendKeepsTheStartOfTheAnswer(t *testing.T) {
	t.Parallel()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, "accepted, thanks")
	}))
	t.Cleanup(srv.Close)
	for _, tt := range []struct {
		keep int
		want string
	}{{0, ""}, {-1, ""}, {8, "accepted"}, {1 << 20, "accepted, thanks"}} {
		s := webhooks.NewSender(webhooks.Options{AllowPrivate: true, AllowHTTP: true, KeepBody: tt.keep})
		res := s.Post(t.Context(), srv.URL, http.Header{}, []byte("{}"))
		if res.Outcome != webhooks.Delivered || string(res.Body) != tt.want || (tt.want == "" && res.Body != nil) {
			t.Errorf("keeping %d: %+v, body %q", tt.keep, res, res.Body)
		}
	}
}

// An answer longer than MaxKeepBody keeps that much, however much KeepBody asks for.
func TestSendKeepsNoMoreThanMaxKeepBody(t *testing.T) {
	t.Parallel()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		chunk := bytes.Repeat([]byte("x"), 4<<10)
		for range 64 { // 256 KiB
			if _, err := w.Write(chunk); err != nil {
				return
			}
		}
	}))
	t.Cleanup(srv.Close)
	s := webhooks.NewSender(webhooks.Options{AllowPrivate: true, AllowHTTP: true, KeepBody: 1 << 30})
	res := s.Post(t.Context(), srv.URL, http.Header{}, []byte("{}"))
	if res.Outcome != webhooks.Delivered || len(res.Body) != webhooks.MaxKeepBody {
		t.Errorf("kept %d bytes: %+v", len(res.Body), res.Outcome)
	}
}
