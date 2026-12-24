package webhooks_test

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/shutthegoatup/herald/webhooks"
)

func TestSignRefusesIDsItCannotSendInAHeader(t *testing.T) {
	for _, id := range []string{"msg 1", "msg\r\nX-Injected: 1", "msg\t1", "msg\x7f", "msg_é"} {
		if _, err := webhooks.Sign(id, time.Now(), nil, []string{webhooks.NewSecret()}); !errors.Is(err, webhooks.ErrInvalidID) {
			t.Errorf("%q: %v", id, err)
		}
	}
}

func TestPostRefusesHeadersItCannotSend(t *testing.T) {
	srv, hits := answering(t, http.StatusOK, nil)
	for name, h := range map[string]http.Header{
		"a value with CR LF":    {"X-Thing": {"a\r\nX-Injected: 1"}},
		"a value with NUL":      {"X-Thing": {"a\x00b"}},
		"a name with a space":   {"X Thing": {"a"}},
		"a name with a colon":   {"X:Thing": {"a"}},
		"an empty header name":  {"": {"a"}},
		"a name with non-ASCII": {"X-Thé": {"a"}},
	} {
		res := local.Post(context.Background(), srv.URL, h, nil)
		if res.Outcome != webhooks.Refused || !errors.Is(res.Err, webhooks.ErrHeader) {
			t.Errorf("%s: %+v", name, res)
		}
	}
	if hits.Load() != 0 {
		t.Fatal("a header that can't be sent reached the endpoint")
	}
	if res := local.Post(context.Background(), srv.URL, http.Header{"X-Thing": {"tab\tis fine"}}, nil); res.Outcome != webhooks.Delivered {
		t.Fatalf("a tab in a value: %+v", res)
	}
}

func TestPostKeepsTheCallersUserAgent(t *testing.T) {
	var got string
	srv := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) { got = r.UserAgent() }))
	defer srv.Close()
	local.Post(context.Background(), srv.URL, http.Header{"User-Agent": {"caller/2"}}, nil)
	if got != "caller/2" {
		t.Fatalf("User-Agent %q", got)
	}
}

func hanging(t *testing.T) *httptest.Server {
	t.Helper()
	release := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { <-release }))
	t.Cleanup(srv.Close)
	t.Cleanup(func() { close(release) })
	return srv
}

func TestTheCallersContextEndingIsNoAttempt(t *testing.T) {
	srv := hanging(t)
	endpoint := webhooks.Endpoint{URL: srv.URL, Secrets: []string{webhooks.NewSecret()}}

	ctx, cancel := context.WithCancel(context.Background())
	time.AfterFunc(20*time.Millisecond, cancel)
	if res := local.Send(ctx, endpoint, webhooks.Message{ID: "msg_1"}); res.Outcome != webhooks.Cancelled || !errors.Is(res.Err, context.Canceled) {
		t.Errorf("cancelled: %+v", res)
	}

	ctx, cancel = context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	res := local.Send(ctx, endpoint, webhooks.Message{ID: "msg_1"})
	if res.Outcome != webhooks.Cancelled || !errors.Is(res.Err, context.DeadlineExceeded) || errors.Is(res.Err, webhooks.ErrTimeout) {
		t.Errorf("past the caller's deadline: %+v", res)
	}
}

func TestATimeoutKeepsItsCause(t *testing.T) {
	srv := hanging(t)
	s := webhooks.NewSender(webhooks.Options{AllowPrivate: true, AllowHTTP: true, Timeout: 20 * time.Millisecond})
	res := s.Send(context.Background(), webhooks.Endpoint{URL: srv.URL, Secrets: []string{webhooks.NewSecret()}}, webhooks.Message{ID: "msg_1"})
	if !errors.Is(res.Err, webhooks.ErrTimeout) || res.Err.Error() == webhooks.ErrTimeout.Error() {
		t.Fatalf("err %v, want ErrTimeout and its cause", res.Err)
	}
}

func TestSendRefusesAddressesThatLookPublicButArent(t *testing.T) {
	public := webhooks.NewSender(webhooks.Options{AllowHTTP: true, DialTimeout: time.Second})
	for _, url := range []string{
		"http://[::ffff:127.0.0.1]/",    // IPv4-mapped loopback
		"http://169.254.169.254/latest", // cloud metadata
		"http://0.0.0.0/",
		"http://10.0.0.1/",
		"http://[fd00::1]/",        // unique local
		"http://[64:ff9b::a00:1]/", // NAT64 of 10.0.0.1
	} {
		res := public.Send(context.Background(), webhooks.Endpoint{URL: url, Secrets: []string{webhooks.NewSecret()}},
			webhooks.Message{ID: "msg_1"})
		if res.Outcome != webhooks.Refused || !errors.Is(res.Err, webhooks.ErrPrivateAddress) {
			t.Errorf("%s: %+v", url, res)
		}
	}
}

func TestSenderIsSafeForConcurrentUse(t *testing.T) {
	srv, hits := answering(t, http.StatusOK, nil)
	endpoint := webhooks.Endpoint{URL: srv.URL, Secrets: []string{webhooks.NewSecret()}}
	var wg sync.WaitGroup
	for range 32 {
		wg.Go(func() {
			if res := local.Send(context.Background(), endpoint, webhooks.Message{ID: "msg_1"}); res.Outcome != webhooks.Delivered {
				t.Errorf("%+v", res)
			}
		})
	}
	wg.Wait()
	local.CloseIdleConnections()
	if hits.Load() != 32 {
		t.Fatalf("%d of 32 arrived", hits.Load())
	}
}

func TestRetryEdges(t *testing.T) {
	if _, ok := (webhooks.Retry{Schedule: []time.Duration{}}).Next(1, time.Hour); ok {
		t.Error("an empty schedule retried")
	}
	r := webhooks.Retry{Jitter: 0.1}
	for range 100 {
		if got, _ := r.Next(1, time.Minute); got != time.Minute {
			t.Fatalf("Retry-After over a jittered 5s step: %v", got)
		}
	}
	wild := webhooks.Retry{Jitter: 50}
	for range 100 {
		if got, _ := wild.Next(4, 0); got < 0 || got > 4*time.Hour {
			t.Fatalf("jitter beyond 1 gave %v for a 2h step", got)
		}
	}
}

func TestSpecScheduleCannotBeChangedByItsCallers(t *testing.T) {
	webhooks.SpecSchedule()[0] = time.Hour
	if got, _ := (webhooks.Retry{}).Next(1, 0); got != 5*time.Second {
		t.Fatalf("changing a returned schedule changed the spec's: first wait %v", got)
	}
}

func TestRetryAfterIsDelaySecondsOnly(t *testing.T) {
	for _, value := range []string{"+120", "1.5", "-0"} {
		srv, _ := answering(t, http.StatusServiceUnavailable, http.Header{"Retry-After": {value}})
		res := local.Send(context.Background(), webhooks.Endpoint{URL: srv.URL, Secrets: []string{webhooks.NewSecret()}},
			webhooks.Message{ID: "msg_1"})
		if res.RetryAfter != 0 {
			t.Errorf("%q read as %v", value, res.RetryAfter)
		}
	}
	srv, _ := answering(t, http.StatusServiceUnavailable, http.Header{"Retry-After": {strings.Repeat("9", 30)}})
	res := local.Send(context.Background(), webhooks.Endpoint{URL: srv.URL, Secrets: []string{webhooks.NewSecret()}}, webhooks.Message{ID: "msg_1"})
	if res.RetryAfter != 365*24*time.Hour {
		t.Errorf("an overflowing delay read as %v", res.RetryAfter)
	}
}
