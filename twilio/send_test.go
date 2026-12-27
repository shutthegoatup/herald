package twilio

import (
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"testing"
	"time"

	"github.com/shutthegoatup/herald/sms"
)

func newSender(t *testing.T, h http.HandlerFunc, change ...func(*Config)) *Sender {
	t.Helper()
	srv := httptest.NewServer(h)
	t.Cleanup(srv.Close)
	cfg := Config{
		AccountSID: "AC123", Username: "SK1", Password: "secret", From: "+15005550006",
		StatusCallback: "https://app.example/twilio/status?env=test", URL: srv.URL,
	}
	for _, f := range change {
		f(&cfg)
	}
	s, err := NewSender(cfg)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func text() sms.Message {
	return sms.Message{ID: "01938a6e-7c4e-7000-8000-000000000001", To: "+447700900123", Body: "Your code is 123456"}
}

func TestASendIsAccepted(t *testing.T) {
	t.Parallel()
	var got url.Values
	s := newSender(t, func(w http.ResponseWriter, r *http.Request) {
		user, pass, _ := r.BasicAuth()
		if r.Method != http.MethodPost || r.URL.Path != "/2010-04-01/Accounts/AC123/Messages.json" || user != "SK1" || pass != "secret" {
			t.Errorf("%s %s as %s:%s", r.Method, r.URL.Path, user, pass)
		}
		_ = r.ParseForm()
		got = r.PostForm
		w.WriteHeader(http.StatusCreated)
		_, _ = w.Write([]byte(`{"sid": "SM1", "status": "queued"}`))
	})
	m := text()
	m.NotAfter = time.Now().Add(10 * time.Minute)
	res := s.Send(t.Context(), m)
	if res.Outcome != sms.Accepted || res.ID != "SM1" || res.Err != nil || res.Status != http.StatusCreated {
		t.Fatalf("Send = %+v", res)
	}
	if got.Get("To") != m.To || got.Get("Body") != m.Body || got.Get("From") != "+15005550006" || got.Has("MessagingServiceSid") {
		t.Errorf("sent %v", got)
	}
	callback, _ := url.Parse(got.Get("StatusCallback"))
	if callback.Host != "app.example" || callback.Query().Get("message") != m.ID || callback.Query().Get("env") != "test" {
		t.Errorf("StatusCallback %q, want the configured URL naming the message", got.Get("StatusCallback"))
	}
	if v, _ := strconv.Atoi(got.Get("ValidityPeriod")); v < 590 || v > 600 {
		t.Errorf("ValidityPeriod %q, want what is left until NotAfter", got.Get("ValidityPeriod"))
	}
}

func TestAMessagingServicePicksTheNumber(t *testing.T) {
	t.Parallel()
	var got url.Values
	s := newSender(t, func(w http.ResponseWriter, r *http.Request) {
		_ = r.ParseForm()
		got = r.PostForm
		w.WriteHeader(http.StatusCreated)
		_, _ = w.Write([]byte(`{"sid": "SM2"}`))
	}, func(c *Config) { c.From, c.MessagingServiceSID = "", "MG1" })
	m := text()
	m.NotAfter = time.Now().Add(30 * 24 * time.Hour)
	if res := s.Send(t.Context(), m); res.Outcome != sms.Accepted || res.ID != "SM2" {
		t.Fatalf("Send = %+v", res)
	}
	if got.Get("MessagingServiceSid") != "MG1" || got.Has("From") || got.Get("ValidityPeriod") != "36000" {
		t.Errorf("sent %v, want the service, and Twilio's longest validity", got)
	}
}

func TestTwiliosErrorsSayWhatTheyMean(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		status, code int
		want         sms.Outcome
		provider     bool
		cause        sms.Cause
	}{
		{400, 21610, sms.Rejected, false, sms.CauseOptedOut},
		{400, 21211, sms.Rejected, false, sms.CauseNumber},
		{400, 21614, sms.Rejected, false, sms.CauseNumber},
		{400, 21617, sms.Invalid, false, sms.CauseUnknown},
		{401, 20003, sms.Refused, true, sms.CauseUnknown},
		{403, 0, sms.Refused, true, sms.CauseUnknown},
		{400, 21212, sms.Refused, true, sms.CauseUnknown},
		{400, 21659, sms.Refused, true, sms.CauseUnknown},
		{400, 21606, sms.Refused, true, sms.CauseUnknown},
		{400, 21705, sms.Refused, true, sms.CauseUnknown},
		{404, 20404, sms.Refused, true, sms.CauseUnknown},
		{404, 0, sms.Refused, true, sms.CauseUnknown},
		{400, 21611, sms.Deferred, true, sms.CauseUnknown},
		{400, 21408, sms.Refused, false, sms.CauseUnknown},
		{429, 20429, sms.Deferred, true, sms.CauseUnknown},
		{400, 14107, sms.Deferred, false, sms.CauseUnknown},
		{503, 0, sms.Deferred, true, sms.CauseUnknown},
		{502, 0, sms.Unknown, false, sms.CauseUnknown},
		{504, 0, sms.Unknown, false, sms.CauseUnknown},
		{500, 0, sms.Unknown, false, sms.CauseUnknown},
		{302, 0, sms.Refused, true, sms.CauseUnknown},
		{400, 99999, sms.Refused, false, sms.CauseUnknown},
	} {
		s := newSender(t, func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(tc.status)
			if tc.code != 0 {
				_, _ = w.Write([]byte(`{"code": ` + strconv.Itoa(tc.code) + `, "message": "no", "status": ` + strconv.Itoa(tc.status) + `}`))
			}
		})
		res := s.Send(t.Context(), text())
		var apiErr *Error
		if res.Outcome != tc.want || res.Provider != tc.provider || res.Cause != tc.cause || res.Code != tc.code || !errors.As(res.Err, &apiErr) {
			t.Errorf("%d %d: %+v, want %v provider %t %v", tc.status, tc.code, res, tc.want, tc.provider, tc.cause)
		}
	}
}

func TestASuccessThatNamesNoMessageIsUnknown(t *testing.T) {
	t.Parallel()
	for name, h := range map[string]http.HandlerFunc{
		"200": func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte(`{"sid": "SM1"}`)) },
		"201 without a sid": func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusCreated)
			_, _ = w.Write([]byte(`<html>`))
		},
	} {
		if res := newSender(t, h).Send(t.Context(), text()); res.Outcome != sms.Unknown {
			t.Errorf("%s: %+v, want unknown", name, res)
		}
	}
}

func TestARedirectIsntFollowed(t *testing.T) {
	t.Parallel()
	var gets int
	s := newSender(t, func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			gets++
			_, _ = w.Write([]byte(`{"messages": []}`))
			return
		}
		http.Redirect(w, r, "/elsewhere", http.StatusFound)
	})
	if res := s.Send(t.Context(), text()); res.Outcome != sms.Refused || !res.Provider || gets != 0 {
		t.Errorf("Send = %+v after %d GETs, want refused, the provider's, unfollowed", res, gets)
	}
}

// rewinding stands for a transport that sends the request again on a fresh connection.
type rewinding struct{ next http.RoundTripper }

func (r rewinding) RoundTrip(req *http.Request) (*http.Response, error) {
	_, _ = io.Copy(io.Discard, req.Body)
	body, err := req.GetBody()
	if err != nil {
		return nil, err
	}
	again := req.Clone(req.Context())
	again.Body = body
	return r.next.RoundTrip(again)
}

func TestARequestCanBeSentAgainWhole(t *testing.T) {
	t.Parallel()
	var got string
	s := newSender(t, func(w http.ResponseWriter, r *http.Request) {
		_ = r.ParseForm()
		got = r.PostForm.Get("Body")
		w.WriteHeader(http.StatusCreated)
		_, _ = w.Write([]byte(`{"sid": "SM1"}`))
	}, func(c *Config) { c.Client = &http.Client{Transport: rewinding{http.DefaultTransport}} })
	if res := s.Send(t.Context(), text()); res.Outcome != sms.Accepted || got != text().Body {
		t.Errorf("Send = %+v, body %q: a transport must be able to send the request again", res, got)
	}
}

func TestASendThatReachedNothingIsDeferred(t *testing.T) {
	t.Parallel()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := l.Addr().String()
	_ = l.Close()
	s, err := NewSender(Config{AccountSID: "AC1", Username: "u", Password: "p", From: "+15005550006", StatusCallback: "https://app.example/s", URL: "http://" + addr})
	if err != nil {
		t.Fatal(err)
	}
	if res := s.Send(t.Context(), text()); res.Outcome != sms.Deferred || !res.Provider {
		t.Errorf("Send to nothing = %+v, want deferred, the provider's", res)
	}
}

func TestALostAnswerIsUnknown(t *testing.T) {
	t.Parallel()
	s := newSender(t, func(w http.ResponseWriter, r *http.Request) {
		_ = r.ParseForm()
		conn, _, err := http.NewResponseController(w).Hijack()
		if err != nil {
			t.Error(err)
			return
		}
		_ = conn.Close()
	})
	if res := s.Send(t.Context(), text()); res.Outcome != sms.Unknown {
		t.Errorf("Send = %+v, want unknown: the request was written", res)
	}
}

func TestAContextEndingSaysWhetherTheRequestLeft(t *testing.T) {
	t.Parallel()
	s := newSender(t, func(_ http.ResponseWriter, r *http.Request) {
		_ = r.ParseForm()
		<-r.Context().Done()
	})
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if res := s.Send(ctx, text()); res.Outcome != sms.Cancelled {
		t.Errorf("Send with an ended context = %+v, want cancelled", res)
	}
	ctx, cancel = context.WithDeadline(t.Context(), time.Now().Add(-time.Second))
	defer cancel()
	if res := s.Send(ctx, text()); res.Outcome != sms.Deferred || !res.Provider {
		t.Errorf("Send past its deadline = %+v, want deferred, the provider's", res)
	}
	ctx, cancel = context.WithTimeout(t.Context(), 200*time.Millisecond)
	defer cancel()
	if res := s.Send(ctx, text()); res.Outcome != sms.Unknown {
		t.Errorf("Send whose context ends awaiting the answer = %+v, want unknown", res)
	}
}

func TestAMessageThatCantBeSentIsntSent(t *testing.T) {
	t.Parallel()
	s := newSender(t, func(http.ResponseWriter, *http.Request) { t.Error("a request was made") })
	bad := text()
	bad.To = "07700900123"
	late := text()
	late.NotAfter = time.Now().Add(-time.Second)
	for _, m := range []sms.Message{bad, late} {
		if res := s.Send(t.Context(), m); res.Outcome != sms.Invalid || !errors.Is(res.Err, sms.ErrMessage) {
			t.Errorf("Send(%+v) = %+v, want invalid", m, res)
		}
	}
}

func TestNewSenderRefusesAnIncompleteAccount(t *testing.T) {
	t.Parallel()
	ok := Config{AccountSID: "AC1", Username: "u", Password: "p", From: "+15005550006", StatusCallback: "https://app.example/s"}
	for _, change := range []func(*Config){
		func(c *Config) { c.AccountSID = "" },
		func(c *Config) { c.Password = "" },
		func(c *Config) { c.MessagingServiceSID = "MG1" },
		func(c *Config) { c.From = "" },
		func(c *Config) { c.StatusCallback = "http://app.example/s" },
		func(c *Config) { c.StatusCallback = "https://app.example/s#f" },
		func(c *Config) { c.StatusCallback = "https://app.example/s?message=x" },
	} {
		cfg := ok
		change(&cfg)
		if _, err := NewSender(cfg); err == nil {
			t.Errorf("NewSender(%+v): nil error", cfg)
		}
	}
	if _, err := NewSender(ok); err != nil {
		t.Error(err)
	}
}
