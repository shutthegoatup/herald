package twilio

import (
	"crypto/hmac"
	"crypto/sha1"
	"encoding/base64"
	"errors"
	"net/http/httptest"
	"net/url"
	"slices"
	"strings"
	"testing"

	"github.com/shutthegoatup/herald/sms"
)

// sign is Twilio's signature of a form posted to rawURL: the URL, then each parameter's name
// and value in name order, as HMAC-SHA1 in base64.
func sign(key, rawURL string, form url.Values) string {
	s := rawURL
	for _, k := range slices.Sorted(func(yield func(string) bool) {
		for k := range form {
			if !yield(k) {
				return
			}
		}
	}) {
		s += k + form.Get(k)
	}
	h := hmac.New(sha1.New, []byte(key))
	h.Write([]byte(s))
	return base64.StdEncoding.EncodeToString(h.Sum(nil))
}

func statusForm() url.Values {
	return url.Values{"MessageSid": {"SM1"}, "MessageStatus": {"undelivered"}, "ErrorCode": {"30006"}, "To": {"+447700900123"}}
}

func TestACallbackIsCheckedAgainstItsPublicURL(t *testing.T) {
	t.Parallel()
	c, err := NewCallbacks("token", "https://app.example/twilio/status")
	if err != nil {
		t.Fatal(err)
	}
	form := statusForm()
	// Behind a proxy, the request reaches the application on another host and scheme.
	r := httptest.NewRequest("POST", "http://10.0.0.5:8080/twilio/status?message=m1", strings.NewReader(form.Encode()))
	r.Header.Set("X-Twilio-Signature", sign("token", "https://app.example/twilio/status?message=m1", form))
	gotForm, query, err := c.Read(httptest.NewRecorder(), r)
	if err != nil {
		t.Fatal(err)
	}
	s, err := ParseStatus(gotForm, query)
	if err != nil {
		t.Fatal(err)
	}
	if s != (Status{Message: "m1", SID: "SM1", To: "+447700900123", State: "undelivered", ErrorCode: 30006}) || s.Kind() != sms.EventSuspectNumber {
		t.Errorf("ParseStatus = %+v, %v", s, s.Kind())
	}
}

func TestACallbackSignedForAnotherURLOrKeyIsRefused(t *testing.T) {
	t.Parallel()
	c, err := NewCallbacks("token", "https://app.example/twilio/status")
	if err != nil {
		t.Fatal(err)
	}
	form := statusForm()
	for name, sig := range map[string]string{
		"the request's own URL": sign("token", "http://10.0.0.5:8080/twilio/status?message=m1", form),
		"another message":       sign("token", "https://app.example/twilio/status?message=m2", form),
		"another key":           sign("other", "https://app.example/twilio/status?message=m1", form),
		"none":                  "",
	} {
		r := httptest.NewRequest("POST", "http://10.0.0.5:8080/twilio/status?message=m1", strings.NewReader(form.Encode()))
		r.Header.Set("X-Twilio-Signature", sig)
		if _, _, err := c.Read(httptest.NewRecorder(), r); !errors.Is(err, ErrSignature) {
			t.Errorf("signed with %s: %v, want ErrSignature", name, err)
		}
	}
	changed := statusForm()
	changed.Set("MessageStatus", "delivered")
	r := httptest.NewRequest("POST", "http://10.0.0.5:8080/twilio/status?message=m1", strings.NewReader(changed.Encode()))
	r.Header.Set("X-Twilio-Signature", sign("token", "https://app.example/twilio/status?message=m1", form))
	if _, _, err := c.Read(httptest.NewRecorder(), r); !errors.Is(err, ErrSignature) {
		t.Errorf("a changed body: %v, want ErrSignature", err)
	}
}

func TestAStatusSaysWhatCameOfTheMessage(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		state string
		code  int
		want  sms.EventKind
	}{
		{"queued", 0, sms.EventOther},
		{"sent", 0, sms.EventSent},
		{"delivered", 0, sms.EventDelivered},
		{"undelivered", 30003, sms.EventUnreachable},
		{"undelivered", 30005, sms.EventSuspectNumber},
		{"undelivered", 30006, sms.EventSuspectNumber},
		{"failed", 21614, sms.EventUndeliverable},
		{"failed", 21610, sms.EventOptedOut},
		{"undelivered", 30007, sms.EventFiltered},
		{"undelivered", 30008, sms.EventFailed},
		{"failed", 0, sms.EventFailed},
	} {
		if got := (Status{State: tc.state, ErrorCode: tc.code}).Kind(); got != tc.want {
			t.Errorf("%s %d: %v, want %v", tc.state, tc.code, got, tc.want)
		}
	}
}

func TestAStatusNeedsItsSIDAndState(t *testing.T) {
	t.Parallel()
	for _, change := range []func(url.Values){
		func(f url.Values) { f.Del("MessageSid") },
		func(f url.Values) { f.Del("MessageStatus") },
		func(f url.Values) { f.Set("ErrorCode", "x") },
	} {
		f := statusForm()
		change(f)
		if _, err := ParseStatus(f, nil); err == nil {
			t.Errorf("ParseStatus(%v): nil error", f)
		}
	}
	a, _ := ParseStatus(statusForm(), nil)
	f := statusForm()
	f.Set("MessageStatus", "failed")
	b, _ := ParseStatus(f, nil)
	if a.Key() == b.Key() {
		t.Errorf("two statuses of a message share the key %q", a.Key())
	}
}

func TestAnInboundTextOptsOutOrIn(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		body, optOut string
		want         sms.EventKind
	}{
		{" stop ", "", sms.EventOptedOut},
		{"Unsubscribe", "", sms.EventOptedOut},
		{"start", "", sms.EventOptedIn},
		{"UNSTOP", "", sms.EventOptedIn},
		{"please stop texting me", "", sms.EventOther},
		{"arrêt", "STOP", sms.EventOptedOut},
		{"oui", "START", sms.EventOptedIn},
		{"stop", "HELP", sms.EventOther},
	} {
		in, err := ParseInbound(url.Values{"MessageSid": {"SM1"}, "From": {"+447700900123"}, "Body": {tc.body}, "OptOutType": {tc.optOut}})
		if err != nil {
			t.Fatal(err)
		}
		if got := in.Kind(); got != tc.want {
			t.Errorf("%q %q: %v, want %v", tc.body, tc.optOut, got, tc.want)
		}
	}
	if _, err := ParseInbound(url.Values{"Body": {"stop"}}); err == nil {
		t.Error("ParseInbound without MessageSid and From: nil error")
	}
}

func TestNewCallbacksNeedsAKeyAndAnHTTPSURL(t *testing.T) {
	t.Parallel()
	for _, tc := range [][2]string{{"", "https://app.example/s"}, {"k", "http://app.example/s"}, {"k", "/s"}, {"k", "https://app.example/s#f"}} {
		if _, err := NewCallbacks(tc[0], tc[1]); err == nil {
			t.Errorf("NewCallbacks(%q, %q): nil error", tc[0], tc[1])
		}
	}
}
