package twilio

import (
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"

	"github.com/twilio/twilio-go/client"

	"github.com/shutthegoatup/herald/sms"
)

// ErrSignature is a callback whose signature isn't Twilio's for its URL and body.
var ErrSignature = errors.New("twilio: the callback's signature doesn't match")

// maxCallback bounds a callback's body: Twilio's are a few hundred bytes.
const maxCallback = 64 << 10

// Callbacks checks and reads the callbacks Twilio sends to one URL.
type Callbacks struct {
	validator client.RequestValidator
	public    *url.URL
}

// NewCallbacks returns Callbacks for the public https URL Twilio sends them to, such as
// Config.StatusCallback, signed with key: the account's auth token, or the webhooks'
// shared key if they are signed with one.
func NewCallbacks(key, publicURL string) (*Callbacks, error) {
	if key == "" {
		return nil, errors.New("twilio: a callback key is required")
	}
	u, err := url.Parse(publicURL)
	if err != nil || u.Scheme != "https" || u.Host == "" || u.Fragment != "" {
		return nil, errors.New("twilio: a callback URL must be an https URL without a fragment")
	}
	u.RawQuery = ""
	return &Callbacks{validator: client.NewRequestValidator(key), public: u}, nil
}

// Read reads r's body, checks its signature against the public URL with r's query, and
// returns its form and query. A signature that doesn't match is ErrSignature.
func (c *Callbacks) Read(w http.ResponseWriter, r *http.Request) (form, query url.Values, err error) {
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxCallback))
	if err != nil {
		return nil, nil, fmt.Errorf("twilio: reading the callback: %w", err)
	}
	signed := *c.public
	signed.RawQuery = r.URL.RawQuery
	algorithm := client.GetSignatureAlgorithm(r.Header.Get(client.SignatureSettingsHeader))
	if !c.validator.ValidateBodyWithAlgorithm(signed.String(), body, r.Header.Get(client.SignatureHeader), algorithm) {
		return nil, nil, ErrSignature
	}
	if form, err = url.ParseQuery(string(body)); err != nil {
		return nil, nil, fmt.Errorf("twilio: the callback's body: %w", err)
	}
	return form, r.URL.Query(), nil
}

// Status is a message's status callback.
type Status struct {
	// Message is the message's ID, as Sender put it in the callback's URL; empty for a
	// message herald didn't send.
	Message string
	// SID is Twilio's id for the message.
	SID string
	// To is the recipient's number.
	To string
	// State is Twilio's status: queued, sent, delivered, undelivered, failed and others.
	State string
	// ErrorCode is Twilio's error code for an undelivered or failed message, 0 if none.
	ErrorCode int
}

// ParseStatus reads a status callback's form and query, as Read returns them.
func ParseStatus(form, query url.Values) (Status, error) {
	s := Status{
		Message: query.Get(messageParam),
		SID:     form.Get("MessageSid"),
		To:      form.Get("To"),
		State:   form.Get("MessageStatus"),
	}
	if s.SID == "" || s.State == "" {
		return Status{}, errors.New("twilio: a status callback without MessageSid and MessageStatus")
	}
	if code := form.Get("ErrorCode"); code != "" {
		n, err := strconv.Atoi(code)
		if err != nil {
			return Status{}, fmt.Errorf("twilio: the status callback's ErrorCode %q", code)
		}
		s.ErrorCode = n
	}
	return s, nil
}

// Key identifies the status among Twilio's callbacks: one sent again has the same.
func (s Status) Key() string {
	return s.SID + ":" + s.State + ":" + strconv.Itoa(s.ErrorCode)
}

// Kind says what the status means for the message and its number.
func (s Status) Kind() sms.EventKind {
	switch s.State {
	case "sent":
		return sms.EventSent
	case "delivered":
		return sms.EventDelivered
	}
	if s.State != "undelivered" && s.State != "failed" {
		return sms.EventOther
	}
	switch s.ErrorCode {
	case 21610, 30630: // the recipient texted STOP
		return sms.EventOptedOut
	case 30003: // the handset is off or out of coverage
		return sms.EventUnreachable
	// The carrier doesn't know the number; a landline, or a carrier the sender can't reach.
	case 30005, 30006:
		return sms.EventSuspectNumber
	case 21211, 21614: // not a valid number; not a mobile
		return sms.EventUndeliverable
	case 30007, 30032, 30034: // carrier filtering; toll-free unverified; 10DLC unregistered
		return sms.EventFiltered
	}
	return sms.EventFailed
}

// Inbound is a text a recipient sent to a sending number.
type Inbound struct {
	SID  string
	From string
	To   string
	Body string
	// OptOutType is STOP, START or HELP when Twilio's Advanced Opt-Out took the text for
	// one; empty otherwise.
	OptOutType string
}

// ParseInbound reads an incoming message webhook's form, as Read returns it.
func ParseInbound(form url.Values) (Inbound, error) {
	in := Inbound{
		SID:        form.Get("MessageSid"),
		From:       form.Get("From"),
		To:         form.Get("To"),
		Body:       form.Get("Body"),
		OptOutType: form.Get("OptOutType"),
	}
	if in.SID == "" || in.From == "" {
		return Inbound{}, errors.New("twilio: an incoming message without MessageSid and From")
	}
	return in, nil
}

// Twilio's default opt-out and opt-in keywords, which it acts on unless the account has
// Advanced Opt-Out, whose own keywords come as OptOutType.
var (
	stopWords  = []string{"STOP", "STOPALL", "UNSUBSCRIBE", "CANCEL", "END", "QUIT", "REVOKE", "OPTOUT"}
	startWords = []string{"START", "YES", "UNSTOP"}
)

// Kind says whether the text opts its sender out or back in: by OptOutType when Twilio
// gave one, otherwise by Twilio's default keywords, the whole text in any case.
func (in Inbound) Kind() sms.EventKind {
	word := strings.ToUpper(strings.TrimSpace(in.OptOutType))
	if word == "" {
		word = strings.ToUpper(strings.TrimSpace(in.Body))
		switch {
		case slices.Contains(stopWords, word):
			word = "STOP"
		case slices.Contains(startWords, word):
			word = "START"
		}
	}
	switch word {
	case "STOP":
		return sms.EventOptedOut
	case "START":
		return sms.EventOptedIn
	}
	return sms.EventOther
}
