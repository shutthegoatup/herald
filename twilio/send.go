package twilio

import (
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptrace"
	"net/url"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/shutthegoatup/herald/sms"
)

// Config is the account a Sender sends from.
type Config struct {
	// AccountSID is the account's SID, AC…. Required.
	AccountSID string
	// Username and Password authenticate each request: an API key's SID and secret, or the
	// account's SID and auth token. Required.
	Username, Password string
	// From is the sending number, in E.164 form, or MessagingServiceSID the Messaging
	// Service that picks one. One of them is required.
	From                string
	MessagingServiceSID string
	// StatusCallback is the public https URL that receives each message's status, where
	// the application mounts Callbacks. Each message's ID is added to it as the query
	// parameter "message". Required.
	StatusCallback string
	// URL is the API's base URL. Default https://api.twilio.com.
	URL string
	// Client makes the requests. Default a client with no timeout of its own: the send's
	// context bounds it.
	Client *http.Client
}

// Sender sends texts through Twilio. It is safe for concurrent use.
type Sender struct {
	cfg      Config
	endpoint string
	callback *url.URL
	client   *http.Client
}

// NewSender returns a Sender for the account.
func NewSender(cfg Config) (*Sender, error) {
	switch {
	case !strings.HasPrefix(cfg.AccountSID, "AC"):
		return nil, errors.New("twilio: Config.AccountSID is required, AC…")
	case cfg.Username == "" || cfg.Password == "":
		return nil, errors.New("twilio: Config.Username and Password are required")
	case (cfg.From == "") == (cfg.MessagingServiceSID == ""):
		return nil, errors.New("twilio: one of Config.From and MessagingServiceSID is required")
	}
	callback, err := url.Parse(cfg.StatusCallback)
	if err != nil || callback.Scheme != "https" || callback.Host == "" {
		return nil, errors.New("twilio: Config.StatusCallback must be an https URL")
	}
	if cfg.URL == "" {
		cfg.URL = "https://api.twilio.com"
	}
	client := cfg.Client
	if client == nil {
		client = &http.Client{}
	}
	return &Sender{
		cfg:      cfg,
		endpoint: strings.TrimSuffix(cfg.URL, "/") + "/2010-04-01/Accounts/" + url.PathEscape(cfg.AccountSID) + "/Messages.json",
		callback: callback,
		client:   client,
	}, nil
}

// maxValidity is the longest Twilio queues a message, in seconds.
const maxValidity = 36000

// Send sends the message, and says what Twilio's answer means for it. ctx bounds the send;
// one that ends after the request was written is Unknown.
func (s *Sender) Send(ctx context.Context, m sms.Message) sms.Result {
	start := time.Now()
	res := s.send(ctx, m)
	res.Duration = time.Since(start)
	return res
}

func (s *Sender) send(ctx context.Context, m sms.Message) sms.Result {
	if err := m.Validate(); err != nil {
		return sms.Result{Outcome: sms.Invalid, Err: err}
	}
	form := url.Values{"To": {m.To}, "Body": {m.Body}, "StatusCallback": {s.callbackFor(m.ID)}}
	if s.cfg.MessagingServiceSID != "" {
		form.Set("MessagingServiceSid", s.cfg.MessagingServiceSID)
	} else {
		form.Set("From", s.cfg.From)
	}
	if !m.NotAfter.IsZero() {
		left := int(time.Until(m.NotAfter) / time.Second)
		if left < 1 {
			return sms.Result{Outcome: sms.Invalid, Err: fmt.Errorf("%w: it is past NotAfter", sms.ErrMessage)}
		}
		form.Set("ValidityPeriod", strconv.Itoa(min(left, maxValidity)))
	}
	var wrote atomic.Bool
	trace := &httptrace.ClientTrace{WroteRequest: func(httptrace.WroteRequestInfo) { wrote.Store(true) }}
	req, err := http.NewRequestWithContext(httptrace.WithClientTrace(ctx, trace), http.MethodPost, s.endpoint, strings.NewReader(form.Encode()))
	if err != nil {
		return sms.Result{Outcome: sms.Invalid, Err: fmt.Errorf("%w: %w", sms.ErrMessage, err)}
	}
	req.SetBasicAuth(s.cfg.Username, s.cfg.Password)
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	req.Header.Set("Accept", "application/json")
	resp, err := s.client.Do(req)
	if err != nil {
		switch {
		// Even a write that failed may have left whole: a small request fits in one packet.
		case wrote.Load():
			return sms.Result{Outcome: sms.Unknown, Err: fmt.Errorf("twilio: the answer to a sent request was lost: %w", err)}
		case ctx.Err() != nil:
			return sms.Result{Outcome: sms.Cancelled, Err: context.Cause(ctx)}
		default:
			return sms.Result{Outcome: sms.Deferred, Provider: true, Err: fmt.Errorf("twilio: %w", err)}
		}
	}
	defer resp.Body.Close()
	body, readErr := io.ReadAll(io.LimitReader(resp.Body, 64<<10))
	if resp.StatusCode == http.StatusCreated || resp.StatusCode == http.StatusOK {
		// The status says Twilio took it, whatever became of the body.
		var created struct {
			SID string `json:"sid"`
		}
		_ = json.Unmarshal(body, &created)
		return sms.Result{Outcome: sms.Accepted, ID: created.SID, Status: resp.StatusCode}
	}
	var apiErr struct {
		Code    int    `json:"code"`
		Message string `json:"message"`
	}
	if readErr == nil {
		_ = json.Unmarshal(body, &apiErr)
	}
	res := classify(resp.StatusCode, apiErr.Code)
	res.Status, res.Code = resp.StatusCode, apiErr.Code
	res.Err = &Error{Status: resp.StatusCode, Code: apiErr.Code, Message: apiErr.Message}
	return res
}

// callbackFor is the status callback URL for a message.
func (s *Sender) callbackFor(id string) string {
	u := *s.callback
	q := u.Query()
	q.Set(messageParam, id)
	u.RawQuery = q.Encode()
	return u.String()
}

// messageParam is the status callback's query parameter that names the message.
const messageParam = "message"

// classify says what an error answer from Twilio means for the message: by its error code
// first, since one status covers many causes, then by its status. Codes at
// https://www.twilio.com/docs/api/errors.
func classify(status, code int) sms.Result {
	switch code {
	case 21610, 30630: // the recipient texted STOP
		return sms.Result{Outcome: sms.Rejected, Cause: sms.CauseOptedOut}
	case 21211, 21614: // not a valid number; not a mobile number
		return sms.Result{Outcome: sms.Rejected, Cause: sms.CauseNumber}
	case 21602, 21617, 21619: // no body; too long; nothing to send
		return sms.Result{Outcome: sms.Invalid}
	case 20003, 20005, 21212: // credentials; an account not active; a From that isn't a number
		return sms.Result{Outcome: sms.Refused, Provider: true}
	case 20429: // the account's concurrency, refused before it was processed
		return sms.Result{Outcome: sms.Deferred, Provider: true}
	case 14107: // more than 30 texts between the two numbers in 30 seconds
		return sms.Result{Outcome: sms.Deferred}
	}
	switch {
	case status == http.StatusUnauthorized || status == http.StatusForbidden:
		return sms.Result{Outcome: sms.Refused, Provider: true}
	case status == http.StatusTooManyRequests:
		return sms.Result{Outcome: sms.Deferred, Provider: true}
	case status == http.StatusBadGateway || status == http.StatusServiceUnavailable || status == http.StatusGatewayTimeout:
		// In front of Twilio's application, which hasn't seen the request.
		return sms.Result{Outcome: sms.Deferred, Provider: true}
	case status >= 500:
		// Its own error, which doesn't say the message wasn't made.
		return sms.Result{Outcome: sms.Unknown}
	}
	return sms.Result{Outcome: sms.Refused}
}

// Error is an error answer from Twilio.
type Error struct {
	// Status is the HTTP status.
	Status int
	// Code is Twilio's error code, 0 if it gave none.
	Code int
	// Message is what Twilio said.
	Message string
}

func (e *Error) Error() string {
	if e.Code == 0 {
		return fmt.Sprintf("twilio: %d %s", e.Status, http.StatusText(e.Status))
	}
	return fmt.Sprintf("twilio: %d, error %d: %s", e.Status, e.Code, e.Message)
}
