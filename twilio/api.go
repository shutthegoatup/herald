package twilio

import (
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/shutthegoatup/herald"
	"github.com/shutthegoatup/herald/sms"
)

// APIConfig is the account an API reads.
type APIConfig struct {
	// AccountSID is the account's SID, AC…. Required.
	AccountSID string
	// Username and Password authenticate each request, as Config's. Required.
	Username, Password string
	// URL is the API's base URL. Default https://api.twilio.com.
	URL string
	// Client makes the requests. Default one that gives up after 10 seconds.
	Client *http.Client
}

// API reads the account's messages, to look up what came of a text, as a
// herald.TextLookup.
type API struct {
	cfg      APIConfig
	messages string
}

var _ herald.TextLookup = (*API)(nil)

// NewAPI returns the account's API.
func NewAPI(cfg APIConfig) (*API, error) {
	switch {
	case !strings.HasPrefix(cfg.AccountSID, "AC"):
		return nil, errors.New("twilio: APIConfig.AccountSID is required, AC…")
	case cfg.Username == "" || cfg.Password == "":
		return nil, errors.New("twilio: APIConfig.Username and Password are required")
	}
	if cfg.URL == "" {
		cfg.URL = "https://api.twilio.com"
	}
	if cfg.Client == nil {
		cfg.Client = &http.Client{Timeout: 10 * time.Second}
	}
	return &API{
		cfg:      cfg,
		messages: strings.TrimSuffix(cfg.URL, "/") + "/2010-04-01/Accounts/" + url.PathEscape(cfg.AccountSID) + "/Messages",
	}, nil
}

// message is Twilio's Message resource, as much of it as a lookup reads.
type message struct {
	SID                 string `json:"sid"`
	AccountSID          string `json:"account_sid"`
	MessagingServiceSID string `json:"messaging_service_sid"`
	From                string `json:"from"`
	To                  string `json:"to"`
	Body                string `json:"body"`
	Status              string `json:"status"`
	Direction           string `json:"direction"`
	ErrorCode           *int   `json:"error_code"`
	DateCreated         string `json:"date_created"`
}

// page is a page of the account's messages.
type page struct {
	Messages    []message `json:"messages"`
	NextPageURI string    `json:"next_page_uri"`
}

// matchWindow is how far from a text's SentAt the message Twilio made of it may say it
// was created, with the clocks' skew.
const matchWindow = 10 * time.Minute

// maxAnswer is the most of an answer read: a page of maxListed long texts.
const maxAnswer = 8 << 20

// maxListed is how many of a number's messages a lookup of an unknown text reads: one sent
// more than that doesn't find it.
const maxListed = 1000

// LookupText asks Twilio for the text: by its SID if herald has it, and otherwise among the
// messages Twilio sent its number since shortly before SentAt, as the one with its body made within minutes of
// SentAt, if there is exactly one. It returns the message's status as its status callback
// would have told it, with the same key. A message Twilio hasn't sent yet is found only on
// a later lookup, and one it failed without sending, or whose body a Messaging Service's
// Smart Encoding or Link Shortening changed, or redaction emptied, isn't found that way at
// all: the text stays unknown. Twilio limiting the requests' rate is an error wrapping herald.ErrProviderBusy.
func (a *API) LookupText(ctx context.Context, t herald.SentText) (herald.LookedUpText, error) {
	if t.ProviderID != "" {
		var m message
		found, err := a.get(ctx, a.messages+"/"+url.PathEscape(t.ProviderID)+".json", &m)
		if err != nil || !found {
			return herald.LookedUpText{}, wrap("reading message "+t.ProviderID, err)
		}
		return lookedUp(m), nil
	}
	m, found, err := a.find(ctx, t)
	if err != nil || !found {
		return herald.LookedUpText{}, wrap("finding text "+t.ID.String(), err)
	}
	return lookedUp(m), nil
}

// find is the one message Twilio made of the unknown text, if it is one.
func (a *API) find(ctx context.Context, t herald.SentText) (message, bool, error) {
	q := url.Values{
		"To": {t.Recipient},
		// An RFC 3339 time, as twilio-go sends it.
		"DateSent>": {t.SentAt.Add(-matchWindow).UTC().Format(time.RFC3339)},
		"PageSize":  {strconv.Itoa(maxListed)},
	}
	var p page
	listed, err := a.get(ctx, a.messages+".json?"+q.Encode(), &p)
	if err != nil {
		return message{}, false, err
	}
	if !listed {
		return message{}, false, errors.New("the account's messages aren't there: is APIConfig.AccountSID the account's?")
	}
	if p.NextPageURI != "" {
		return message{}, false, nil
	}
	var match message
	matches := 0
	for _, m := range p.Messages {
		created, err := time.Parse(time.RFC1123Z, m.DateCreated)
		if err != nil || !strings.HasPrefix(m.Direction, "outbound") || m.Body != t.Body ||
			created.Before(t.SentAt.Add(-matchWindow)) || created.After(t.SentAt.Add(matchWindow)) {
			continue
		}
		match = m
		matches++
	}
	return match, matches == 1, nil
}

// lookedUp is what Twilio's message says of the text.
func lookedUp(m message) herald.LookedUpText {
	got := herald.LookedUpText{Found: true, ProviderID: m.SID}
	if !sms.ValidNumber(m.To) || m.Status == "" {
		return got
	}
	s := Status{SID: m.SID, To: m.To, State: m.Status}
	if m.ErrorCode != nil {
		s.ErrorCode = *m.ErrorCode
	}
	// The payload a status callback of it would have kept.
	payload := url.Values{
		"AccountSid": {m.AccountSID}, "MessageSid": {m.SID}, "MessageStatus": {m.Status},
		"From": {m.From}, "To": {m.To},
	}
	if m.MessagingServiceSID != "" {
		payload.Set("MessagingServiceSid", m.MessagingServiceSID)
	}
	if s.ErrorCode != 0 {
		payload.Set("ErrorCode", strconv.Itoa(s.ErrorCode))
	}
	ev := herald.TextEvent{
		Provider: Provider, Key: s.Key(), Kind: s.Kind(), ProviderID: s.SID, Number: s.To,
		ProviderStatus: s.State, Code: s.ErrorCode, Payload: []byte(payload.Encode()),
	}
	// OccurredAt stays zero, as the callback's: Twilio says when the message last changed,
	// not when its status did.
	got.Events = []herald.TextEvent{ev}
	return got
}

// get reads the resource into out, and says whether Twilio has it.
func (a *API) get(ctx context.Context, u string, out any) (bool, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
	if err != nil {
		return false, err
	}
	req.SetBasicAuth(a.cfg.Username, a.cfg.Password)
	req.Header.Set("Accept", "application/json")
	resp, err := a.cfg.Client.Do(req)
	if err != nil {
		return false, err
	}
	defer resp.Body.Close()
	answer, err := io.ReadAll(io.LimitReader(resp.Body, maxAnswer+1))
	if err != nil {
		return false, fmt.Errorf("reading the answer: %w", err)
	}
	if len(answer) > maxAnswer {
		return false, fmt.Errorf("an answer over %d bytes", maxAnswer)
	}
	if resp.StatusCode != http.StatusOK {
		var e struct {
			Code    int    `json:"code"`
			Message string `json:"message"`
		}
		_ = json.Unmarshal(answer, &e)
		apiErr := &Error{Status: resp.StatusCode, Code: e.Code, Message: e.Message}
		switch {
		// A 404 without Twilio's code is the URL's, not the message's.
		case resp.StatusCode == http.StatusNotFound && e.Code == 20404:
			return false, nil
		case resp.StatusCode == http.StatusTooManyRequests || e.Code == 20429:
			return false, fmt.Errorf("%w: %w", herald.ErrProviderBusy, apiErr)
		}
		return false, apiErr
	}
	if err := json.Unmarshal(answer, out); err != nil {
		return false, fmt.Errorf("reading the answer: %w", err)
	}
	return true, nil
}

func wrap(what string, err error) error {
	if err == nil {
		return nil
	}
	return fmt.Errorf("twilio: %s: %w", what, err)
}
