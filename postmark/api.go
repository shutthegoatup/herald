package postmark

import (
	"bytes"
	"context"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/shutthegoatup/herald"
	"github.com/shutthegoatup/herald/email"
)

// APIURL is Postmark's API.
const APIURL = "https://api.postmarkapp.com"

// APIConfig configures an API.
type APIConfig struct {
	// Token is the server's API token. Required.
	Token string
	// Stream is the message stream the server sends on. Default "outbound", the default
	// transactional stream. Postmark suppresses an address on each stream apart, and herald
	// across them all: a reactivation on any stream clears herald's suppression on
	// Postmark's word.
	Stream string
	// URL is the API's. Default APIURL.
	URL string
	// Client makes the requests. Default one that gives up after 10 seconds.
	Client *http.Client
}

// API is Postmark's API for a server's message stream: it clears Postmark's suppressions
// with herald's, as a herald.ProviderSuppressions, and looks up what came of an email, as a
// herald.EmailLookup.
type API struct {
	token, url, stream string
	client             *http.Client
}

// NewAPI returns the API of the stream.
func NewAPI(cfg APIConfig) (*API, error) {
	if cfg.Token == "" {
		return nil, errors.New("postmark: APIConfig.Token is required")
	}
	if cfg.Stream == "" {
		cfg.Stream = "outbound"
	}
	if cfg.URL == "" {
		cfg.URL = APIURL
	}
	if cfg.Client == nil {
		cfg.Client = &http.Client{Timeout: 10 * time.Second}
	}
	return &API{token: cfg.Token, url: strings.TrimSuffix(cfg.URL, "/"), stream: cfg.Stream, client: cfg.Client}, nil
}

// ErrKept is a suppression Postmark refused to clear, as one for a spam complaint, which
// only Postmark's support clears.
var ErrKept = errors.New("postmark: Postmark kept the suppression")

type suppression struct {
	EmailAddress string
	Status       string `json:",omitempty"`
	Message      string `json:",omitempty"`
}

type suppressions struct{ Suppressions []suppression }

// apiError is the body of Postmark's answer to a request it refused.
type apiError struct {
	ErrorCode int
	Message   string
}

// Unsuppress clears Postmark's suppression of the address, and succeeds if there was none.
// It returns ErrKept if Postmark refused to clear it.
func (a *API) Unsuppress(ctx context.Context, addr string) error {
	var got suppressions
	err := a.do(ctx, http.MethodPost, "/message-streams/"+url.PathEscape(a.stream)+"/suppressions/delete",
		suppressions{Suppressions: []suppression{{EmailAddress: addr}}}, &got)
	if err != nil {
		return fmt.Errorf("postmark: clearing a suppression: %w", err)
	}
	for _, r := range got.Suppressions {
		if !strings.EqualFold(r.EmailAddress, addr) {
			continue
		}
		if r.Status == "Deleted" {
			return nil
		}
		return fmt.Errorf("%w of %s: %s %s", ErrKept, addr, r.Status, r.Message)
	}
	return fmt.Errorf("postmark: the answer to clearing a suppression doesn't name %s", addr)
}

// maxAnswer bounds an answer read from the API.
const maxAnswer = 4 << 20

// do sends the request, with in as its JSON body if it isn't nil, and reads a 200's body
// into out, returning the raw body.
func (a *API) do(ctx context.Context, method, path string, in, out any) error {
	_, err := a.doRaw(ctx, method, path, in, out)
	return err
}

func (a *API) doRaw(ctx context.Context, method, path string, in, out any) ([]byte, error) {
	var body io.Reader
	if in != nil {
		b, err := json.Marshal(in)
		if err != nil {
			return nil, err
		}
		body = bytes.NewReader(b)
	}
	req, err := http.NewRequestWithContext(ctx, method, a.url+path, body)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Accept", "application/json")
	if in != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	req.Header.Set("X-Postmark-Server-Token", a.token)
	resp, err := a.client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	answer, err := io.ReadAll(io.LimitReader(resp.Body, maxAnswer))
	if err != nil {
		return nil, fmt.Errorf("reading the answer: %w", err)
	}
	if resp.StatusCode != http.StatusOK {
		err := errors.New(resp.Status)
		var e apiError
		if json.Unmarshal(answer, &e) == nil && e.Message != "" {
			err = fmt.Errorf("%s: error %d: %s", resp.Status, e.ErrorCode, e.Message)
		}
		// As postmark.js's RateLimitExceededError and ServiceUnavailablerError.
		if resp.StatusCode == http.StatusTooManyRequests || resp.StatusCode == http.StatusServiceUnavailable {
			err = fmt.Errorf("%w: %w", herald.ErrProviderBusy, err)
		}
		return nil, err
	}
	if err := json.Unmarshal(answer, out); err != nil {
		return nil, fmt.Errorf("reading the answer: %w", err)
	}
	return answer, nil
}

// outbound is a page of Postmark's outbound message search.
type outbound struct {
	TotalCount int
	Messages   []struct {
		MessageID string
		Status    string
	}
}

// details is an outbound message's details: what Postmark has done with it.
type details struct {
	MessageID     string
	Status        string
	MessageEvents []messageEvent
}

type messageEvent struct {
	Recipient  string
	Type       string
	ReceivedAt string
	Details    struct {
		DeliveryMessage string
		BounceID        bounceID
	}
}

// bounceID is a bounce's ID in a message's events, which postmark.js has as a number and
// postmark-dotnet as a string: either is read.
type bounceID string

func (b *bounceID) UnmarshalJSON(data []byte) error {
	switch v := jsontext.Value(data); v.Kind() {
	case '0':
		*b = bounceID(v)
	case '"':
		var s string
		if err := json.Unmarshal(v, &s); err != nil {
			return err
		}
		*b = bounceID(s)
	case 'n':
	default:
		return fmt.Errorf("postmark: a BounceID of %s", v)
	}
	return nil
}

// LookupEmail asks Postmark for the email, by the metadata Sender set, and returns its
// deliveries and bounces as the webhooks would have told them, with the same keys. An
// email sent other than through Sender isn't found.
func (a *API) LookupEmail(ctx context.Context, e herald.SentEmail) (herald.LookedUp, error) {
	q := url.Values{
		"count": {"1"}, "offset": {"0"}, "messagestream": {a.stream},
		"metadata_" + MetadataKey: {e.ID.String()},
	}
	var found outbound
	if err := a.do(ctx, http.MethodGet, "/messages/outbound?"+q.Encode(), nil, &found); err != nil {
		return herald.LookedUp{}, fmt.Errorf("postmark: searching for email %s: %w", e.ID, err)
	}
	if len(found.Messages) == 0 {
		return herald.LookedUp{}, nil
	}
	msg := found.Messages[0].MessageID
	var d details
	if err := a.do(ctx, http.MethodGet, "/messages/outbound/"+url.PathEscape(msg)+"/details", nil, &d); err != nil {
		return herald.LookedUp{}, fmt.Errorf("postmark: reading message %s: %w", msg, err)
	}
	got := herald.LookedUp{Found: true}
	for _, me := range d.MessageEvents {
		switch me.Type {
		case "Delivered":
			payload, err := json.Marshal(me)
			if err != nil {
				return herald.LookedUp{}, err
			}
			ev := herald.EmailEvent{
				Provider: Provider, Key: deliveryKey(msg, me.Recipient), Kind: herald.EventDelivered, Message: e.ID,
				Recipient: me.Recipient, Detail: me.Details.DeliveryMessage, OccurredAt: parseTime(me.ReceivedAt), Payload: payload,
			}
			ev.Status, _ = email.ReplyStatus(me.Details.DeliveryMessage)
			got.Events = append(got.Events, ev)
		case "Bounced":
			if me.Details.BounceID == "" {
				continue
			}
			ev, ok, err := a.bounce(ctx, string(me.Details.BounceID))
			if err != nil {
				return herald.LookedUp{}, err
			}
			if ok {
				ev.Message = e.ID
				got.Events = append(got.Events, ev)
			}
		}
	}
	return got, nil
}

// bounce reads one of Postmark's bounces, or spam complaints, as its webhook would have
// told it.
func (a *API) bounce(ctx context.Context, id string) (herald.EmailEvent, bool, error) {
	var w webhook
	raw, err := a.doRaw(ctx, http.MethodGet, "/bounces/"+url.PathEscape(id), nil, &w)
	if err != nil {
		return herald.EmailEvent{}, false, fmt.Errorf("postmark: reading bounce %s: %w", id, err)
	}
	if w.RecordType == "" {
		w.RecordType = "Bounce"
	}
	ev, ok, err := w.event()
	if err != nil || !ok {
		return herald.EmailEvent{}, false, err
	}
	ev.Payload = raw
	return ev, true, nil
}
