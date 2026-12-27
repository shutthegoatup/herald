package smtp2go

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/shutthegoatup/herald"
	"github.com/shutthegoatup/herald/email"
)

// APIURL is smtp2go's API, in the region of the account.
const APIURL = "https://api.smtp2go.com/v3"

// APIConfig configures an API.
type APIConfig struct {
	// Key is an API key allowed the activity and suppression endpoints. Required.
	Key string

	// URL is the API's, for another of smtp2go's regions. Default APIURL.
	URL string

	// Client sends the requests. Default an http.Client with a 10-second timeout.
	Client *http.Client
}

// API is smtp2go's API: it clears smtp2go's suppressions with herald's, as a
// herald.ProviderSuppressions, and looks up what came of an email, as a herald.EmailLookup.
// It is built from smtp2go's API reference, and not yet proven against its live API.
type API struct {
	key, url string
	client   *http.Client
	now      func() time.Time
}

// NewAPI returns the API.
func NewAPI(cfg APIConfig) (*API, error) {
	if cfg.Key == "" {
		return nil, errors.New("smtp2go: APIConfig.Key is required")
	}
	if cfg.URL == "" {
		cfg.URL = APIURL
	}
	if cfg.Client == nil {
		cfg.Client = &http.Client{Timeout: 10 * time.Second}
	}
	return &API{key: cfg.Key, url: strings.TrimSuffix(cfg.URL, "/"), client: cfg.Client, now: time.Now}, nil
}

// ErrKept is a suppression smtp2go keeps: of a spam complaint, a compliance block, or one
// it didn't clear.
var ErrKept = errors.New("smtp2go: smtp2go keeps its suppression")

var (
	// clearable are the suppression types Unsuppress clears: not spam complaints, which only
	// the recipient takes back, nor smtp2go's compliance blocks.
	clearable = []string{"bounce", "unsubscribe", "manual"}
	// allTypes are every type smtp2go suppresses by.
	allTypes = []string{"bounce", "unsubscribe", "manual", "spam", "compliance"}
)

type suppressionView struct {
	EmailAddress     string   `json:"email_address"`
	SuppressionTypes []string `json:"suppression_types"`
}

type suppressionResult struct {
	EmailAddress string `json:"email_address"`
	Reason       string `json:"reason"`
}

type suppressions struct {
	Data struct {
		Results []suppressionResult `json:"results"`
	} `json:"data"`
}

type suppressionRemove struct {
	EmailAddress string   `json:"email_address"`
	Reasons      []string `json:"reasons"`
}

type removed struct {
	Data struct {
		Suppressions []struct {
			EmailAddress string `json:"email_address"`
			Reason       string `json:"reason"`
			Removed      bool   `json:"removed"`
		} `json:"suppressions"`
	} `json:"data"`
}

// Unsuppress clears smtp2go's suppressions of the address for a bounce, an unsubscribe or
// by hand, and succeeds if smtp2go then suppresses it no more. It returns ErrKept, having
// cleared what it could, if smtp2go still suppresses it: for a spam complaint, a compliance
// block, or one it didn't clear.
func (a *API) Unsuppress(ctx context.Context, addr string) error {
	held, err := a.suppressed(ctx, addr, clearable)
	if err != nil {
		return err
	}
	var reasons []string
	for _, r := range held {
		if r.Reason != "" {
			reasons = append(reasons, r.Reason)
		}
	}
	if len(reasons) > 0 {
		var got removed
		if err := a.do(ctx, "/suppression/remove", suppressionRemove{EmailAddress: addr, Reasons: reasons}, &got); err != nil {
			return fmt.Errorf("smtp2go: clearing a suppression: %w", err)
		}
	}
	// What smtp2go says it removed is no proof: what it holds still is.
	left, err := a.suppressed(ctx, addr, allTypes)
	if err != nil {
		return err
	}
	if len(left) > 0 {
		kept := make([]string, len(left))
		for i, r := range left {
			kept[i] = cmp.Or(r.Reason, "(no reason)")
		}
		return fmt.Errorf("%w of %s: %s", ErrKept, addr, strings.Join(kept, ", "))
	}
	return nil
}

// suppressed is smtp2go's suppressions of the address, of the types: not a domain's.
func (a *API) suppressed(ctx context.Context, addr string, types []string) ([]suppressionResult, error) {
	var got suppressions
	if err := a.do(ctx, "/suppression/view", suppressionView{EmailAddress: addr, SuppressionTypes: types}, &got); err != nil {
		return nil, fmt.Errorf("smtp2go: reading the suppressions: %w", err)
	}
	var held []suppressionResult
	for _, r := range got.Data.Results {
		if strings.EqualFold(r.EmailAddress, addr) {
			held = append(held, r)
		}
	}
	return held, nil
}

type activitySearch struct {
	StartDate         string   `json:"start_date"`
	EndDate           string   `json:"end_date"`
	SearchRecipient   string   `json:"search_recipient"`
	SearchRecipientOp string   `json:"search_recipient_op"`
	EventTypes        []string `json:"event_types"`
	CustomHeaders     []string `json:"custom_headers"`
	Limit             int      `json:"limit"`
	ContinueToken     string   `json:"continue_token,omitzero"`
}

type activity struct {
	Data struct {
		Events        []jsontext.Value `json:"events"`
		ContinueToken *string          `json:"continue_token"`
	} `json:"data"`
}

type activityEvent struct {
	EmailID      string `json:"email_id"`
	Event        string `json:"event"`
	Recipient    string `json:"recipient"`
	Date         string `json:"date"`
	SMTPResponse string `json:"smtp_response"`
	Reason       string `json:"reason"`
}

const (
	// lookupBefore is how far before an email was sent its events are searched from,
	// for the clocks' difference.
	lookupBefore = time.Hour
	// maxPages bounds the activity read of one lookup: the recipient's events since the
	// email was sent, a thousand to a page.
	maxPages = 5
)

// LookupEmail searches smtp2go's activity for the recipient's events since the email was
// sent, and returns those of the email, by the Message-ID herald set, as the webhooks
// would have told them. smtp2go keeps activity for 5 days on its free plan and 30 on paid
// ones: an email older isn't found.
func (a *API) LookupEmail(ctx context.Context, e herald.SentEmail) (herald.LookedUp, error) {
	req := activitySearch{
		StartDate: e.SentAt.Add(-lookupBefore).UTC().Format(time.RFC3339),
		// end_date is exclusive.
		EndDate:         a.now().Add(time.Minute).UTC().Format(time.RFC3339),
		SearchRecipient: e.Recipient, SearchRecipientOp: "equals",
		EventTypes:    []string{"processed", "delivered", "soft-bounced", "hard-bounced", "rejected", "spam", "unsubscribed"},
		CustomHeaders: []string{"Message-ID"},
		Limit:         1000,
	}
	var got herald.LookedUp
	for range maxPages {
		var page activity
		if err := a.do(ctx, "/activity/search", req, &page); err != nil {
			return herald.LookedUp{}, fmt.Errorf("smtp2go: searching for email %s: %w", e.ID, err)
		}
		for _, raw := range page.Data.Events {
			// The recipient's other emails' events are skipped, unread.
			var headers struct {
				CustomHeaders map[string]jsontext.Value `json:"custom_headers"`
			}
			if json.Unmarshal(raw, &headers, lenient...) != nil || messageID(headers.CustomHeaders) != e.ID {
				continue
			}
			var ae activityEvent
			if err := json.Unmarshal(raw, &ae, lenient...); err != nil {
				return herald.LookedUp{}, fmt.Errorf("smtp2go: reading an event of email %s: %w", e.ID, err)
			}
			got.Found = true
			if ev, ok := ae.event(); ok {
				ev.Message, ev.Payload = e.ID, raw
				got.Events = append(got.Events, ev)
			}
		}
		if page.Data.ContinueToken == nil || *page.Data.ContinueToken == "" {
			return got, nil
		}
		req.ContinueToken = *page.Data.ContinueToken
	}
	// What is found stands: a later lookup finds the rest.
	if got.Found {
		return got, nil
	}
	return herald.LookedUp{}, fmt.Errorf("smtp2go: searching for email %s: not in %d pages of the recipient's events", e.ID, maxPages)
}

// lenient reads what smtp2go sends as it comes.
var lenient = []json.Options{jsontext.AllowDuplicateNames(true), jsontext.AllowInvalidUTF8(true)}

// messageID is herald's EmailID of the Message-ID among the headers, however its name is
// cased: zero if it is none, or not a string.
func messageID(headers map[string]jsontext.Value) herald.EmailID {
	for k, v := range headers {
		var id string
		if strings.EqualFold(k, "Message-ID") && json.Unmarshal(v, &id) == nil {
			return emailID(id)
		}
	}
	return herald.EmailID{}
}

// event is the activity event as its webhook would have told it, and whether herald acts
// on its type.
func (ae activityEvent) event() (herald.EmailEvent, bool) {
	detail := ae.SMTPResponse
	if detail == "" {
		detail = ae.Reason
	}
	ev := herald.EmailEvent{Provider: Provider, Recipient: ae.Recipient, Detail: detail, OccurredAt: parseTime(ae.Date)}
	switch ae.Event {
	case "delivered":
		ev.Kind = herald.EventDelivered
	case "hard-bounced":
		ev.Kind = herald.EventHardBounce
	case "soft-bounced":
		ev.Kind = herald.EventSoftBounce
	case "spam":
		ev.Kind = herald.EventComplaint
	case "rejected":
		ev.Kind = herald.EventRejected
	case "unsubscribed":
		ev.Kind = herald.EventUnsubscribed
	default:
		return herald.EmailEvent{}, false
	}
	ev.Status, _ = email.ReplyStatus(ev.Detail)
	ev.Kind = classify(ev.Kind, ev.Status)
	ev.Key = key(ev, ae.EmailID, ae.Date)
	return ev, true
}

// apiError is an error's body, which smtp2go gives at the top level or under data.
type apiError struct {
	Error     string `json:"error"`
	ErrorCode string `json:"error_code"`
	Data      struct {
		Error     string `json:"error"`
		ErrorCode string `json:"error_code"`
	} `json:"data"`
}

// maxAnswer bounds an answer read from the API.
const maxAnswer = 8 << 20

// do posts in as JSON to the path, and reads a 200's body into out.
func (a *API) do(ctx context.Context, path string, in, out any) error {
	b, err := json.Marshal(in)
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, a.url+path, bytes.NewReader(b))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json")
	req.Header.Set("X-Smtp2go-Api-Key", a.key)
	resp, err := a.client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	answer, err := io.ReadAll(io.LimitReader(resp.Body, maxAnswer))
	if err != nil {
		return fmt.Errorf("reading the answer: %w", err)
	}
	if resp.StatusCode != http.StatusOK {
		err := errors.New(resp.Status)
		var e apiError
		if json.Unmarshal(answer, &e) == nil {
			if e.Error == "" {
				e.Error, e.ErrorCode = e.Data.Error, e.Data.ErrorCode
			}
			if e.Error != "" {
				err = fmt.Errorf("%s: %s: %s", resp.Status, e.ErrorCode, e.Error)
			}
		}
		if resp.StatusCode == http.StatusTooManyRequests {
			err = fmt.Errorf("%w: %w", herald.ErrProviderBusy, err)
		}
		return err
	}
	if err := json.Unmarshal(answer, out, lenient...); err != nil {
		return fmt.Errorf("reading the answer: %w", err)
	}
	return nil
}
