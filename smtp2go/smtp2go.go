// Package smtp2go reads smtp2go's webhooks into herald's email events.
//
// Set the webhook up in smtp2go for the delivered, bounce, spam, reject and unsubscribe
// events, with an Authorization header of the bearer type holding Config.Secret, or the
// secret as the password of basic credentials in its URL. Either output format, JSON or
// form-encoded, is read.
//
// smtp2go documents its webhooks' fields but gives no example of one, and no identifier
// for an event: this package reads them as documented, and is not yet proven against
// smtp2go's own. Each event is kept as it came, for when it isn't read as it should be.
//
// API clears smtp2go's suppressions with herald's (herald.MailerConfig.ProviderSuppressions),
// and looks emails up in smtp2go's activity for herald.Mailer.Sweep
// (herald.MailerConfig.Lookup), by the recipient and the Message-ID herald sets. An event
// looked up and its webhook are stored once if smtp2go gives them the same time. Both rest
// on smtp2go's API reference alone: that its activity gives the Message-ID as a custom
// header, and that the reasons its suppressions are listed with are those it removes, are
// not yet proven against its live API.
package smtp2go

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/shutthegoatup/herald"
	"github.com/shutthegoatup/herald/email"
	"github.com/shutthegoatup/herald/internal/callback"
)

// Provider is the provider events from smtp2go are stored under.
const Provider = "smtp2go"

// Recorder stores email events: a *herald.Mailer.
type Recorder interface {
	RecordEvent(ctx context.Context, ev herald.EmailEvent) (bool, error)
}

// Config configures a Handler.
type Config struct {
	// Secret is what the webhook must present: as a bearer token, or as the password of
	// basic credentials. Required.
	Secret string

	// Logger receives the webhooks refused and the errors storing them. Default
	// slog.Default().
	Logger *slog.Logger
}

// Handler answers smtp2go's webhooks: it stores each event herald acts on, through r, and
// answers 200 once it is stored. It answers 401 to a webhook without the secret, 400 to one
// it can't read, and 503 when storing fails, so smtp2go sends it again, for up to 48 hours.
// Events herald doesn't act on, as opens and clicks, are answered 200 and not stored.
func Handler(r Recorder, cfg Config) (http.Handler, error) {
	if r == nil {
		return nil, errors.New("smtp2go: nil Recorder")
	}
	if cfg.Secret == "" {
		return nil, errors.New("smtp2go: Config.Secret is required")
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	secret := []byte(cfg.Secret)
	return callback.Handler{
		Provider: Provider, Recorder: r, Parse: Parse, Logger: cfg.Logger,
		Challenge: `Bearer, Basic realm="herald"`,
		Authorized: func(r *http.Request) bool {
			_, presented, ok := callback.Credentials(r)
			return ok && callback.Equal(presented, secret)
		},
	}, nil
}

// ErrPayload is a webhook body that isn't one.
var ErrPayload = errors.New("smtp2go: unreadable webhook")

// Parse reads a webhook's body, JSON or form-encoded, into the events herald acts on: none
// for an event such as an open. A JSON body may hold one event or an array of them; the
// events of an array that can be read are returned with an error naming those that can't,
// and each event's Payload is its own.
func Parse(body []byte) ([]herald.EmailEvent, error) {
	var payloads []payload
	switch trimmed := strings.TrimSpace(string(body)); {
	case strings.HasPrefix(trimmed, "{"):
		f, err := jsonFields([]byte(trimmed))
		if err != nil {
			return nil, err
		}
		payloads = []payload{{f, body}}
	case strings.HasPrefix(trimmed, "["):
		var raws []jsontext.Value
		if err := json.Unmarshal([]byte(trimmed), &raws); err != nil {
			return nil, fmt.Errorf("%w: %w", ErrPayload, err)
		}
		var errs []error
		for i, raw := range raws {
			f, err := jsonFields(raw)
			if err != nil {
				errs = append(errs, fmt.Errorf("event %d: %w", i, err))
				continue
			}
			payloads = append(payloads, payload{f, raw})
		}
		events, err := read(payloads)
		return events, errors.Join(append(errs, err)...)
	default:
		v, err := url.ParseQuery(trimmed)
		if err != nil {
			return nil, fmt.Errorf("%w: %w", ErrPayload, err)
		}
		f := fields{}
		for k := range v {
			f[k] = v.Get(k)
		}
		payloads = []payload{{f, body}}
	}
	return read(payloads)
}

// read reads each payload into the event herald acts on, if it is one, joining the errors
// of those that can't be read.
func read(payloads []payload) ([]herald.EmailEvent, error) {
	var (
		events []herald.EmailEvent
		errs   []error
	)
	for _, p := range payloads {
		ev, ok, err := p.fields.event()
		if err != nil {
			errs = append(errs, err)
			continue
		}
		if ok {
			ev.Payload = p.raw
			events = append(events, ev)
		}
	}
	return events, errors.Join(errs...)
}

// payload is one event's fields and its text as smtp2go sent it.
type payload struct {
	fields fields
	raw    []byte
}

// fields are a webhook's fields as text.
type fields map[string]string

func jsonFields(b []byte) (fields, error) {
	var raw map[string]any
	if err := json.Unmarshal(b, &raw); err != nil {
		return nil, fmt.Errorf("%w: %w", ErrPayload, err)
	}
	f := fields{}
	for k, v := range raw {
		switch v := v.(type) {
		case string:
			f[k] = v
		case float64:
			f[k] = strconv.FormatFloat(v, 'f', -1, 64)
		case bool:
			f[k] = strconv.FormatBool(v)
		}
	}
	return f, nil
}

// event is the event the fields describe, and whether herald acts on its type.
func (f fields) event() (herald.EmailEvent, bool, error) {
	ev := herald.EmailEvent{Provider: Provider, Recipient: f["rcpt"], Detail: f["message"]}
	switch strings.ToLower(f["event"]) {
	case "":
		return herald.EmailEvent{}, false, fmt.Errorf("%w: no event", ErrPayload)
	case "processed", "open", "click", "resubscribe":
		return herald.EmailEvent{}, false, nil
	case "delivered":
		ev.Kind = herald.EventDelivered
	case "bounce":
		ev.Kind = herald.EventSoftBounce
		if strings.EqualFold(f["bounce"], "hard") {
			ev.Kind = herald.EventHardBounce
		}
	case "spam":
		ev.Kind = herald.EventComplaint
	case "reject":
		ev.Kind = herald.EventRejected
	case "unsubscribe":
		ev.Kind = herald.EventUnsubscribed
	default:
		ev.Kind = herald.EventOther
	}
	if ev.Recipient == "" {
		return herald.EmailEvent{}, false, fmt.Errorf("%w: no rcpt", ErrPayload)
	}
	ev.Status, _ = email.ReplyStatus(ev.Detail)
	if f["bounce"] == "" {
		ev.Kind = classify(ev.Kind, ev.Status)
	}
	ev.Message = emailID(f["message-id"])
	ev.OccurredAt = parseTime(f["time"])
	ev.Key = key(ev, f["email_id"], f["time"])
	return ev, true, nil
}

// classify reads a soft bounce smtp2go hasn't called hard from its status: a permanent one
// is hard. The webhooks and the activity read the same bounce alike, so it has one key.
func classify(kind herald.EmailEventKind, status email.Status) herald.EmailEventKind {
	if kind == herald.EventSoftBounce && status.Permanent() {
		return herald.EventHardBounce
	}
	return kind
}

// emailID reads herald's EmailID from a Message-ID herald set: the ID, then "@" and the
// sender's domain, perhaps in angle brackets. A Message-ID herald didn't set gives zero.
func emailID(messageID string) herald.EmailID {
	local, _, ok := strings.Cut(strings.Trim(strings.TrimSpace(messageID), "<>"), "@")
	if !ok {
		return herald.EmailID{}
	}
	id, err := herald.ParseEmailID(local)
	if err != nil {
		return herald.EmailID{}
	}
	return id
}

// parseTime reads the event's time, in whichever of the forms smtp2go may send it; zero if
// it is none of them.
func parseTime(s string) time.Time {
	s = strings.TrimSpace(s)
	if s == "" {
		return time.Time{}
	}
	if n, err := strconv.ParseInt(s, 10, 64); err == nil {
		return time.Unix(n, 0).UTC()
	}
	for _, layout := range []string{time.RFC3339Nano, "2006-01-02T15:04:05.999999999", "2006-01-02 15:04:05.999999999Z07:00", "2006-01-02 15:04:05.999999999"} {
		if t, err := time.Parse(layout, s); err == nil {
			return t.UTC()
		}
	}
	return time.Time{}
}

// key identifies the event, as smtp2go gives no identifier of its own: a hash of its kind,
// smtp2go's ID of the email, the recipient and the second it happened, however herald heard
// of it, so one sent again, or looked up, is stored once. at is the time as smtp2go gave
// it, for one that can't be read.
func key(ev herald.EmailEvent, smtp2goID, at string) string {
	if !ev.OccurredAt.IsZero() {
		at = strconv.FormatInt(ev.OccurredAt.Unix(), 10)
	}
	h := sha256.New()
	fmt.Fprintf(h, "%s\n%s\n%s\n%s\n", ev.Kind, strings.TrimSpace(smtp2goID), strings.ToLower(strings.TrimSpace(ev.Recipient)), strings.TrimSpace(at))
	return hex.EncodeToString(h.Sum(nil))
}
