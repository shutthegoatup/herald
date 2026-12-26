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
package smtp2go

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"encoding/hex"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/shutthegoatup/herald"
	"github.com/shutthegoatup/herald/email"
)

// Provider is the provider events from smtp2go are stored under.
const Provider = "smtp2go"

// maxBody bounds a webhook's body: one event, which carries no message content.
const maxBody = 1 << 20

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
	return handler{recorder: r, secret: []byte(cfg.Secret), logger: cfg.Logger}, nil
}

type handler struct {
	recorder Recorder
	secret   []byte
	logger   *slog.Logger
}

func (h handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", http.MethodPost)
		http.Error(w, "POST only", http.StatusMethodNotAllowed)
		return
	}
	if !h.authorized(r) {
		h.logger.WarnContext(r.Context(), "smtp2go: a webhook without the secret was refused", "remote", r.RemoteAddr)
		w.Header().Set("WWW-Authenticate", `Bearer, Basic realm="herald"`)
		http.Error(w, "unauthorized", http.StatusUnauthorized)
		return
	}
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxBody))
	if err != nil {
		if _, ok := errors.AsType[*http.MaxBytesError](err); ok {
			http.Error(w, "too large", http.StatusRequestEntityTooLarge)
			return
		}
		http.Error(w, "unreadable body", http.StatusBadRequest)
		return
	}
	events, err := Parse(body)
	if err != nil {
		h.logger.WarnContext(r.Context(), "smtp2go: a webhook couldn't be read", "error", err)
		if len(events) == 0 {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
	}
	for _, ev := range events {
		if _, err := h.recorder.RecordEvent(r.Context(), ev); err != nil {
			h.logger.ErrorContext(r.Context(), "smtp2go: a webhook's event couldn't be stored, and smtp2go will send it again", "error", err)
			http.Error(w, "unavailable", http.StatusServiceUnavailable)
			return
		}
	}
	w.WriteHeader(http.StatusOK)
}

// authorized says whether the request presents the secret, as a bearer token or the
// password of basic credentials, comparing in constant time.
func (h handler) authorized(r *http.Request) bool {
	scheme, cred, ok := strings.Cut(r.Header.Get("Authorization"), " ")
	if !ok {
		return false
	}
	var presented []byte
	switch strings.ToLower(scheme) {
	case "bearer":
		presented = []byte(strings.TrimSpace(cred))
	case "basic":
		dec, err := base64.StdEncoding.DecodeString(strings.TrimSpace(cred))
		if err != nil {
			return false
		}
		_, pass, ok := strings.Cut(string(dec), ":")
		if !ok {
			return false
		}
		presented = []byte(pass)
	default:
		return false
	}
	return subtle.ConstantTimeCompare(presented, h.secret) == 1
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
	ev.Status = replyStatus(ev.Detail)
	// smtp2go says only "hard" or "soft"; one it doesn't classify is read from its status.
	if ev.Kind == herald.EventSoftBounce && f["bounce"] == "" && ev.Status.Permanent() {
		ev.Kind = herald.EventHardBounce
	}
	ev.Email = emailID(f["message-id"])
	ev.OccurredAt = parseTime(f["time"])
	ev.Key = key(f)
	return ev, true, nil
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

// statusAfterCode finds an enhanced status code that follows a reply code of its class, as
// in "550 5.1.1 user unknown" or "550-5.1.1", and not one anywhere in the text, such as in
// an address or a version.
var statusAfterCode = regexp.MustCompile(`(?:^|[^\d.])([245])\d\d[ -]"?([245]\.\d{1,3}\.\d{1,3})(?:[^\d.]|$)`)

func replyStatus(text string) email.Status {
	for _, m := range statusAfterCode.FindAllStringSubmatch(text, -1) {
		if m[1] == m[2][:1] {
			st, _ := email.ParseStatus(m[2])
			return st
		}
	}
	return email.Status{}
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

// key identifies the event, as smtp2go gives no identifier of its own: a hash of what makes
// it this event, so one sent again is stored once.
func key(f fields) string {
	h := sha256.New()
	for _, k := range []string{"event", "email_id", "message-id", "rcpt", "bounce", "time", "message", "host"} {
		fmt.Fprintf(h, "%s=%q\n", k, f[k])
	}
	return hex.EncodeToString(h.Sum(nil))
}
