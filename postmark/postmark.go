// Package postmark reads Postmark's webhooks into herald's email events, tags what herald
// sends through Postmark so that its webhooks name the email, and clears Postmark's
// suppressions with herald's.
//
// Postmark replaces the Message-ID herald sets, and its webhooks carry only its own
// identifier and the message's metadata. Send through [Sender], which sets the metadata,
// or no event names its email.
//
// Postmark takes an SMTP message before checking it, and refuses one to an address it
// suppresses afterwards, as an SMTP API error bounce: turn the server's SMTP API error
// webhooks on (EnableSmtpApiErrorHooks), or such an email stays accepted.
//
// Set the webhook up in Postmark for bounces, spam complaints, deliveries and subscription
// changes, with Config.Secret as the password of basic credentials in its URL, as in
// https://herald:secret@example.com/callbacks/postmark. Leave "include content" off: the
// bounce's content may hold the message, and herald keeps each event as it came.
//
// Postmark tries a webhook seven times over about 50 minutes, and a refusal, as 401 for a
// wrong secret, not again: an event that can't be stored for longer is lost.
package postmark

import (
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json/v2"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"net/http"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/shutthegoatup/herald"
	"github.com/shutthegoatup/herald/email"
	"github.com/shutthegoatup/herald/internal/callback"
)

// Provider is the provider events from Postmark are stored under.
const Provider = "postmark"

// MetadataKey is the metadata Sender sets to the email's ID: Postmark limits a key to 20
// characters and a value to 80.
const MetadataKey = "herald-email"

// Sender sends through s, setting each message's MetadataKey to its email's ID, as the
// X-PM-Metadata- header Postmark reads and doesn't send on. Postmark keeps ten metadata
// fields of a message: leave room for this one.
func Sender(s herald.EmailSender) herald.EmailSender { return sender{next: s} }

type sender struct{ next herald.EmailSender }

func (s sender) Send(ctx context.Context, m email.Message) email.Result {
	h := maps.Clone(m.Header)
	if h == nil {
		h = map[string]string{}
	}
	h["X-PM-Metadata-"+MetadataKey] = m.ID
	m.Header = h
	return s.next.Send(ctx, m)
}

// Recorder stores email events: a *herald.Mailer.
type Recorder interface {
	RecordEvent(ctx context.Context, ev herald.EmailEvent) (bool, error)
}

// Config configures a Handler.
type Config struct {
	// Secret is the password of the basic credentials the webhook must present. Required.
	Secret string

	// Logger receives the webhooks refused and the errors storing them. Default
	// slog.Default().
	Logger *slog.Logger
}

// Handler answers Postmark's webhooks: it stores each event herald acts on, through r, and
// answers 200 once it is stored. It answers 401 to a webhook without the secret, 400 to one
// it can't read, and 503 when storing fails, so Postmark sends it again. Events herald
// doesn't act on, as opens and clicks, are answered 200 and not stored.
func Handler(r Recorder, cfg Config) (http.Handler, error) {
	if r == nil {
		return nil, errors.New("postmark: nil Recorder")
	}
	if cfg.Secret == "" {
		return nil, errors.New("postmark: Config.Secret is required")
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	secret := []byte(cfg.Secret)
	return callback.Handler{
		Provider: Provider, Recorder: r, Parse: Parse, Logger: cfg.Logger,
		Challenge: `Basic realm="herald"`,
		Authorized: func(r *http.Request) bool {
			scheme, presented, ok := callback.Credentials(r)
			return ok && scheme == "basic" && callback.Equal(presented, secret)
		},
	}, nil
}

// ErrPayload is a webhook body that isn't one.
var ErrPayload = errors.New("postmark: unreadable webhook")

// webhook is the fields of Postmark's webhooks that herald reads, of every record type.
type webhook struct {
	RecordType string
	// ID is a bounce's or a complaint's.
	ID int64
	// MessageID is Postmark's own identifier of the message.
	MessageID string
	Type      string
	Metadata  map[string]any
	// Email is a bounce's or a complaint's recipient; Recipient that of the other types.
	Email, Recipient     string
	Description, Details string
	// Inactive says Postmark stopped sending to the address for the bounce or complaint.
	Inactive                          bool
	BouncedAt, DeliveredAt, ChangedAt string
	Origin, SuppressionReason         string
	SuppressSending                   bool
}

// Parse reads a webhook's body into the events herald acts on: one, or none for a record
// type such as an open. The event's Payload is the body.
func Parse(body []byte) ([]herald.EmailEvent, error) {
	var w webhook
	if err := json.Unmarshal(body, &w); err != nil {
		return nil, fmt.Errorf("%w: %w", ErrPayload, err)
	}
	ev, ok, err := w.event()
	if err != nil || !ok {
		return nil, err
	}
	ev.Payload = body
	return []herald.EmailEvent{ev}, nil
}

// policy is the status of a refusal Postmark attributes to the sender's reputation or
// authentication, when its reply gives none of that cause.
var policy = email.Status{Class: 5, Subject: 7, Detail: 1}

func (w webhook) event() (herald.EmailEvent, bool, error) {
	ev := herald.EmailEvent{Provider: Provider, Detail: w.Details}
	if ev.Detail == "" {
		ev.Detail = w.Description
	}
	ev.Status, _ = email.ReplyStatus(w.Details)
	var at string
	switch w.RecordType {
	case "":
		return herald.EmailEvent{}, false, fmt.Errorf("%w: no RecordType", ErrPayload)
	case "Open", "Click", "Inbound":
		return herald.EmailEvent{}, false, nil
	case "Delivery":
		ev.Kind, ev.Recipient, at = herald.EventDelivered, w.Recipient, w.DeliveredAt
	case "Bounce", "SpamComplaint":
		ev.Recipient, at = w.Email, w.BouncedAt
		ev.Kind = bounceKind(w.Type)
		// What unsubscribing means is the application's, whatever Postmark does of it.
		refused := w.Type == "ManuallyDeactivated" || w.Type == "SMTPApiError" && w.namesInactiveRecipient()
		if w.Type == "SMTPApiError" && !refused {
			// Refused for the sender, as an unconfirmed signature, or for the message:
			// the email fails, and its recipient is no worse an address for it.
			ev.Status = policy
		}
		ev.ProviderSuppressed = (w.Inactive || refused) && ev.Kind != herald.EventUnsubscribed
		if w.RecordType == "SpamComplaint" {
			ev.Kind = herald.EventComplaint
		}
		if (w.Type == "Blocked" || w.Type == "DMARCPolicy") && ev.Status.Cause() != email.CausePolicy {
			ev.Status = policy
		}
	case "SubscriptionChange":
		ev.Recipient, at = w.Recipient, w.ChangedAt
		// A change for a bounce or a complaint follows the bounce's or the complaint's own
		// webhook, and one by the account is the account's: of the suppressions, only the
		// recipient's unsubscribing is news.
		switch {
		case !w.SuppressSending:
			ev.Kind = herald.EventReactivated
		case w.Origin == "Recipient" && w.SuppressionReason == "ManualSuppression":
			ev.Kind = herald.EventUnsubscribed
		default:
			ev.Kind = herald.EventOther
		}
	default:
		ev.Kind, ev.Recipient = herald.EventOther, cmp.Or(w.Recipient, w.Email)
	}
	if ev.Recipient == "" {
		return herald.EmailEvent{}, false, fmt.Errorf("%w: no recipient", ErrPayload)
	}
	ev.Message = w.emailID()
	ev.OccurredAt = parseTime(at)
	ev.Key = w.key()
	return ev, true, nil
}

// namesInactiveRecipient says whether an SMTP API error is Postmark's refusal of a recipient
// it suppresses, as its API's error 406 is. Postmark documents no form for the error's
// text, so anything else is taken as the sender's or the message's fault, which suppresses
// nothing.
func (w webhook) namesInactiveRecipient() bool {
	text := strings.ToLower(w.Description + " " + w.Details)
	return w.Inactive || strings.Contains(text, "inactive") || strings.Contains(text, "suppress") ||
		inactiveCode.MatchString(text)
}

var inactiveCode = regexp.MustCompile(`\b406\b`)

// bounceKind is what a bounce's Type, of Postmark's bounce types, means for its email.
func bounceKind(typ string) herald.EmailEventKind {
	switch typ {
	case "HardBounce", "BadEmailAddress", "Blocked", "DMARCPolicy":
		return herald.EventHardBounce
	case "SoftBounce", "DnsError":
		return herald.EventSoftBounce
	case "SpamComplaint":
		return herald.EventComplaint
	case "ManuallyDeactivated", "SMTPApiError":
		return herald.EventRejected
	case "Unsubscribe":
		return herald.EventUnsubscribed
	default:
		// Transient is a delay Postmark goes on trying through; the rest, as auto-replies
		// and challenges, say nothing of whether the email was delivered.
		return herald.EventOther
	}
}

// emailID reads the email's ID from the metadata Sender set, under its key as set or, if
// that is missing, in another case; zero if it is missing or isn't one.
func (w webhook) emailID() herald.EmailID {
	v, ok := w.Metadata[MetadataKey]
	if !ok {
		keys := slices.Sorted(maps.Keys(w.Metadata))
		if i := slices.IndexFunc(keys, func(k string) bool { return strings.EqualFold(k, MetadataKey) }); i >= 0 {
			v = w.Metadata[keys[i]]
		}
	}
	s, _ := v.(string)
	id, err := herald.ParseEmailID(strings.TrimSpace(s))
	if err != nil {
		return herald.EmailID{}
	}
	return id
}

// parseTime reads Postmark's ISO 8601 times, which carry seven fractional digits; zero if
// it is none.
func parseTime(s string) time.Time {
	t, err := time.Parse(time.RFC3339Nano, strings.TrimSpace(s))
	if err != nil {
		return time.Time{}
	}
	return t.UTC()
}

// deliveryKey identifies the message's delivery to the recipient, however herald heard of
// it: there is one.
func deliveryKey(messageID, recipient string) string {
	return "Delivery:" + messageID + ":" + strings.ToLower(strings.TrimSpace(recipient))
}

// key identifies the event: a bounce's or complaint's own ID, and a hash of what makes it
// this event for the types that have none, so one sent again is stored once.
func (w webhook) key() string {
	switch {
	case w.ID != 0 && (w.RecordType == "SpamComplaint" || w.Type == "SpamComplaint"):
		return "SpamComplaint:" + strconv.FormatInt(w.ID, 10)
	case w.ID != 0 && w.RecordType == "Bounce":
		return "Bounce:" + strconv.FormatInt(w.ID, 10)
	case w.RecordType == "Delivery" && w.MessageID != "":
		return deliveryKey(w.MessageID, w.Recipient)
	}
	h := sha256.New()
	for _, f := range []string{
		w.RecordType, w.MessageID, w.Recipient, w.Email, w.DeliveredAt, w.ChangedAt, w.Origin,
		w.SuppressionReason, strconv.FormatBool(w.SuppressSending), w.Details, w.emailID().String(),
	} {
		fmt.Fprintf(h, "%q\n", f)
	}
	return w.RecordType + ":" + hex.EncodeToString(h.Sum(nil))
}
