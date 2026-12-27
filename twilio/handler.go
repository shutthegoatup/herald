package twilio

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"net/url"

	"github.com/shutthegoatup/herald"
	"github.com/shutthegoatup/herald/sms"
)

// Provider names Twilio in the events herald stores.
const Provider = "twilio"

// Recorder stores text events: a *herald.Texter.
type Recorder interface {
	RecordEvent(ctx context.Context, ev herald.TextEvent) (bool, error)
}

// HandlerConfig configures a StatusHandler or an InboundHandler.
type HandlerConfig struct {
	// Key signs the callbacks, as NewCallbacks's. Required.
	Key string
	// URL is the public https URL Twilio sends the callbacks to, as NewCallbacks's:
	// Config.StatusCallback for statuses, the number's messaging webhook for inbound texts.
	// Required.
	URL string
	// Logger receives the callbacks refused and the errors storing them. Default
	// slog.Default().
	Logger *slog.Logger
}

// StatusHandler answers a message's status callbacks: it stores each, through r, which
// must be a Texter with an EventQueue, and answers 204 once it is stored. It answers 403 to a callback Twilio didn't sign, 400 to
// one it can't read, and 503 when storing fails. A status of a number herald can't text,
// such as a WhatsApp one, is answered 204 and not stored.
func StatusHandler(r Recorder, cfg HandlerConfig) (http.Handler, error) {
	return newHandler(r, cfg, http.StatusNoContent, nil, statusFields, func(form, query url.Values) (herald.TextEvent, bool, error) {
		s, err := ParseStatus(form, query)
		if err != nil {
			return herald.TextEvent{}, false, err
		}
		ev := herald.TextEvent{
			Provider: Provider, Key: s.Key(), Kind: s.Kind(), ProviderID: s.SID, Number: s.To,
			ProviderStatus: s.State, Code: s.ErrorCode,
		}
		// A message herald didn't send names none, or names it as herald wouldn't.
		ev.Message, _ = herald.ParseTextID(s.Message)
		return ev, sms.ValidNumber(s.To), nil
	})
}

// emptyResponse is TwiML that sends no reply: Twilio answers STOP and START itself.
const emptyResponse = `<?xml version="1.0" encoding="UTF-8"?><Response/>`

// InboundHandler answers the texts recipients send to a sending number: it stores each
// opt-out and opt-in, through r, and answers 200 with TwiML that sends no reply once it is
// stored. Other texts aren't stored. An opt-out suppresses the number for every sending
// number, though Twilio's stops only the one it was sent to: the safer of the two. It answers 403 to a request Twilio didn't sign, 400 to
// one it can't read, and 503 when storing fails.
func InboundHandler(r Recorder, cfg HandlerConfig) (http.Handler, error) {
	return newHandler(r, cfg, http.StatusOK, []byte(emptyResponse), inboundFields, func(form, _ url.Values) (herald.TextEvent, bool, error) {
		in, err := ParseInbound(form)
		if err != nil {
			return herald.TextEvent{}, false, err
		}
		kind := in.Kind()
		ev := herald.TextEvent{
			Provider: Provider, Key: in.SID, Kind: kind, Number: in.From, ProviderStatus: "received",
			Detail: in.OptOutType,
		}
		return ev, (kind == sms.EventOptedOut || kind == sms.EventOptedIn) && sms.ValidNumber(in.From), nil
	})
}

// The fields of each callback kept as an event's Payload: what herald reads of it, and
// none of Twilio's guesses at where the number is.
var (
	statusFields  = []string{"AccountSid", "MessagingServiceSid", "MessageSid", "MessageStatus", "ErrorCode", "From", "To"}
	inboundFields = []string{"AccountSid", "MessagingServiceSid", "MessageSid", "OptOutType", "Body", "From", "To"}
)

// handler reads a signed callback into an event, which it stores if it is one to keep.
type handler struct {
	callbacks *Callbacks
	recorder  Recorder
	logger    *slog.Logger
	ok        int
	body      []byte
	kept      []string
	read      func(form, query url.Values) (ev herald.TextEvent, keep bool, err error)
}

func newHandler(r Recorder, cfg HandlerConfig, ok int, body []byte, kept []string, read func(form, query url.Values) (herald.TextEvent, bool, error)) (http.Handler, error) {
	if r == nil {
		return nil, errors.New("twilio: nil Recorder")
	}
	c, err := NewCallbacks(cfg.Key, cfg.URL)
	if err != nil {
		return nil, err
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	return handler{callbacks: c, recorder: r, logger: cfg.Logger, ok: ok, body: body, kept: kept, read: read}, nil
}

func (h handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", http.MethodPost)
		http.Error(w, "", http.StatusMethodNotAllowed)
		return
	}
	form, query, err := h.callbacks.Read(w, r)
	if errors.Is(err, ErrSignature) {
		h.logger.WarnContext(r.Context(), "twilio: refused a callback Twilio didn't sign", "path", r.URL.Path, "remote", r.RemoteAddr)
		http.Error(w, "", http.StatusForbidden)
		return
	}
	if _, ok := errors.AsType[*http.MaxBytesError](err); ok {
		h.logger.WarnContext(r.Context(), "twilio: refused an oversized callback", "remote", r.RemoteAddr)
		http.Error(w, "", http.StatusRequestEntityTooLarge)
		return
	}
	if err != nil {
		h.logger.WarnContext(r.Context(), "twilio: refused an unreadable callback", "error", err)
		http.Error(w, "", http.StatusBadRequest)
		return
	}
	ev, keep, err := h.read(form, query)
	if err != nil {
		h.logger.WarnContext(r.Context(), "twilio: refused an unreadable callback", "error", err)
		http.Error(w, "", http.StatusBadRequest)
		return
	}
	if keep {
		ev.Payload = []byte(keptForm(form, h.kept).Encode())
		if _, err := h.recorder.RecordEvent(r.Context(), ev); err != nil {
			h.logger.ErrorContext(r.Context(), "twilio: storing a callback failed", "key", ev.Key, "error", err)
			http.Error(w, "", http.StatusServiceUnavailable)
			return
		}
	}
	if h.body == nil {
		w.WriteHeader(h.ok)
		return
	}
	w.Header().Set("Content-Type", "text/xml; charset=utf-8")
	w.WriteHeader(h.ok)
	_, _ = w.Write(h.body)
}

func keptForm(form url.Values, fields []string) url.Values {
	kept := url.Values{}
	for _, f := range fields {
		if v, ok := form[f]; ok {
			kept[f] = v
		}
	}
	return kept
}
