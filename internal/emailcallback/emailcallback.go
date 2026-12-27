// Package emailcallback is what every provider's handler of email event webhooks shares: reading
// the webhook, checking its credentials, and answering by what came of storing it.
package emailcallback

import (
	"context"
	"crypto/subtle"
	"encoding/base64"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"strings"

	"github.com/shutthegoatup/herald/email"
)

// MaxBody bounds a webhook's body, which carries events, not messages.
const MaxBody = 1 << 20

// Recorder stores email events: a *email.Mailer.
type Recorder interface {
	RecordEvent(ctx context.Context, ev email.Event) (bool, error)
}

// Handler stores the events of each webhook a provider posts.
type Handler struct {
	// Provider names the provider in what is logged.
	Provider string
	Recorder Recorder
	// Authorized says whether the request presents the provider's credentials.
	Authorized func(*http.Request) bool
	// Challenge is the WWW-Authenticate of a refusal.
	Challenge string
	// Parse reads a body into the events herald acts on. Events it returns with an error
	// are stored, the rest of the body being unreadable.
	Parse  func([]byte) ([]email.Event, error)
	Logger *slog.Logger
}

// ServeHTTP answers 200 once every event is stored, 401 to a request without the
// credentials, 400 to a body with no event that can be read, and 503 when storing fails, so
// the provider sends it again.
func (h Handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", http.MethodPost)
		http.Error(w, "POST only", http.StatusMethodNotAllowed)
		return
	}
	if !h.Authorized(r) {
		h.Logger.WarnContext(r.Context(), h.Provider+": a webhook without the secret was refused", "remote", r.RemoteAddr)
		w.Header().Set("WWW-Authenticate", h.Challenge)
		http.Error(w, "unauthorized", http.StatusUnauthorized)
		return
	}
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, MaxBody))
	if err != nil {
		if _, ok := errors.AsType[*http.MaxBytesError](err); ok {
			http.Error(w, "too large", http.StatusRequestEntityTooLarge)
			return
		}
		http.Error(w, "unreadable body", http.StatusBadRequest)
		return
	}
	events, err := h.Parse(body)
	if err != nil {
		h.Logger.WarnContext(r.Context(), h.Provider+": a webhook couldn't be read", "error", err)
		if len(events) == 0 {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
	}
	for _, ev := range events {
		if _, err := h.Recorder.RecordEvent(r.Context(), ev); err != nil {
			h.Logger.ErrorContext(r.Context(), h.Provider+": a webhook's event couldn't be stored, and "+h.Provider+" will send it again", "error", err)
			http.Error(w, "unavailable", http.StatusServiceUnavailable)
			return
		}
	}
	w.WriteHeader(http.StatusOK)
}

// Credentials reads the request's Authorization: a bearer token, or the password of basic
// credentials, as the scheme says.
func Credentials(r *http.Request) (scheme string, secret []byte, ok bool) {
	scheme, cred, ok := strings.Cut(r.Header.Get("Authorization"), " ")
	if !ok {
		return "", nil, false
	}
	scheme = strings.ToLower(scheme)
	cred = strings.TrimSpace(cred)
	switch scheme {
	case "bearer":
		return scheme, []byte(cred), true
	case "basic":
		dec, err := base64.StdEncoding.DecodeString(cred)
		if err != nil {
			return "", nil, false
		}
		_, pass, ok := strings.Cut(string(dec), ":")
		if !ok {
			return "", nil, false
		}
		return scheme, []byte(pass), true
	}
	return "", nil, false
}

// Equal compares a secret presented with the one expected, in constant time.
func Equal(presented, secret []byte) bool { return subtle.ConstantTimeCompare(presented, secret) == 1 }
