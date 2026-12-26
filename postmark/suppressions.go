package postmark

import (
	"bytes"
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"
)

// APIURL is Postmark's API.
const APIURL = "https://api.postmarkapp.com"

// SuppressionsConfig configures Suppressions.
type SuppressionsConfig struct {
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

// Suppressions clears Postmark's suppressions of a message stream: a
// herald.ProviderSuppressions.
type Suppressions struct {
	token, url string
	client     *http.Client
}

// NewSuppressions returns the stream's Suppressions.
func NewSuppressions(cfg SuppressionsConfig) (*Suppressions, error) {
	if cfg.Token == "" {
		return nil, errors.New("postmark: SuppressionsConfig.Token is required")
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
	return &Suppressions{
		token:  cfg.Token,
		url:    strings.TrimSuffix(cfg.URL, "/") + "/message-streams/" + url.PathEscape(cfg.Stream) + "/suppressions/delete",
		client: cfg.Client,
	}, nil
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
func (s *Suppressions) Unsuppress(ctx context.Context, addr string) error {
	body, err := json.Marshal(suppressions{Suppressions: []suppression{{EmailAddress: addr}}})
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, s.url, bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Accept", "application/json")
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Postmark-Server-Token", s.token)
	resp, err := s.client.Do(req)
	if err != nil {
		return fmt.Errorf("postmark: clearing a suppression: %w", err)
	}
	defer resp.Body.Close()
	answer, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		return fmt.Errorf("postmark: reading the answer to clearing a suppression: %w", err)
	}
	if resp.StatusCode != http.StatusOK {
		var e apiError
		if json.Unmarshal(answer, &e) == nil && e.Message != "" {
			return fmt.Errorf("postmark: clearing a suppression: %s: error %d: %s", resp.Status, e.ErrorCode, e.Message)
		}
		return fmt.Errorf("postmark: clearing a suppression: %s", resp.Status)
	}
	var got suppressions
	if err := json.Unmarshal(answer, &got); err != nil {
		return fmt.Errorf("postmark: reading the answer to clearing a suppression: %w", err)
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
