package herald

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/shutthegoatup/herald/internal/dbsqlc"
	"github.com/shutthegoatup/herald/internal/engine"
)

// EmailLookup asks the relay's provider what came of an email, for one whose events
// haven't come: as postmark.API does.
type EmailLookup interface {
	LookupEmail(ctx context.Context, e SentEmail) (LookedUp, error)
}

// SentEmail is an email Sweep asks the provider about.
type SentEmail struct {
	ID        EmailID
	Recipient string
	// SentAt is when the relay accepted it, or for an unknown one when it was sent.
	SentAt time.Time
}

// LookedUp is what the provider holds of an email.
type LookedUp struct {
	// Found says the provider has the email: an unknown one was accepted.
	Found bool
	// Events are the provider's events of it, as its callbacks would have told them, with
	// the same keys, so one a callback brought too is stored once.
	Events []EmailEvent
}

// DefaultLookupAfter is when Sweep asks the provider about an email accepted or unknown
// with no outcome yet, after it was settled so: past the hour Postmark goes on sending a
// callback, then less often, for about four days.
func DefaultLookupAfter() []time.Duration {
	return []time.Duration{time.Hour, 6 * time.Hour, 24 * time.Hour, 72 * time.Hour}
}

// The lookup's lease and retries, as the engine has them.
const (
	lookupLease       = engine.LookupLease
	lookupRetry       = engine.LookupRetry
	maxLookupFailures = engine.MaxLookupFailures
)

// ErrNoLookup is a Sweep on a Mailer or Texter with no Lookup.
var ErrNoLookup = errors.New("herald: a Lookup is required to sweep")

// ErrProviderBusy is what a lookup's error wraps when the provider refused it for its rate,
// as Twilio's 429: Sweep stops there, and the message is asked about again shortly,
// uncounted, rather than every message due being asked of a provider that won't answer.
var ErrProviderBusy = engine.ErrProviderBusy

// Swept is what a Sweep did.
type Swept struct {
	// LookedUp is how many emails or texts were asked about.
	LookedUp int
	// Accepted is how many unknown ones the provider had.
	Accepted int
	// Events is how many new events were stored.
	Events int
	// Failed is how many lookups failed, by the provider's error or ctx's, to be tried
	// again sooner.
	Failed int
}

// Sweep asks the provider about up to limit emails whose lookup is due (0 is 50;
// ErrInvalidLimit if negative or over 500), and records what it says as its callbacks would have, so
// an email whose callback was lost still settles: an unknown one it has as accepted, and
// each one by its events. An email the provider has no
// outcome for is asked about again on the MailerConfig.LookupAfter schedule, and then left;
// an unknown one it never had stays unknown, and isn't sent again. A lookup that fails is
// tried again sooner, uncounted, until it has failed a few times in a row.
//
// Call it every few minutes, from any number of processes: each claims one email at a
// time. Every Mailer of the deployment schedules the lookups, Lookup or not; only Sweep
// needs one. Emails settled before v0.11.0 aren't looked up.
//
// It stops when ctx ends, and returns the errors storing what was found, having gone on
// with the rest; a lookup that failed, the provider's error or ctx's, is counted in Failed.
// A lookup whose error wraps ErrProviderBusy, counted in Failed too, stops it, and is
// returned.
func (m *Mailer) Sweep(ctx context.Context, limit int) (Swept, error) {
	if m.lookup == nil {
		return Swept{}, ErrNoLookup
	}
	limit, err := batchSize(limit)
	if err != nil {
		return Swept{}, err
	}
	swept, err := engine.Sweep(ctx, mailLookups{m}, m.lookupAfter, limit)
	return Swept(swept), err
}

// mailLookups is the Mailer's lookups of the relay's provider, to the engine.
type mailLookups struct{ m *Mailer }

var _ engine.Lookups[SentEmail, EmailEvent] = mailLookups{}

func (l mailLookups) Claim(ctx context.Context) (engine.Claim[SentEmail], bool, error) {
	m := l.m
	row, err := m.queries.ClaimEmailLookup(ctx, m.conn(), dbsqlc.ClaimEmailLookupParams{Lease: lookupLease, Now: m.clock()})
	if errors.Is(err, pgx.ErrNoRows) {
		return engine.Claim[SentEmail]{}, false, nil
	}
	if err != nil {
		return engine.Claim[SentEmail]{}, false, err
	}
	return engine.Claim[SentEmail]{
		ID: row.ID, Lookups: row.Lookups, Failures: row.LookupFailures, LeasedUntil: row.LeasedUntil,
		Now: row.Now, Unknown: row.State == dbsqlc.EmailStateUnknown,
		Of: SentEmail{ID: EmailID(row.ID), Recipient: row.Recipient, SentAt: row.SentAt},
	}, true, nil
}

func (l mailLookups) Look(ctx context.Context, c engine.Claim[SentEmail]) (engine.Found, []EmailEvent, error) {
	got, err := l.m.lookup.LookupEmail(ctx, c.Of)
	return engine.Found{Yes: got.Found}, got.Events, err
}

func (l mailLookups) LookFailed(ctx context.Context, c engine.Claim[SentEmail], err error) {
	l.m.logger.WarnContext(ctx, "herald: looking an email up failed, and is tried again", "email", c.ID, "failures", c.Failures+1, "error", err)
}

func (l mailLookups) Store(ctx context.Context, c engine.Claim[SentEmail], ev EmailEvent) (bool, error, error) {
	if ev.Message == (EmailID{}) {
		ev.Message = c.Of.ID
	}
	stored, err := l.m.RecordEvent(ctx, ev)
	if errors.Is(err, ErrInvalidEvent) {
		l.m.logger.ErrorContext(ctx, "herald: the provider's lookup gave an invalid event", "email", c.ID, "error", err)
		return false, err, nil
	}
	if err != nil {
		return false, nil, fmt.Errorf("herald: recording what the provider has of email %s: %w", c.ID, err)
	}
	return stored, nil, nil
}

func (l mailLookups) AcceptUnknown(ctx context.Context, c engine.Claim[SentEmail], _ engine.Found) (bool, error) {
	n, err := l.m.queries.AcceptUnknownEmail(ctx, l.m.conn(), dbsqlc.AcceptUnknownEmailParams{ID: c.ID, Now: c.Now})
	return n > 0, err
}

func (l mailLookups) End(ctx context.Context, c engine.Claim[SentEmail], end engine.End) error {
	return l.m.queries.EndEmailLookup(ctx, l.m.conn(), dbsqlc.EndEmailLookupParams{
		ID: c.ID, Lookups: c.Lookups, LeasedUntil: c.LeasedUntil,
		Counted: end.Counted, Failures: end.Failures, LookupAt: end.LookupAt,
	})
}

// lookupAt is when an email looked up lookups times is next, or nil once it is done.
func (m *Mailer) lookupAt(now time.Time, lookups int) *time.Time {
	return engine.LookupAt(m.lookupAfter, now, lookups)
}

// settleEmail records a send's outcome, scheduling an email accepted or unknown to be looked up.
func (m *Mailer) settleEmail(ctx context.Context, q templated, p dbsqlc.SettleEmailParams) error {
	if p.State == dbsqlc.EmailStateAccepted || p.State == dbsqlc.EmailStateUnknown {
		p.LookupAt = m.lookupAt(p.Now, 0)
	}
	return m.queries.SettleEmail(ctx, q, p)
}
