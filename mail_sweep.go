package herald

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/shutthegoatup/herald/internal/dbsqlc"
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

const (
	// lookupLease is how long a Sweep holds the emails it is asking about.
	lookupLease = 5 * time.Minute
	// lookupRetry is when a lookup that failed is tried again, uncounted.
	lookupRetry = 5 * time.Minute
)

// ErrNoLookup is a Sweep on a Mailer with no MailerConfig.Lookup.
var ErrNoLookup = errors.New("herald: MailerConfig.Lookup is required to sweep")

// Swept is what a Sweep did.
type Swept struct {
	// LookedUp is how many emails were asked about.
	LookedUp int
	// Accepted is how many unknown emails the provider had.
	Accepted int
	// Events is how many new events were stored.
	Events int
	// Failed is how many lookups failed, to be tried again shortly.
	Failed int
}

// Sweep asks the provider about up to limit emails whose lookup is due, and records what it
// says as its callbacks would have, so an email whose callback was lost still settles: an
// unknown one it has as accepted, and each one by its events. An email the provider has no
// outcome for is asked about again on the MailerConfig.LookupAfter schedule, and then left;
// an unknown one it never had stays unknown, and isn't sent again.
//
// Call it every few minutes, from any number of processes: each email is asked about by
// one. It returns the first error storing what was found, having gone on with the rest; a
// provider's error is counted in Failed and logged.
func (m *Mailer) Sweep(ctx context.Context, limit int) (Swept, error) {
	if m.lookup == nil {
		return Swept{}, ErrNoLookup
	}
	rows, err := m.queries.ClaimEmailLookups(ctx, m.conn(), dbsqlc.ClaimEmailLookupsParams{
		MaxEmails: int32(min(max(limit, 1), 1000)), Lease: lookupLease, Now: m.clock(),
	})
	if err != nil {
		return Swept{}, err
	}
	var (
		swept Swept
		errs  []error
	)
	for _, row := range rows {
		if ctx.Err() != nil {
			errs = append(errs, m.queries.RetryEmailLookup(context.WithoutCancel(ctx), m.conn(), dbsqlc.RetryEmailLookupParams{ID: row.ID, LookupAt: row.Now}))
			continue
		}
		swept.LookedUp++
		if err := m.sweepOne(ctx, row, &swept); err != nil {
			errs = append(errs, err)
		}
	}
	return swept, errors.Join(errs...)
}

func (m *Mailer) sweepOne(ctx context.Context, row dbsqlc.ClaimEmailLookupsRow, swept *Swept) error {
	got, err := m.lookup.LookupEmail(ctx, SentEmail{ID: EmailID(row.ID), Recipient: row.Recipient, SentAt: row.SentAt})
	if err != nil {
		swept.Failed++
		m.logger.WarnContext(ctx, "herald: looking an email up failed, and is tried again shortly", "email", row.ID, "error", err)
		return m.queries.RetryEmailLookup(ctx, m.conn(), dbsqlc.RetryEmailLookupParams{ID: row.ID, LookupAt: row.Now.Add(lookupRetry)})
	}
	for _, ev := range got.Events {
		if ev.Email == (EmailID{}) {
			ev.Email = EmailID(row.ID)
		}
		stored, err := m.RecordEvent(ctx, ev)
		if err != nil {
			return fmt.Errorf("herald: recording what the provider has of email %s: %w", row.ID, err)
		}
		if stored {
			swept.Events++
		}
	}
	if got.Found && row.State == dbsqlc.EmailStateUnknown {
		n, err := m.queries.AcceptUnknownEmail(ctx, m.conn(), dbsqlc.AcceptUnknownEmailParams{ID: row.ID, Now: row.Now})
		if err != nil {
			return err
		}
		swept.Accepted += int(n)
	}
	return m.queries.ScheduleEmailLookup(ctx, m.conn(), dbsqlc.ScheduleEmailLookupParams{ID: row.ID, LookupAt: m.lookupAt(row.Now, int(row.Lookups))})
}

// lookupAt is when an email looked up lookups times is next, or nil once it is done.
func (m *Mailer) lookupAt(now time.Time, lookups int) *time.Time {
	if m.lookup == nil || lookups >= len(m.lookupAfter) {
		return nil
	}
	t := now.Add(m.lookupAfter[lookups])
	return &t
}

// settleEmail records a send's outcome, scheduling an email accepted or unknown to be looked up.
func (m *Mailer) settleEmail(ctx context.Context, q templated, p dbsqlc.SettleEmailParams) error {
	if p.State == dbsqlc.EmailStateAccepted || p.State == dbsqlc.EmailStateUnknown {
		p.LookupAt = m.lookupAt(p.Now, 0)
	}
	return m.queries.SettleEmail(ctx, q, p)
}
