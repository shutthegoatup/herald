package herald

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"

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
	// lookupLease is how long a Sweep holds the email it is asking about: past three
	// requests of a provider client's usual timeout.
	lookupLease = 5 * time.Minute
	// lookupRetry is when a lookup that failed is first tried again, uncounted; each
	// failure in a row doubles it.
	lookupRetry = 5 * time.Minute
	// maxLookupFailures is how many lookups in a row may fail before the last counts, as
	// a provider that won't answer of an email is as one that has nothing.
	maxLookupFailures = 5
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
func (m *Mailer) Sweep(ctx context.Context, limit int) (Swept, error) {
	if m.lookup == nil {
		return Swept{}, ErrNoLookup
	}
	limit, err := batchSize(limit)
	if err != nil {
		return Swept{}, err
	}
	var (
		swept Swept
		errs  []error
	)
	for range limit {
		if ctx.Err() != nil {
			break
		}
		row, err := m.queries.ClaimEmailLookup(ctx, m.conn(), dbsqlc.ClaimEmailLookupParams{Lease: lookupLease, Now: m.clock()})
		if errors.Is(err, pgx.ErrNoRows) {
			break
		}
		if err != nil {
			errs = append(errs, err)
			break
		}
		swept.LookedUp++
		if err := m.sweepOne(ctx, row, &swept); err != nil {
			errs = append(errs, err)
		}
	}
	return swept, errors.Join(errs...)
}

func (m *Mailer) sweepOne(ctx context.Context, row dbsqlc.ClaimEmailLookupRow, swept *Swept) error {
	end := dbsqlc.EndEmailLookupParams{ID: row.ID, Lookups: row.Lookups, LeasedUntil: row.LeasedUntil}
	// failed ends a lookup the provider failed, or ctx ended: it is tried again sooner,
	// uncounted, unless it has failed too often in a row.
	failed := func() error {
		swept.Failed++
		if row.LookupFailures+1 >= maxLookupFailures {
			end.Counted, end.LookupAt = true, m.lookupAt(row.Now, int(row.Lookups)+1)
		} else {
			t := row.Now.Add(lookupRetry << row.LookupFailures)
			end.Failures, end.LookupAt = row.LookupFailures+1, &t
		}
		return m.queries.EndEmailLookup(context.WithoutCancel(ctx), m.conn(), end)
	}
	// giveBack ends a lookup whose answer couldn't be stored: it is tried again shortly,
	// as it was.
	giveBack := func(cause error) error {
		t := row.Now.Add(lookupRetry)
		end.Failures, end.LookupAt = row.LookupFailures, &t
		return errors.Join(cause, m.queries.EndEmailLookup(context.WithoutCancel(ctx), m.conn(), end))
	}
	got, err := m.lookup.LookupEmail(ctx, SentEmail{ID: EmailID(row.ID), Recipient: row.Recipient, SentAt: row.SentAt})
	if err != nil {
		if ctx.Err() == nil {
			m.logger.WarnContext(ctx, "herald: looking an email up failed, and is tried again", "email", row.ID, "failures", row.LookupFailures+1, "error", err)
		}
		return failed()
	}
	for _, ev := range got.Events {
		if ev.Email == (EmailID{}) {
			ev.Email = EmailID(row.ID)
		}
		stored, err := m.RecordEvent(ctx, ev)
		if errors.Is(err, ErrInvalidEvent) {
			m.logger.ErrorContext(ctx, "herald: the provider's lookup gave an invalid event", "email", row.ID, "error", err)
			return errors.Join(err, failed())
		}
		if err != nil {
			return giveBack(fmt.Errorf("herald: recording what the provider has of email %s: %w", row.ID, err))
		}
		if stored {
			swept.Events++
		}
	}
	if got.Found && row.State == dbsqlc.EmailStateUnknown {
		n, err := m.queries.AcceptUnknownEmail(ctx, m.conn(), dbsqlc.AcceptUnknownEmailParams{ID: row.ID, Now: row.Now})
		if err != nil {
			return giveBack(err)
		}
		swept.Accepted += int(n)
	}
	end.Counted, end.LookupAt = true, m.lookupAt(row.Now, int(row.Lookups)+1)
	if err := m.queries.EndEmailLookup(ctx, m.conn(), end); err != nil {
		end.Counted = false
		return giveBack(err)
	}
	return nil
}

// lookupAt is when an email looked up lookups times is next, or nil once it is done.
func (m *Mailer) lookupAt(now time.Time, lookups int) *time.Time {
	if lookups >= len(m.lookupAfter) {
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
