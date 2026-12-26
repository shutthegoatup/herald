package herald

import (
	"context"
	"errors"
	"fmt"
	"net/mail"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"

	"github.com/shutthegoatup/herald/email"
	"github.com/shutthegoatup/herald/internal/dbsqlc"
)

// Email is a stored email and what came of it.
type Email struct {
	ID        EmailID
	Tenant    Tenant
	Recipient string
	Subject   string
	State     EmailState
	// Failure says why a failed email failed; "" otherwise.
	Failure EmailFailure
	// Bounce says how a bounced email bounced; "" otherwise.
	Bounce EmailBounce
	// Attempts counts the sends the relay answered about.
	Attempts      int
	NextAttemptAt time.Time
	// NotAfter is when it stops being worth sending; zero for never.
	NotAfter time.Time
	// Sending says a send is under way, or, for an unknown email, was made and its answer lost.
	Sending bool
	// Code, Status, Step and Response are the last send's answer: see email.Result.
	Code     int
	Status   email.Status
	Step     email.Step
	Response string
	// Error is the last send's error, if it failed.
	Error      string
	CreatedAt  time.Time
	UpdatedAt  time.Time
	AcceptedAt time.Time
}

// GetEmail returns the tenant's email.
func (m *Mailer) GetEmail(ctx context.Context, tenant Tenant, id EmailID) (Email, error) {
	row, err := m.queries.GetEmail(ctx, m.conn(), dbsqlc.GetEmailParams{Tenant: string(tenant), ID: uuid.UUID(id)})
	if errors.Is(err, pgx.ErrNoRows) {
		return Email{}, ErrNotFound
	}
	if err != nil {
		return Email{}, err
	}
	e := Email{
		ID: EmailID(row.ID), Tenant: Tenant(row.Tenant), Recipient: row.Recipient, Subject: row.Subject,
		State: EmailState(row.State), Attempts: int(row.Attempts), NextAttemptAt: row.NextAttemptAt,
		Sending: row.SendingAt != nil, CreatedAt: row.CreatedAt, UpdatedAt: row.UpdatedAt,
	}
	if row.Failure != nil {
		e.Failure = EmailFailure(*row.Failure)
	}
	if row.Bounce != nil {
		e.Bounce = EmailBounce(*row.Bounce)
	}
	if row.NotAfter != nil {
		e.NotAfter = *row.NotAfter
	}
	if row.AcceptedAt != nil {
		e.AcceptedAt = *row.AcceptedAt
	}
	if row.Code != nil {
		e.Code = int(*row.Code)
	}
	if row.Status != nil {
		e.Status, _ = email.ParseStatus(*row.Status)
	}
	if row.Step != nil {
		e.Step = parseStep(*row.Step)
	}
	if row.Response != nil {
		e.Response = *row.Response
	}
	if row.Error != nil {
		e.Error = *row.Error
	}
	return e, nil
}

func parseStep(s string) email.Step {
	for step := email.StepConnect; step <= email.StepMessage; step++ {
		if step.String() == s {
			return step
		}
	}
	return email.StepNone
}

// SuppressionReason says why an address is suppressed.
type SuppressionReason string

const (
	SuppressedHardBounce  SuppressionReason = "hard_bounce"
	SuppressedComplaint   SuppressionReason = "complaint"
	SuppressedSoftBounces SuppressionReason = "soft_bounces"
	// SuppressedRejected is an address the relay refused for good, as one that doesn't exist.
	SuppressedRejected SuppressionReason = "rejected"
	// SuppressedManual is an address the application suppressed.
	SuppressedManual SuppressionReason = "manual"
)

// Suppression is an address no email is sent to, whichever tenant sends it.
type Suppression struct {
	Address string
	Reason  SuppressionReason
	// Email is the email that suppressed it, if one did.
	Email     EmailID
	Detail    string
	CreatedAt time.Time
}

// ErrInvalidAddress is an address that isn't one.
var ErrInvalidAddress = errors.New("herald: invalid email address")

func suppressionKey(a string) (string, error) {
	addr, err := mail.ParseAddress(a)
	if err != nil {
		return "", fmt.Errorf("%w: %w", ErrInvalidAddress, err)
	}
	return address(addr.Address), nil
}

// Suppress stops every email to the address, as the application decides, such as when its
// owner asks. It keeps an existing suppression, and its reason.
//
// A complaint, once the relay reports one, is the only reason that replaces another, and
// no other replaces it.
func (m *Mailer) Suppress(ctx context.Context, addr, detail string) error {
	key, err := suppressionKey(addr)
	if err != nil {
		return err
	}
	_, err = m.queries.SuppressEmailAddress(ctx, m.conn(), dbsqlc.SuppressEmailAddressParams{
		Address: key, Reason: dbsqlc.EmailSuppressionReasonManual, Detail: detail, Now: m.clock(),
	})
	return err
}

// ErrComplaint is a suppression for a complaint, which Unsuppress doesn't clear.
var ErrComplaint = errors.New("herald: the address's owner complained of email from here")

// Unsuppress lets email to the address be sent again. It returns ErrNotFound if it wasn't
// suppressed, and ErrComplaint if it was for a complaint, which only ClearComplaint
// clears: the person who complained can't ask for email again by the means they would use
// to ask for any other.
//
// It clears herald's suppression, not the relay's own, which the relay may also keep.
func (m *Mailer) Unsuppress(ctx context.Context, addr string) error {
	return m.unsuppress(ctx, addr, false)
}

// ClearComplaint lets email to an address whose owner complained be sent again, as an
// administrator decides on the owner's word. It returns ErrNotFound if the address isn't
// suppressed, and clears a suppression for any other reason as Unsuppress does.
func (m *Mailer) ClearComplaint(ctx context.Context, addr string) error {
	return m.unsuppress(ctx, addr, true)
}

func (m *Mailer) unsuppress(ctx context.Context, addr string, complaints bool) error {
	key, err := suppressionKey(addr)
	if err != nil {
		return err
	}
	row, err := m.queries.UnsuppressEmailAddress(ctx, m.conn(), dbsqlc.UnsuppressEmailAddressParams{Address: key, Complaints: complaints})
	if errors.Is(err, pgx.ErrNoRows) {
		return ErrNotFound
	}
	if err != nil {
		return err
	}
	if !row.Cleared {
		return ErrComplaint
	}
	return nil
}

// Suppression returns the address's suppression, or ErrNotFound.
func (m *Mailer) Suppression(ctx context.Context, addr string) (Suppression, error) {
	key, err := suppressionKey(addr)
	if err != nil {
		return Suppression{}, err
	}
	row, err := m.queries.EmailSuppression(ctx, m.conn(), key)
	if errors.Is(err, pgx.ErrNoRows) {
		return Suppression{}, ErrNotFound
	}
	if err != nil {
		return Suppression{}, err
	}
	s := Suppression{Address: row.Address, Reason: SuppressionReason(row.Reason), Detail: row.Detail, CreatedAt: row.CreatedAt}
	if row.EmailID != nil {
		s.Email = EmailID(*row.EmailID)
	}
	return s, nil
}

// Relay returns the relay's state, as a health check would read it.
func (m *Mailer) Relay(ctx context.Context) (Relay, error) {
	row, err := m.queries.EmailRelay(ctx, m.conn())
	if err != nil {
		return Relay{}, err
	}
	r := Relay{Holds: int(row.Holds), Err: row.LastError}
	if row.HeldUntil != nil && row.HeldSince != nil {
		r.HeldUntil, r.HeldSince = *row.HeldUntil, *row.HeldSince
	}
	return r, nil
}

// PrunedEmails is what a batch of Mailer.Prune deleted.
type PrunedEmails struct {
	Emails int
	// Events counts the relay's events deleted, applied and stored as long ago.
	Events int
	// More says the batch was full: call again for the next.
	More bool
}

// Prune deletes up to limit (0 is 50) of the emails stored longer ago than
// MailerConfig.Retention, oldest first, keeping any still queued, and as many of the
// relay's events, keeping any not yet applied. The application runs it on a schedule.
func (m *Mailer) Prune(ctx context.Context, limit int) (PrunedEmails, error) {
	limit, err := batchSize(limit)
	if err != nil || m.retention < 0 {
		return PrunedEmails{}, err
	}
	emails, err := m.queries.PruneEmails(ctx, m.conn(), dbsqlc.PruneEmailsParams{
		Retention: m.retention, Max: int32(limit), Now: m.clock(), //nolint:gosec // at most maxListLimit
	})
	if err != nil {
		return PrunedEmails{}, err
	}
	events, err := m.queries.PruneEmailEvents(ctx, m.conn(), dbsqlc.PruneEmailEventsParams{
		Retention: m.retention, Max: int32(limit), Now: m.clock(), //nolint:gosec // at most maxListLimit
	})
	if err != nil {
		return PrunedEmails{}, err
	}
	return PrunedEmails{Emails: int(emails), Events: int(events), More: int(emails) == limit || int(events) == limit}, nil
}
