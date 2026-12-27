package sms

import (
	"context"
	"errors"
	"time"

	"github.com/shutthegoatup/herald"
	"github.com/shutthegoatup/herald/internal/dbsqlc"
)

// SuppressionReason says why a number is suppressed.
type SuppressionReason string

const (
	// SuppressedOptedOut is a number whose owner opted out, as by texting STOP. Only
	// their opt-in clears it: a provider keeps its own opt-out, which no API lifts, so one
	// herald cleared would only be refused again. An opt-in herald missed needs their next.
	SuppressedOptedOut SuppressionReason = "opted_out"
	// SuppressedUndeliverable is a number that can't take texts.
	SuppressedUndeliverable SuppressionReason = "undeliverable"
	// SuppressedSuspectNumber is a number three texts to were suspect within a week,
	// with none delivered since; a delivery clears it.
	SuppressedSuspectNumber SuppressionReason = "suspect_number"
	// SuppressedManual is a number the application suppressed.
	SuppressedManual SuppressionReason = "manual"
)

// Suppression is a reason no text is sent to a number, whichever tenant sends it. A
// number is suppressed once for each reason, and is sent to again only once each is
// cleared.
type Suppression struct {
	Number string
	Reason SuppressionReason
	// Message is the text that suppressed it, if one did.
	Message   ID
	Detail    string
	CreatedAt time.Time
}

// ErrInvalidNumber is a number that isn't in E.164 form.
var ErrInvalidNumber = errors.New("herald: the number isn't in E.164 form, such as +447700900123")

// ErrOptedOut is a suppression for an opt-out, which Unsuppress doesn't clear.
var ErrOptedOut = errors.New("herald: the number's owner opted out of texts from here")

// Suppress stops every text to the number, as the application decides. A number suppressed
// by hand already keeps its first detail.
func (t *Texter) Suppress(ctx context.Context, number, detail string) error {
	if !ValidNumber(number) {
		return ErrInvalidNumber
	}
	_, err := t.queries.SuppressSMSNumber(ctx, t.db.Conn(), dbsqlc.SuppressSMSNumberParams{
		Number: number, Reason: dbsqlc.SmsSuppressionReasonManual, Detail: detail, Now: t.db.Clock(),
	})
	return err
}

// Unsuppress clears every suppression of the number, so texts to it are sent again. It
// returns ErrNotFound if it wasn't suppressed, and ErrOptedOut, clearing nothing, if its
// owner opted out: only their opt-in clears that, as the provider, which keeps its own
// opt-out and won't send to the number, lifts it on nothing else.
func (t *Texter) Unsuppress(ctx context.Context, number string) error {
	if !ValidNumber(number) {
		return ErrInvalidNumber
	}
	row, err := t.queries.UnsuppressSMSNumber(ctx, t.db.Conn(), number)
	switch {
	case err != nil:
		return err
	case row.OptedOut:
		return ErrOptedOut
	case !row.Cleared:
		return herald.ErrNotFound
	}
	return nil
}

// Suppressions returns the number's suppressions, oldest first: none if texts to it are
// sent.
func (t *Texter) Suppressions(ctx context.Context, number string) ([]Suppression, error) {
	if !ValidNumber(number) {
		return nil, ErrInvalidNumber
	}
	rows, err := t.queries.SMSSuppressions(ctx, t.db.Conn(), number)
	if err != nil {
		return nil, err
	}
	ss := make([]Suppression, 0, len(rows))
	for _, row := range rows {
		s := Suppression{Number: row.Number, Reason: SuppressionReason(row.Reason), Detail: row.Detail, CreatedAt: row.CreatedAt}
		if row.SmsID != nil {
			s.Message = ID(*row.SmsID)
		}
		ss = append(ss, s)
	}
	return ss, nil
}
